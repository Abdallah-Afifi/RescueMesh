//! Workstream B's peer layer in the load generator (Phase 2, design log
//! DL-088 and DL-091). Each worker process runs one `peer::PeerNode`; its
//! users register its address as their presence endpoint and follow their
//! zone. When a user's write is committed, the user publishes it to the
//! zone's followers, found through the directory (workstream C): a report
//! as an incident summary with its assignments, an offer as a resource
//! offer (`shared`). A follower that receives an incident summary
//! acknowledges it with
//! probability `ack_permille / 1000` (spec p. 3: "incident summaries and
//! acknowledgments"). The peer layer logs `p2p_send`, `p2p_recv`,
//! `p2p_forward` and the pending events itself; this module logs
//! `p2p_zones`, the zones the process follows, so the analysis knows who
//! should have received each update.

use client::Completed;
use client::rng::Rng;
use client::{EventLog, Presence};
use peer::discovery::ZoneDiscovery;
use peer::{Delivery, PeerNode, PeerOpts};
use proto::config::Config;
use proto::event::EventKind;
use proto::peer::{ItemVersion, Payload, ProcId};
use proto::{ClientId, Incident, IncidentStatus, Op, OpResult, ResourceOffer, ZoneId};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::UdpSocket;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

/// How long an incident summary or acknowledgment may travel or be held.
const UPDATE_TTL_MS: u64 = 60_000;
/// How many users a discovery answer lists, per zone.
const DISCOVER_LIMIT: u32 = 500;

/// The address of this machine that the cloud nodes, and so the other client
/// machines, can reach: the local end of a route to the first node.
pub fn reachable_host(cfg: &Config) -> Option<String> {
    let n = cfg.cluster.nodes.first()?;
    let s = UdpSocket::bind("0.0.0.0:0").ok()?;
    s.connect((n.host.as_str(), n.port)).ok()?;
    Some(s.local_addr().ok()?.ip().to_string())
}

/// The peer layer of one worker process.
pub struct P2p {
    pub node: PeerNode,
    disc: ZoneDiscovery,
    presences: BTreeMap<ClientId, Arc<Presence>>,
    log: Arc<EventLog>,
}

impl P2p {
    /// Starts the peer listener. Its address is the presence endpoint of
    /// every user of the process (plan decision 5).
    pub async fn start(
        cfg: &Config,
        machine: u16,
        process: u16,
        seed: u64,
        log: Arc<EventLog>,
    ) -> io::Result<(PeerNode, mpsc::UnboundedReceiver<Delivery>)> {
        let mut opts = PeerOpts::new(ProcId { machine, process }, "0.0.0.0:0", cfg.p2p.clone());
        opts.advertise_host = reachable_host(cfg).or(Some("127.0.0.1".into()));
        opts.seed = seed;
        opts.log = Some(log);
        PeerNode::start(opts).await
    }

    pub fn new(
        node: PeerNode,
        cfg: &Config,
        presences: BTreeMap<ClientId, Arc<Presence>>,
        log: Arc<EventLog>,
    ) -> P2p {
        for (user, p) in &presences {
            node.subscribe(*user, &[p.zone()]);
        }
        P2p {
            disc: ZoneDiscovery::new(cfg.p2p.discovery_refresh_ms, DISCOVER_LIMIT),
            node,
            presences,
            log,
        }
    }

    /// The zones this process's users follow now.
    pub fn zones(&self) -> BTreeSet<u16> {
        self.presences.values().map(|p| p.zone().0).collect()
    }

    /// Logs `p2p_zones`: who should receive an update for each zone.
    pub fn log_zones(&self) {
        let zones: Vec<u16> = self.zones().into_iter().collect();
        let proc = self.node.proc().to_string();
        self.log.emit(
            self.log
                .event(EventKind::P2pZones)
                .field("proc", proc)
                .field("zones", zones),
        );
    }

    /// A user of this process moved: it follows its new zone.
    pub fn moved(&self, user: ClientId, zone: ZoneId) {
        self.node.subscribe(user, &[zone]);
    }

    /// `user` publishes `payload` to the followers of `zone`, as found
    /// through the directory (at most once per refresh period per zone).
    /// Errors (offline, discovery failed) only cost this update.
    pub async fn publish(&self, user: ClientId, zone: ZoneId, payload: Payload) {
        let Some(p) = self.presences.get(&user) else {
            return;
        };
        let _ = self.disc.refresh(&self.node, p, zone).await;
        let until = client::now_ms() + UPDATE_TTL_MS;
        let _ = self.node.publish_until(
            user,
            zone,
            payload,
            ItemVersion::default(),
            false,
            Some(until),
        );
    }
}

/// What a committed write shares with its zone's peers (spec p. 3,
/// "incident/resource dissemination"; plan decision 7): a report as an
/// incident summary, and each assignment its plan made as an assignment
/// update, to the incident's zone; an offer as a resource offer, to the
/// resource's zone. `at` is when the request was made. Copies of committed
/// results, so not speculative; their version is the default, since the
/// client is not told the log position of its commit.
pub fn shared(op: &Op, done: &Completed, at: u64) -> Vec<(ZoneId, Payload)> {
    match (op, &done.result) {
        (
            Op::ReportIncident {
                category,
                zone,
                severity,
                ttl_ms,
                attachment,
            },
            OpResult::Planned(plan),
        ) => {
            let incident = Incident {
                id: done.req,
                owner: done.req.client,
                category: *category,
                zone: *zone,
                severity: *severity,
                reported_at_ms: at,
                status: if plan.assignments.is_empty() {
                    IncidentStatus::Open
                } else {
                    IncidentStatus::Assigned
                },
                ttl_ms: *ttl_ms,
                attachment: attachment.clone(),
            };
            std::iter::once((*zone, Payload::IncidentSummary(incident)))
                .chain(
                    plan.assignments
                        .iter()
                        .map(|a| (*zone, Payload::AssignmentUpdate(a.clone()))),
                )
                .collect()
        }
        (
            Op::OfferResource {
                kind,
                capacity,
                zone,
                lease_ms,
            },
            OpResult::Accepted,
        ) => vec![(
            *zone,
            Payload::ResourceOffer(ResourceOffer {
                id: done.req,
                owner: done.req.client,
                kind: *kind,
                capacity: *capacity,
                available: *capacity,
                zone: *zone,
                expires_at_ms: at.saturating_add(*lease_ms),
                holds: Vec::new(),
            }),
        )],
        _ => Vec::new(),
    }
}

/// Acknowledges incident summaries delivered to this process's users, each
/// with probability `ack_permille / 1000`, from one of the users that
/// follow the zone. Runs until aborted (the node keeps the channel's
/// sender).
pub async fn acknowledge(
    node: PeerNode,
    mut rx: mpsc::UnboundedReceiver<Delivery>,
    ack_permille: u32,
    rng: Mutex<Rng>,
) {
    while let Some(d) = rx.recv().await {
        let Payload::IncidentSummary(i) = &d.update.payload else {
            continue;
        };
        if d.users.is_empty() {
            continue;
        }
        let by = {
            let mut rng = rng.lock().unwrap_or_else(|e| e.into_inner());
            if rng.below(1000) >= u64::from(ack_permille) {
                continue;
            }
            d.users[rng.below(d.users.len() as u64) as usize]
        };
        let until = client::now_ms() + UPDATE_TTL_MS;
        let _ = node.publish_until(
            by,
            i.zone,
            Payload::Acknowledgment {
                incident: i.id,
                by,
                note: "seen, on my way".into(),
            },
            ItemVersion::default(),
            false,
            Some(until),
        );
    }
}

/// Logs the followed zones every `every` until `stop`.
pub async fn zones_loop(p2p: Arc<P2p>, every: Duration, stop: Arc<std::sync::atomic::AtomicBool>) {
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        p2p.log_zones();
        tokio::time::sleep(every).await;
    }
}
