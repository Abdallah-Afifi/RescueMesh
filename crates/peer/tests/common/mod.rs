//! Real peer processes on localhost for the integration tests: each
//! `PeerNode` has its own listener and TCP connections, exactly as in a
//! client process; only the processes share one OS process here.

#![allow(dead_code)]

use peer::{Delivery, PeerNode, PeerOpts};
use proto::config::{Dissemination, P2pCfg};
use proto::peer::{ItemVersion, Payload, ProcId, UpdateId};
use proto::{ClientId, IncidentId, ResourceKind, ResourceOffer, Seq, ZoneId};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedReceiver;

/// Short timers so failures are seen within a second.
pub fn cfg(strategy: Dissemination, fanout: u32, hops: u8) -> P2pCfg {
    P2pCfg {
        strategy,
        fanout,
        hops,
        retransmit_ms: 50,
        ack_delay_ms: 10,
        max_retries: 4,
        peer_timeout_ms: 600,
        reconnect_min_ms: 100,
        reconnect_max_ms: 400,
        connect_timeout_ms: 300,
        ..P2pCfg::default()
    }
}

pub fn proc(p: u16) -> ProcId {
    ProcId {
        machine: 1,
        process: p,
    }
}

pub fn user(p: u16, u: u32) -> ClientId {
    ClientId {
        machine: 1,
        process: p,
        user: u,
    }
}

pub struct Net {
    pub nodes: Vec<PeerNode>,
    pub rx: Vec<UnboundedReceiver<Delivery>>,
}

impl Net {
    pub async fn start(n: u16, cfg: P2pCfg) -> Net {
        let mut nodes = Vec::new();
        let mut rx = Vec::new();
        for p in 0..n {
            let mut o = PeerOpts::new(proc(p), "127.0.0.1:0", cfg.clone());
            o.seed = 1000 + u64::from(p);
            let (node, r) = PeerNode::start(o).await.expect("listener");
            nodes.push(node);
            rx.push(r);
        }
        Net { nodes, rx }
    }

    /// User 1 of every process follows `zone_of(p)`, and every process
    /// learns every zone's users, as from a discovery answer.
    pub fn mesh(&self, zone_of: impl Fn(u16) -> ZoneId) {
        let mut by_zone: BTreeMap<ZoneId, Vec<(ClientId, String)>> = BTreeMap::new();
        for (p, node) in self.nodes.iter().enumerate() {
            let p = p as u16;
            by_zone
                .entry(zone_of(p))
                .or_default()
                .push((user(p, 1), node.listen_addr().to_owned()));
        }
        for node in &self.nodes {
            for (z, users) in &by_zone {
                node.learn_zone(*z, users);
            }
        }
        // Subscribing tells every known peer, which opens the connections.
        for (p, node) in self.nodes.iter().enumerate() {
            let p = p as u16;
            node.subscribe(user(p, 1), &[zone_of(p)]);
        }
    }

    /// Everything delivered within `d`, per process.
    pub async fn drain(&mut self, d: Duration) -> Vec<Vec<Delivery>> {
        tokio::time::sleep(d).await;
        self.rx
            .iter_mut()
            .map(|r| {
                let mut v = Vec::new();
                while let Ok(x) = r.try_recv() {
                    v.push(x);
                }
                v
            })
            .collect()
    }

    pub fn shutdown(&self) {
        for n in &self.nodes {
            n.shutdown();
        }
    }
}

pub async fn wait_until(what: &str, max: Duration, mut cond: impl FnMut() -> bool) -> Duration {
    let t = Instant::now();
    while t.elapsed() < max {
        if cond() {
            return t.elapsed();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out after {max:?} waiting for: {what}");
}

pub fn ack(n: u64) -> Payload {
    Payload::Acknowledgment {
        incident: IncidentId {
            client: user(99, 0),
            incarnation: 1,
            seq: n,
        },
        by: user(0, 1),
        note: format!("ack {n}"),
    }
}

/// A resource offer `id` with `available` units, valid for a minute.
pub fn offer(id: u64, available: u32) -> Payload {
    Payload::ResourceOffer(ResourceOffer {
        id: IncidentId {
            client: user(0, 1),
            incarnation: 1,
            seq: id,
        },
        owner: user(0, 1),
        kind: ResourceKind::Generator,
        capacity: 10,
        available,
        zone: ZoneId(1),
        expires_at_ms: client::now_ms() + 60_000,
        holds: vec![],
    })
}

pub fn at(seq: u64) -> ItemVersion {
    ItemVersion {
        seq: Seq(seq),
        vv: BTreeMap::new(),
    }
}

pub fn ids(ds: &[Delivery]) -> Vec<UpdateId> {
    ds.iter().map(|d| d.update.id).collect()
}
