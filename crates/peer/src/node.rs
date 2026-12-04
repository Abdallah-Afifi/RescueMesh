//! The peer runtime of one client process (design log DL-088): the peer
//! listener, connections to other client processes, the reliable links,
//! peer failure detection, dissemination and pending updates.
//!
//! ```text
//! listener ──> reader per inbound connection ──┐
//!                                              ├──> core (one mutex) ──> writer per peer process ──> TCP
//! tick every tick_ms (retransmit, timeouts,  ──┘        │
//!   probes, offline switch, prune, samples)             └──> deliveries channel, event log
//! ```
//!
//! **Connections.** Each process dials one outbound TCP connection to every
//! peer process it sends to, and accepts inbound connections from peers
//! that send to it. A connection carries frames in one direction only; the
//! acknowledgments of a stream ride on the frames of the opposite stream.
//! A writer that cannot connect drops the frame; the link retransmits it.
//!
//! **Peer states.** Unknown (never heard from), Up, Down. A peer is Down
//! once its link reports a failure (no acknowledgment progress within
//! `peer_timeout_ms`, or `max_retries` resends of one message). On that
//! transition the updates still waiting on the link are held for their
//! addressees, and nothing more is sent to the peer: new updates for its
//! users are held instead. Every `reconnect_min_ms`, doubling up to
//! `reconnect_max_ms`, a Down peer is probed with a hello on a new stream.
//! Any frame from it marks it Up again, and every update held for its users
//! is delivered in `Pending` messages.
//!
//! **Offline switch** (plan decision 11, interface E → B). When the gate
//! says the process is offline, nothing is sent and every arriving frame
//! is dropped unacknowledged, both ways, as the middleware does for the
//! cloud. Peers therefore see this process stop answering and hold updates
//! for it. When the gate opens again, every link is resent at once and a
//! hello goes to every known peer, which makes them deliver what they held.
//! Updates published while offline are refused, not queued: the cloud
//! outbox (workstream E) is the record of what a user changed offline.

use crate::dissem::{Disseminator, Published, Receipt, Target, usable_addr};
use crate::link::{LinkCfg, PeerLink};
use crate::pending::{DropReason, HoldOutcome, PendingStore};
use crate::stats::{PeerStats, StatsSnapshot};
use client::eventlog::EventLog;
use client::now_ms;
use proto::codec::{self, WireFormat};
use proto::config::{Dissemination, P2pCfg};
use proto::event::{Event, EventKind};
use proto::peer::{
    Hello, ItemVersion, PEER_PROTOCOL_VERSION, Payload, PeerFrame, PeerMsg, ProcId, Update,
    UpdateId,
};
use proto::{ClientId, ZoneId};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Most held updates carried by one `Pending` message.
const PENDING_BATCH: usize = 64;
/// Largest batch of frames one writer puts in one write.
const WRITE_BATCH: usize = 256 * 1024;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Something that says whether this process is offline. Implemented for
/// workstream E's `OfflineManager`, whose switch the peer layer obeys.
pub trait OfflineGate: Send + Sync {
    fn is_offline(&self) -> bool;
}

impl OfflineGate for client::offline::OfflineManager {
    /// Off until the link is Online again: while it reconnects, the cloud's
    /// catch-up and the outbox replay come first, and the peers' pending
    /// updates after them (plan decision 9's order; DL-091).
    fn is_offline(&self) -> bool {
        self.link() != client::offline::Link::Online
    }
}

pub struct PeerOpts {
    pub proc: ProcId,
    /// Address to listen on, e.g. `0.0.0.0:0` (any free port).
    pub bind: String,
    /// Host other processes reach this one at; default: the bound IP.
    pub advertise_host: Option<String>,
    pub cfg: P2pCfg,
    pub format: WireFormat,
    pub seed: u64,
    pub log: Option<Arc<EventLog>>,
    /// Period of the timer that drives retransmission and timeouts.
    pub tick_ms: u64,
    /// Log one `p2p_recv` event per received copy. Off for very large runs.
    pub log_receipts: bool,
}

impl PeerOpts {
    pub fn new(proc: ProcId, bind: impl Into<String>, cfg: P2pCfg) -> PeerOpts {
        PeerOpts {
            proc,
            bind: bind.into(),
            advertise_host: None,
            cfg,
            format: WireFormat::Postcard,
            seed: 1,
            log: None,
            tick_ms: 5,
            log_receipts: true,
        }
    }
}

/// An update handed to local users.
#[derive(Debug, Clone)]
pub struct Delivery {
    /// Users of this process that follow the zone (or were addressed).
    pub users: Vec<ClientId>,
    pub update: Update,
    pub from: ProcId,
    /// Origin wall clock to this one, ms (negative if clocks disagree).
    pub latency_ms: i64,
    /// Arrived in a pending delivery after this process was unreachable.
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishError {
    /// The offline switch is on: peer traffic is dropped both ways.
    Offline,
    /// `origin` is not a user of this process.
    NotLocal(ClientId),
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PublishError::Offline => write!(f, "offline: peer traffic is switched off"),
            PublishError::NotLocal(u) => write!(f, "{u} is not a user of this process"),
        }
    }
}

impl std::error::Error for PublishError {}

/// What a publish did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishReport {
    pub id: UpdateId,
    /// Peer endpoints the update was sent to.
    pub targets: usize,
    /// Subscribers it was held for, because their process is unreachable.
    pub held: usize,
    /// Local users it was delivered to.
    pub local: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerStatus {
    Unknown,
    Up,
    Down,
}

#[derive(Debug)]
struct PeerState {
    status: PeerStatus,
    down_since: Option<u64>,
    next_probe: u64,
    backoff: u64,
}

struct Writer {
    addr: String,
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

struct Core {
    d: Disseminator,
    links: BTreeMap<ProcId, PeerLink>,
    peers: BTreeMap<ProcId, PeerState>,
    pending: PendingStore,
    writers: HashMap<ProcId, Writer>,
    next_stream: u32,
    offline: bool,
    last_prune: u64,
    last_sample: u64,
}

struct Inner {
    me: ProcId,
    listen: String,
    cfg: P2pCfg,
    link_cfg: LinkCfg,
    format: WireFormat,
    log: Option<Arc<EventLog>>,
    log_receipts: bool,
    stats: PeerStats,
    start: Instant,
    core: Mutex<Core>,
    deliveries: mpsc::UnboundedSender<Delivery>,
    switch: AtomicBool,
    gate: Mutex<Option<Arc<dyn OfflineGate>>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

/// The peer layer of one client process. Cloning shares it.
#[derive(Clone)]
pub struct PeerNode(Arc<Inner>);

impl PeerNode {
    /// Binds the listener and starts the tasks. Must run inside a tokio
    /// runtime. Returns the node and the channel of local deliveries.
    pub async fn start(
        opts: PeerOpts,
    ) -> io::Result<(PeerNode, mpsc::UnboundedReceiver<Delivery>)> {
        let listener = TcpListener::bind(&opts.bind).await?;
        let local = listener.local_addr()?;
        let host = opts
            .advertise_host
            .clone()
            .unwrap_or_else(|| local.ip().to_string());
        let listen = format!("{host}:{}", local.port());
        let (tx, rx) = mpsc::unbounded_channel();
        let p = &opts.cfg;
        let core = Core {
            // Update numbers start from the start time in microseconds, so a
            // restarted process's ids never repeat ones its peers still
            // remember as seen (DL-091).
            d: Disseminator::new(opts.proc, p, opts.seed).with_seq_base(now_ms() * 1_000),
            links: BTreeMap::new(),
            peers: BTreeMap::new(),
            pending: PendingStore::new(p.retention, p.pending_max_destinations, p.pending_max_ms),
            writers: HashMap::new(),
            // The start time too, so a process restarted on the same port
            // with the same seed does not reuse its old stream ids (DL-091).
            next_stream: (client::rng::seed_from(&[
                opts.seed,
                u64::from(opts.proc.machine),
                u64::from(opts.proc.process),
                u64::from(local.port()),
                now_ms(),
            ]) as u32)
                | 1,
            offline: false,
            last_prune: 0,
            last_sample: 0,
        };
        let inner = Arc::new(Inner {
            me: opts.proc,
            listen,
            link_cfg: LinkCfg::from_p2p(p),
            cfg: opts.cfg,
            format: opts.format,
            log: opts.log,
            log_receipts: opts.log_receipts,
            stats: PeerStats::default(),
            start: Instant::now(),
            core: Mutex::new(core),
            deliveries: tx,
            switch: AtomicBool::new(false),
            gate: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        });
        let node = PeerNode(inner);

        let acceptor = {
            let node = node.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let n = node.clone();
                    let h = tokio::spawn(async move { n.read_loop(stream).await });
                    lock(&node.0.tasks).push(h);
                }
            })
        };
        let ticker = {
            let node = node.clone();
            let period = Duration::from_millis(opts.tick_ms.max(1));
            tokio::spawn(async move {
                let mut iv = tokio::time::interval(period);
                iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    iv.tick().await;
                    node.tick();
                }
            })
        };
        lock(&node.0.tasks).extend([acceptor, ticker]);
        node.log(EventKind::ResourceSample, |e| {
            e.field("scope", "peer_start")
                .field("proc", node.0.me.to_string())
                .field("listen", node.0.listen.clone())
                .field("strategy", strategy_name(node.0.cfg.strategy))
                .field("fanout", node.0.cfg.fanout)
                .field("hops", node.0.cfg.hops)
                .field("retention", node.0.cfg.retention as u64)
        });
        Ok((node, rx))
    }

    /// `host:port` peers reach this process at; publish it as the presence
    /// endpoint (`proto::Endpoint`).
    pub fn listen_addr(&self) -> &str {
        &self.0.listen
    }

    pub fn proc(&self) -> ProcId {
        self.0.me
    }

    pub fn stats(&self) -> StatsSnapshot {
        self.0.stats.snapshot()
    }

    /// Obey `gate` (workstream E's offline switch) from now on.
    pub fn attach_offline_gate(&self, gate: Arc<dyn OfflineGate>) {
        *lock(&self.0.gate) = Some(gate);
    }

    /// The peer layer's own switch, for a process without an offline
    /// manager and for tests; either switch being on means offline.
    pub fn set_offline(&self, offline: bool) {
        self.0.switch.store(offline, Ordering::Release);
        if !offline {
            self.tick();
        }
    }

    pub fn is_offline(&self) -> bool {
        self.0.switch.load(Ordering::Acquire)
            || lock(&self.0.gate).as_ref().is_some_and(|g| g.is_offline())
    }

    pub fn peer_status(&self, p: ProcId) -> PeerStatus {
        lock(&self.0.core)
            .peers
            .get(&p)
            .map_or(PeerStatus::Unknown, |s| s.status)
    }

    /// Updates held for `user`, and in all.
    pub fn held_for(&self, user: ClientId) -> usize {
        lock(&self.0.core).pending.held_for(user)
    }

    pub fn held(&self) -> usize {
        lock(&self.0.core).pending.len()
    }

    /// Ids remembered by the seen set.
    pub fn seen(&self) -> usize {
        lock(&self.0.core).d.seen_len()
    }

    /// Stops every task. Connections close when their tasks end.
    pub fn shutdown(&self) {
        for h in lock(&self.0.tasks).drain(..) {
            h.abort();
        }
        let mut c = lock(&self.0.core);
        c.writers.clear();
    }

    fn mono(&self) -> u64 {
        self.0.start.elapsed().as_millis() as u64
    }

    fn log(&self, kind: EventKind, f: impl FnOnce(Event) -> Event) {
        if let Some(log) = &self.0.log {
            log.emit(f(log.event(kind)));
        }
    }

    // ------------------------------------------------------------ membership

    /// A user of this process follows exactly `zones`; peers are told.
    pub fn subscribe(&self, user: ClientId, zones: &[ZoneId]) {
        let mut c = lock(&self.0.core);
        c.d.subscribe_local(user, zones.iter().copied());
        let msg = PeerMsg::Subscribe {
            user,
            zones: zones.to_vec(),
        };
        let now = self.mono();
        for p in c.d.known_procs() {
            if c.peers.get(&p).is_none_or(|s| s.status != PeerStatus::Down) {
                self.push(&mut c, p, msg.clone(), now);
                self.pump(&mut c, p, now);
            }
        }
    }

    /// The latest discovery answer for `zone` (users online there and their
    /// endpoints), from `client::Presence::discover` or any other source.
    pub fn learn_zone(&self, zone: ZoneId, users: &[(ClientId, String)]) {
        lock(&self.0.core).d.learn_zone(zone, users);
    }

    /// Introduces a peer process directly (tests, operator tools).
    pub fn add_peer(&self, p: ProcId, addr: &str) {
        lock(&self.0.core).d.set_addr(p, addr);
    }

    // ------------------------------------------------------------ publishing

    /// `origin`, a user of this process, publishes `payload` to the
    /// followers of `zone`. `version` is the copy's version (the cloud's log
    /// position, plus a version vector for offline changes); `speculative`
    /// labels a change not yet committed by the cloud.
    pub fn publish(
        &self,
        origin: ClientId,
        zone: ZoneId,
        payload: Payload,
        version: ItemVersion,
        speculative: bool,
    ) -> Result<PublishReport, PublishError> {
        self.publish_until(origin, zone, payload, version, speculative, None)
    }

    /// As [`PeerNode::publish`], with an explicit expiry (wall-clock ms).
    pub fn publish_until(
        &self,
        origin: ClientId,
        zone: ZoneId,
        payload: Payload,
        version: ItemVersion,
        speculative: bool,
        expires_at_ms: Option<u64>,
    ) -> Result<PublishReport, PublishError> {
        if ProcId::of(origin) != self.0.me {
            return Err(PublishError::NotLocal(origin));
        }
        if self.is_offline() {
            return Err(PublishError::Offline);
        }
        let now = self.mono();
        let wall = now_ms();
        let mut c = lock(&self.0.core);
        if !c.d.is_local(origin) {
            c.d.subscribe_local(origin, []);
        }
        let core = &mut *c;
        let peers = &core.peers;
        let is_up = |p: ProcId| peers.get(&p).is_none_or(|s| s.status != PeerStatus::Down);
        let pubd: Published = core.d.publish(
            origin,
            zone,
            payload,
            version,
            speculative,
            expires_at_ms,
            wall,
            now,
            is_up,
        );
        let st = &self.0.stats;
        st.add(&st.published, 1);
        let bytes = codec::encode(self.0.format, &pubd.update).map_or(0, |b| b.len());
        for t in &pubd.sends {
            self.push(
                &mut c,
                t.proc,
                PeerMsg::Update {
                    to: t.to,
                    update: pubd.update.clone(),
                },
                now,
            );
            st.add(&st.update_sends, 1);
        }
        for &u in &pubd.hold_for {
            self.hold(&mut c, u, pubd.update.clone(), "offline_at_send", wall, now);
        }
        if !pubd.local.is_empty() {
            st.add(&st.delivered_users, pubd.local.len() as u64);
            let _ = self.0.deliveries.send(Delivery {
                users: pubd.local.clone(),
                update: pubd.update.clone(),
                from: self.0.me,
                latency_ms: 0,
                pending: false,
            });
        }
        let touched: Vec<ProcId> = pubd.sends.iter().map(|t| t.proc).collect();
        for p in touched {
            self.pump(&mut c, p, now);
        }
        drop(c);
        let u = &pubd.update;
        self.log(EventKind::P2pSend, |e| {
            e.field("update", u.id.to_string())
                .field("origin", u.id.origin.to_string())
                .field("zone", u.zone.0)
                .field("payload", u.payload.name())
                .field("strategy", strategy_name(self.0.cfg.strategy))
                .field("targets", pubd.sends.len() as u64)
                .field("held", pubd.hold_for.len() as u64)
                .field("local", pubd.local.len() as u64)
                .field("speculative", u.speculative)
                .field("bytes", bytes as u64)
                .field("sent_at_ms", u.sent_at_ms)
        });
        Ok(PublishReport {
            id: pubd.update.id,
            targets: pubd.sends.len(),
            held: pubd.hold_for.len(),
            local: pubd.local.len(),
        })
    }

    // ------------------------------------------------------------ core helpers

    fn hello(&self, c: &Core, reply: bool) -> PeerMsg {
        PeerMsg::Hello(Hello {
            proc: self.0.me,
            listen: self.0.listen.clone(),
            users: c.d.local_users(),
            reply,
        })
    }

    /// The link to `p`, created with an opening hello if new.
    fn link<'a>(&self, c: &'a mut Core, p: ProcId) -> &'a mut PeerLink {
        if !c.links.contains_key(&p) {
            let stream = c.next_stream;
            c.next_stream = c.next_stream.wrapping_add(0x9e37_79b9);
            let mut l = PeerLink::new(self.0.me, stream, self.0.link_cfg.clone());
            l.push(self.hello(c, false));
            c.links.insert(p, l);
            c.peers.entry(p).or_insert(PeerState {
                status: PeerStatus::Unknown,
                down_since: None,
                next_probe: 0,
                backoff: self.0.cfg.reconnect_min_ms,
            });
        }
        c.links.get_mut(&p).expect("just inserted")
    }

    fn push(&self, c: &mut Core, p: ProcId, msg: PeerMsg, _now: u64) {
        self.link(c, p).push(msg);
    }

    /// Sends what the link to `p` has ready, if `p`'s address is known.
    fn pump(&self, c: &mut Core, p: ProcId, now: u64) {
        if c.offline {
            return;
        }
        let Some(addr) = c.d.addr(p).map(str::to_owned) else {
            return;
        };
        let frames = match c.links.get_mut(&p) {
            Some(l) => l.poll(now),
            None => return,
        };
        if frames.is_empty() {
            return;
        }
        let st = &self.0.stats;
        let mut buf = Vec::new();
        for f in &frames {
            st.add(&st.frames_tx, 1);
            match codec::encode_frame(self.0.format, f) {
                Ok(b) => buf.extend_from_slice(&b),
                Err(_) => st.add(&st.decode_errors, 1),
            }
        }
        let w = self.writer(c, p, &addr);
        let _ = w.send(buf);
    }

    fn writer(&self, c: &mut Core, p: ProcId, addr: &str) -> mpsc::UnboundedSender<Vec<u8>> {
        if let Some(w) = c.writers.get(&p)
            && w.addr == addr
            && !w.tx.is_closed()
        {
            return w.tx.clone();
        }
        let (tx, rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let node = self.clone();
        let a = addr.to_owned();
        let h = tokio::spawn(async move { node.write_loop(a, rx).await });
        lock(&self.0.tasks).push(h);
        c.writers.insert(
            p,
            Writer {
                addr: addr.to_owned(),
                tx: tx.clone(),
            },
        );
        tx
    }

    fn hold(&self, c: &mut Core, to: ClientId, update: Update, reason: &str, wall: u64, now: u64) {
        let id = update.id;
        let out: HoldOutcome = c.pending.hold(to, update, wall, now);
        let st = &self.0.stats;
        if out.held {
            st.add(&st.pending_held, 1);
            let n = c.pending.held_for(to) as u64;
            self.log(EventKind::PendingHeld, |e| {
                e.field("update", id.to_string())
                    .field("to", to.to_string())
                    .field("held", n)
                    .field("reason", reason)
            });
        }
        for (gone, why) in out.dropped {
            self.count_pending_drop(why);
            self.log(EventKind::PendingDropped, |e| {
                e.field("update", gone.to_string())
                    .field("to", to.to_string())
                    .field("reason", why.as_str())
            });
        }
    }

    fn count_pending_drop(&self, why: DropReason) {
        let st = &self.0.stats;
        let c = match why {
            DropReason::Obsolete => &st.pending_dropped_obsolete,
            DropReason::Retention => &st.pending_dropped_retention,
            DropReason::Expired => &st.pending_dropped_expired,
            DropReason::Destinations => &st.pending_dropped_destinations,
        };
        st.add(c, 1);
    }

    /// `p` answered: mark it Up, and deliver what was held for its users.
    fn mark_up(&self, c: &mut Core, p: ProcId, now: u64) {
        let Some(s) = c.peers.get_mut(&p) else {
            return;
        };
        let was = s.status;
        s.status = PeerStatus::Up;
        s.backoff = self.0.cfg.reconnect_min_ms;
        if was == PeerStatus::Down {
            let down_ms = s.down_since.take().map_or(0, |t| now.saturating_sub(t));
            let st = &self.0.stats;
            st.add(&st.peers_up, 1);
            self.log(EventKind::PeerUp, |e| {
                e.field("peer", p.to_string()).field("down_ms", down_ms)
            });
        }
        self.flush_pending(c, p, now);
    }

    fn flush_pending(&self, c: &mut Core, p: ProcId, now: u64) {
        let wall = now_ms();
        for u in c.pending.users_of(p) {
            let t = c.pending.take(u, wall, now);
            for id in &t.expired {
                self.count_pending_drop(DropReason::Expired);
                self.log(EventKind::PendingDropped, |e| {
                    e.field("update", id.to_string())
                        .field("to", u.to_string())
                        .field("reason", "expired")
                });
            }
            if t.updates.is_empty() {
                continue;
            }
            let n = t.updates.len() as u64;
            self.log(EventKind::PendingDelivered, |e| {
                e.field("to", u.to_string())
                    .field("updates", n)
                    .field("held_ms_max", t.held_ms_max)
            });
            for chunk in t.updates.chunks(PENDING_BATCH) {
                self.push(
                    c,
                    p,
                    PeerMsg::Pending {
                        to: u,
                        updates: chunk.to_vec(),
                    },
                    now,
                );
            }
        }
        self.pump(c, p, now);
    }

    /// The link to `p` failed: `p` is Down. What was waiting on it is held
    /// for its addressees.
    fn mark_down(&self, c: &mut Core, p: ProcId, why: &str, now: u64) {
        let wall = now_ms();
        let unacked = c.links.get(&p).map_or(0, PeerLink::unacked);
        let back = c.links.get_mut(&p).map(PeerLink::reset).unwrap_or_default();
        if let Some(s) = c.peers.get_mut(&p) {
            s.status = PeerStatus::Down;
            s.down_since = Some(now);
            s.next_probe = now + s.backoff;
        }
        let st = &self.0.stats;
        st.add(&st.peers_down, 1);
        self.log(EventKind::PeerDown, |e| {
            e.field("peer", p.to_string())
                .field("reason", why)
                .field("unacked", unacked as u64)
        });
        for m in back {
            match m {
                PeerMsg::Update { to, update } => {
                    self.hold(c, to, update, "link_failed", wall, now);
                }
                PeerMsg::Pending { to, updates } => {
                    for u in updates {
                        self.hold(c, to, u, "link_failed", wall, now);
                    }
                }
                _ => {}
            }
        }
    }

    // ------------------------------------------------------------ the timer

    fn tick(&self) {
        let now = self.mono();
        let offline = self.is_offline();
        let mut c = lock(&self.0.core);
        if offline {
            c.offline = true;
            return;
        }
        if c.offline {
            // Back from offline: resend everything at once, restart the
            // timeouts, and say hello to every peer so they deliver what
            // they held for this process's users.
            c.offline = false;
            let hello = self.hello(&c, false);
            for p in c.d.known_procs() {
                match c.links.get_mut(&p) {
                    Some(l) => {
                        l.kick(now);
                        l.push(hello.clone());
                    }
                    None => {
                        self.link(&mut c, p);
                    }
                }
                if let Some(s) = c.peers.get_mut(&p)
                    && s.status == PeerStatus::Down
                {
                    s.next_probe = now;
                }
            }
        }
        let procs: Vec<ProcId> = c.links.keys().copied().collect();
        for p in procs {
            let status = c.peers.get(&p).map_or(PeerStatus::Unknown, |s| s.status);
            if status == PeerStatus::Down {
                let due = c.peers.get(&p).is_some_and(|s| now >= s.next_probe);
                if due {
                    // Probe: a fresh stream that opens with a hello.
                    let hello = self.hello(&c, false);
                    let l = c.links.get_mut(&p).expect("exists");
                    l.reset();
                    l.push(hello);
                    let max = self.0.cfg.reconnect_max_ms;
                    if let Some(s) = c.peers.get_mut(&p) {
                        s.backoff = (s.backoff * 2).min(max);
                        s.next_probe = now + s.backoff;
                    }
                }
            } else if let Some(f) = c.links.get(&p).and_then(|l| l.failure(now)) {
                self.mark_down(&mut c, p, f.as_str(), now);
                continue;
            }
            self.pump(&mut c, p, now);
        }
        if now >= c.last_prune + 1_000 {
            c.last_prune = now;
            let wall = now_ms();
            c.d.prune(wall, now);
            for (to, id, why) in c.pending.prune(wall, now) {
                self.count_pending_drop(why);
                self.log(EventKind::PendingDropped, |e| {
                    e.field("update", id.to_string())
                        .field("to", to.to_string())
                        .field("reason", why.as_str())
                });
            }
        }
        let sample = self.0.log.is_some() && now >= c.last_sample + 1_000;
        if sample {
            c.last_sample = now;
        }
        let links: Vec<_> = c.links.values().map(PeerLink::stats).collect();
        let held = c.pending.len() as u64;
        let seen = c.d.seen_len() as u64;
        drop(c);
        let st = &self.0.stats;
        let sum = |f: fn(&crate::link::LinkStats) -> u64| links.iter().map(f).sum::<u64>();
        st.retransmits
            .store(sum(|l| l.retransmitted), Ordering::Relaxed);
        st.bare_acks.store(sum(|l| l.bare_acks), Ordering::Relaxed);
        st.link_duplicates
            .store(sum(|l| l.duplicates), Ordering::Relaxed);
        st.msgs_sent.store(sum(|l| l.sent_new), Ordering::Relaxed);
        if sample {
            let snap = st.snapshot();
            self.log(EventKind::ResourceSample, |mut e| {
                e = e
                    .field("scope", "peer")
                    .field("proc", self.0.me.to_string())
                    .field("held_now", held)
                    .field("seen_now", seen);
                for (k, v) in snap.fields() {
                    e = e.field(k, v);
                }
                e
            });
        }
    }

    // ------------------------------------------------------------ receiving

    fn on_frame(&self, frame: PeerFrame) {
        if frame.version != PEER_PROTOCOL_VERSION {
            self.0.stats.add(&self.0.stats.decode_errors, 1);
            return;
        }
        if self.is_offline() {
            self.0.stats.add(&self.0.stats.dropped_offline, 1);
            return;
        }
        let now = self.mono();
        let wall = now_ms();
        let from = frame.from;
        if from == self.0.me {
            return;
        }
        let mut c = lock(&self.0.core);
        if let PeerMsg::Hello(h) = &frame.body {
            // Learn the address before acknowledging anything.
            c.d.set_addr(from, &h.listen);
        }
        let r = self.link(&mut c, from).on_receive(frame, now);
        let st = &self.0.stats;
        for m in &r.acked {
            if let PeerMsg::Pending { updates, .. } = m {
                st.add(&st.pending_delivered, updates.len() as u64);
                c.pending.delivered(updates.len() as u64);
            }
        }
        let status = c.peers.get(&from).map(|s| s.status);
        if status != Some(PeerStatus::Up) {
            self.mark_up(&mut c, from, now);
        }
        if let Some(body) = r.body {
            st.add(&st.msgs_received, 1);
            self.handle(&mut c, from, body, wall, now);
        }
        self.pump(&mut c, from, now);
    }

    fn handle(&self, c: &mut Core, from: ProcId, body: PeerMsg, wall: u64, now: u64) {
        match body {
            PeerMsg::Ack => {}
            PeerMsg::Hello(h) => {
                c.d.on_hello(&h);
                if !h.reply {
                    // A fresh hello: the peer is back (from offline, a
                    // restart, or a probe). Resend what waits for it at once
                    // rather than at the next backed-off retransmission, or
                    // a short silence ends in a false Down (DL-091).
                    let rto = self.0.cfg.retransmit_ms;
                    if let Some(l) = c.links.get_mut(&from)
                        && l.stalled(now, rto)
                    {
                        l.resend_now();
                    }
                    let reply = self.hello(c, true);
                    self.push(c, from, reply, now);
                }
                self.flush_pending(c, from, now);
            }
            PeerMsg::Subscribe { user, zones } => c.d.on_subscribe(from, user, &zones),
            PeerMsg::Update { to, update } => self.receive(c, from, to, update, true, wall, now),
            PeerMsg::Pending { to, updates } => {
                for u in updates {
                    self.receive(c, from, to, u, false, wall, now);
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn receive(
        &self,
        c: &mut Core,
        from: ProcId,
        to: ClientId,
        update: Update,
        live: bool,
        wall: u64,
        now: u64,
    ) {
        let st = &self.0.stats;
        st.add(&st.updates_received, 1);
        let peers = &c.peers;
        let is_up = |p: ProcId| peers.get(&p).is_none_or(|s| s.status != PeerStatus::Down);
        let r = c.d.on_update(from, to, &update, live, wall, now, is_up);
        let latency = wall as i64 - update.sent_at_ms as i64;
        let mut delivered_to = 0u64;
        match &r {
            Receipt::Duplicate => st.add(&st.duplicates, 1),
            Receipt::Stale => st.add(&st.stale, 1),
            Receipt::Obsolete => st.add(&st.obsolete, 1),
            Receipt::Fresh { local, .. } => {
                st.add(&st.hop_sum, u64::from(update.hop));
                st.max(&st.hop_max, u64::from(update.hop));
                if !local.is_empty() {
                    delivered_to = local.len() as u64;
                    st.add(&st.delivered_updates, 1);
                    st.add(&st.delivered_users, delivered_to);
                    let _ = self.0.deliveries.send(Delivery {
                        users: local.clone(),
                        update: update.clone(),
                        from,
                        latency_ms: latency,
                        pending: !live,
                    });
                }
            }
        }
        if self.0.log_receipts {
            self.log(EventKind::P2pRecv, |e| {
                e.field("update", update.id.to_string())
                    .field("zone", update.zone.0)
                    .field("from", from.to_string())
                    .field("hop", update.hop)
                    .field("duplicate", r == Receipt::Duplicate)
                    .field("outcome", r.as_str())
                    .field("delivered_to", delivered_to)
                    .field("latency_ms", latency)
                    .field("pending", !live)
            });
        }
        if let Receipt::Fresh {
            forward,
            forwarded: Some(next),
            ..
        } = r
        {
            let targets: Vec<Target> = forward;
            for t in &targets {
                self.push(
                    c,
                    t.proc,
                    PeerMsg::Update {
                        to: t.to,
                        update: (*next).clone(),
                    },
                    now,
                );
                st.add(&st.update_sends, 1);
                st.add(&st.forwarded, 1);
            }
            for t in &targets {
                self.pump(c, t.proc, now);
            }
            self.log(EventKind::P2pForward, |e| {
                e.field("update", next.id.to_string())
                    .field("zone", next.zone.0)
                    .field("hop", next.hop)
                    .field("targets", targets.len() as u64)
            });
        }
    }

    // ------------------------------------------------------------ sockets

    async fn read_loop(self, stream: TcpStream) {
        let mut r = BufReader::with_capacity(1 << 16, stream);
        let st = &self.0.stats;
        loop {
            let mut prefix = [0u8; 4];
            if r.read_exact(&mut prefix).await.is_err() {
                return;
            }
            let Ok(len) = codec::frame_len(prefix) else {
                st.add(&st.decode_errors, 1);
                return;
            };
            let mut body = vec![0u8; len];
            if r.read_exact(&mut body).await.is_err() {
                return;
            }
            st.add(&st.bytes_rx, 4 + len as u64);
            st.add(&st.frames_rx, 1);
            match codec::decode::<PeerFrame>(self.0.format, &body) {
                Ok(f) => self.on_frame(f),
                Err(_) => st.add(&st.decode_errors, 1),
            }
        }
    }

    async fn write_loop(self, addr: String, mut rx: mpsc::UnboundedReceiver<Vec<u8>>) {
        let st = &self.0.stats;
        let timeout = Duration::from_millis(self.0.cfg.connect_timeout_ms);
        let mut conn: Option<TcpStream> = None;
        while let Some(mut buf) = rx.recv().await {
            while buf.len() < WRITE_BATCH {
                match rx.try_recv() {
                    Ok(more) => buf.extend_from_slice(&more),
                    Err(_) => break,
                }
            }
            if conn.is_none() {
                match tokio::time::timeout(timeout, TcpStream::connect(&addr)).await {
                    Ok(Ok(s)) => {
                        let _ = s.set_nodelay(true);
                        st.add(&st.connects, 1);
                        conn = Some(s);
                    }
                    _ => {
                        // Dropped; the link resends after its timer.
                        st.add(&st.connect_failures, 1);
                        continue;
                    }
                }
            }
            let s = conn.as_mut().expect("connected");
            if s.write_all(&buf).await.is_ok() {
                st.add(&st.bytes_tx, buf.len() as u64);
            } else {
                conn = None;
            }
        }
    }
}

pub fn strategy_name(s: Dissemination) -> &'static str {
    match s {
        Dissemination::Gossip => "gossip",
        Dissemination::Direct => "direct",
    }
}

/// Whether `addr` could be a peer endpoint (`host:port`, port not 0).
pub fn is_endpoint(addr: &str) -> bool {
    usable_addr(addr)
}
