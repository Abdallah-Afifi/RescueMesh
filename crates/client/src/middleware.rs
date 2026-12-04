//! The client middleware (`docs/protocol-v2.md` Sections 5.3 and 5.5).
//!
//! One [`Middleware`] per client process owns the network and the settings
//! shared by every simulated user in it; each user is a [`Client`]. A call to
//! [`Client::submit`]:
//!
//! 1. gives the operation a [`ReqId`] = (client, process incarnation, next
//!    sequence number), unchanged by retries, which is what makes retries
//!    idempotent;
//! 2. multicasts `REQ(reqID, op, rtt[1..3], ackedUpTo)` to all three nodes;
//! 3. waits for the first `Ok` reply from any node. A `Busy` or `Error`
//!    reply shortens the wait: the client backs off and resends;
//! 4. on timeout, resends the same request to all three nodes, with the
//!    timeout multiplied by `backoff_factor` each time and ±25% random
//!    jitter, at most `max_retries` times;
//! 5. reports `ackedUpTo`, the highest sequence number below which every
//!    reply has been received, so nodes can forget those request-table rows.
//!
//! The first timeout is `timeout_initial_ms` (2 s); once enough samples exist
//! it is `timeout_p99_multiple` × the observed p99 of single-attempt latency
//! (design log DL-024). Latency is always measured on this process's own
//! clock, from the first send to the first `Ok` reply.

use crate::eventlog::EventLog;
use crate::net::{ClientNet, NetConfig, Registration};
use crate::offline::{Link, OfflineManager, Queued, ReconcileStats};
use crate::rng::{Rng, seed_from};
use proto::codec::{self, CodecError};
use proto::config::{ClientCfg, Config};
use proto::event::EventKind;
use proto::{
    ChangesSince, ClaimItem, ClientId, ClientMsg, ClientReq, MAX_CHANGE_ITEMS, NodeId, Op,
    OpResult, PROTOCOL_VERSION, Query, ReplyBody, ReqId, Request, Seq, Version,
};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{self, Instant};

/// Run phase stamped on each request's events so the analysis can discard the
/// warm-up (spec p. 5, statistically meaningful results).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Warmup,
    Measure,
    Cooldown,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Warmup => "warmup",
            Phase::Measure => "measure",
            Phase::Cooldown => "cooldown",
        }
    }

    fn from_u8(v: u8) -> Phase {
        match v {
            0 => Phase::Warmup,
            1 => Phase::Measure,
            _ => Phase::Cooldown,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RetryPolicy {
    pub timeout_initial: Duration,
    pub p99_multiple: u32,
    pub max_retries: u32,
    pub backoff_factor: f64,
    pub min_timeout: Duration,
    pub max_timeout: Duration,
    /// Base delay before resending after a `Busy` or `Error` reply.
    pub busy_base: Duration,
    /// Samples needed before the adaptive timeout replaces the initial one.
    pub min_samples: usize,
}

impl RetryPolicy {
    pub fn from_cfg(c: &ClientCfg) -> RetryPolicy {
        RetryPolicy {
            timeout_initial: Duration::from_millis(c.timeout_initial_ms),
            p99_multiple: c.timeout_p99_multiple,
            max_retries: c.max_retries,
            backoff_factor: c.backoff_factor,
            min_timeout: Duration::from_millis(100),
            max_timeout: Duration::from_secs(30),
            busy_base: Duration::from_millis(50),
            min_samples: 200,
        }
    }

    /// Timeout for attempt number `attempt` (0 is the first send).
    pub fn attempt_timeout(&self, base: Duration, attempt: u32, rng: &mut Rng) -> Duration {
        let growth = self.backoff_factor.powi(attempt as i32);
        let jitter = 0.75 + 0.5 * rng.unit();
        base.mul_f64(growth * jitter).min(self.max_timeout)
    }

    /// How long to wait after a `Busy` reply before resending.
    pub fn busy_delay(&self, attempt: u32, rng: &mut Rng) -> Duration {
        let growth = self.backoff_factor.powi(attempt as i32);
        let jitter = 0.5 + rng.unit();
        self.busy_base
            .mul_f64(growth * jitter)
            .min(self.max_timeout)
    }
}

/// Rolling window of recent single-attempt latencies, for the adaptive timeout.
struct LatencyWindow {
    samples: Mutex<VecDeque<u32>>,
    recorded: AtomicU64,
    p99_us: AtomicU64,
    min_samples: usize,
}

const WINDOW: usize = 4096;
const RECOMPUTE_EVERY: u64 = 128;

impl LatencyWindow {
    fn new(min_samples: usize) -> LatencyWindow {
        LatencyWindow {
            samples: Mutex::new(VecDeque::with_capacity(WINDOW)),
            recorded: AtomicU64::new(0),
            p99_us: AtomicU64::new(0),
            min_samples,
        }
    }

    fn record(&self, us: u64) {
        let mut s = self.samples.lock().unwrap_or_else(|e| e.into_inner());
        if s.len() == WINDOW {
            s.pop_front();
        }
        s.push_back(u32::try_from(us).unwrap_or(u32::MAX));
        let n = self.recorded.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_multiple_of(RECOMPUTE_EVERY) && s.len() >= self.min_samples {
            let mut v: Vec<u32> = s.iter().copied().collect();
            v.sort_unstable();
            let idx = (v.len() * 99).div_ceil(100) - 1;
            self.p99_us.store(u64::from(v[idx]), Ordering::Relaxed);
        }
    }

    fn p99(&self) -> Option<Duration> {
        match self.p99_us.load(Ordering::Relaxed) {
            0 => None,
            us => Some(Duration::from_micros(us)),
        }
    }
}

struct Inner {
    net: ClientNet,
    policy: RetryPolicy,
    incarnation: u32,
    log: Option<Arc<EventLog>>,
    window: LatencyWindow,
    phase: AtomicU8,
    submitted: AtomicU64,
    completed: AtomicU64,
    gave_up: AtomicU64,
    retries: AtomicU64,
    inflight: AtomicU32,
    offline: Mutex<Option<Arc<OfflineManager>>>,
}

/// Counters for the sampler and the run summary.
#[derive(Debug, Clone, Copy, Default)]
pub struct MiddlewareStats {
    pub submitted: u64,
    pub completed: u64,
    pub gave_up: u64,
    /// Resends beyond the first send, summed over all requests.
    pub retries: u64,
    pub inflight: u32,
}

#[derive(Clone)]
pub struct Middleware(Arc<Inner>);

impl Middleware {
    /// Starts the network tasks; call inside a tokio runtime. `incarnation`
    /// must be random per process start (see [`fresh_incarnation`]).
    pub fn start(cfg: &Config, log: Option<Arc<EventLog>>, incarnation: u32) -> Middleware {
        Middleware::with_net(
            &NetConfig::from_config(cfg),
            RetryPolicy::from_cfg(&cfg.client),
            log,
            incarnation,
        )
    }

    pub fn with_net(
        net: &NetConfig,
        policy: RetryPolicy,
        log: Option<Arc<EventLog>>,
        incarnation: u32,
    ) -> Middleware {
        let window = LatencyWindow::new(policy.min_samples);
        Middleware(Arc::new(Inner {
            net: ClientNet::start(net),
            policy,
            incarnation,
            log,
            window,
            phase: AtomicU8::new(0),
            submitted: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            gave_up: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            inflight: AtomicU32::new(0),
            offline: Mutex::new(None),
        }))
    }

    /// A simulated user. Cheap to create; owns its own sequence numbers.
    pub fn client(&self, id: ClientId) -> Client {
        Client {
            mw: self.clone(),
            id,
            next_seq: AtomicU64::new(0),
            acks: Arc::new(Mutex::new(AckTracker::default())),
        }
    }

    pub fn set_phase(&self, p: Phase) {
        self.0.phase.store(p as u8, Ordering::Relaxed);
    }

    pub fn phase(&self) -> Phase {
        Phase::from_u8(self.0.phase.load(Ordering::Relaxed))
    }

    pub fn incarnation(&self) -> u32 {
        self.0.incarnation
    }

    pub fn net(&self) -> &ClientNet {
        &self.0.net
    }

    pub fn stats(&self) -> MiddlewareStats {
        let i = &self.0;
        MiddlewareStats {
            submitted: i.submitted.load(Ordering::Relaxed),
            completed: i.completed.load(Ordering::Relaxed),
            gave_up: i.gave_up.load(Ordering::Relaxed),
            retries: i.retries.load(Ordering::Relaxed),
            inflight: i.inflight.load(Ordering::Relaxed),
        }
    }

    /// The timeout the next first attempt will use, before jitter.
    pub fn base_timeout(&self) -> Duration {
        let p = &self.0.policy;
        match self.0.window.p99() {
            Some(p99) => (p99 * p.p99_multiple).clamp(p.min_timeout, p.max_timeout),
            None => p.timeout_initial,
        }
    }

    /// Waits until the connections to all three nodes are up, or the timeout
    /// passes. Requests sent earlier are not lost for good (they are retried)
    /// but would start with a needless timeout.
    pub async fn wait_connected(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if self.0.net.stats().connected.load(Ordering::Relaxed) == 0b111 {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Attaches the offline state of this process (Phase 2, DL-087). It is
    /// shared by every simulated user of the process: the switch is per
    /// process (plan decision 11).
    pub fn attach_offline_manager(&self, manager: Arc<OfflineManager>) {
        *lock(&self.0.offline) = Some(manager);
    }

    pub fn offline_manager(&self) -> Option<Arc<OfflineManager>> {
        lock(&self.0.offline).clone()
    }

    /// Whether the link to the cloud is down (offline or reconnecting).
    pub fn is_offline(&self) -> bool {
        self.offline_manager()
            .is_some_and(|m| m.link() != Link::Online)
    }

    /// The link goes down: nothing more reaches the cloud, requests in
    /// flight stop and their writes join the outbox (module `offline`).
    /// Does nothing without an offline manager.
    pub fn go_offline(&self) {
        if let Some(m) = self.offline_manager() {
            m.go_offline();
        }
    }

    /// Brings the cache up to date with what changed in its zones, through
    /// `reader` (a client used only for these reads). Returns the items
    /// fetched and the pages it took. Not while the link is down.
    pub async fn sync_cache(&self, reader: &Client) -> Result<(usize, usize), SubmitError> {
        let Some(m) = self.offline_manager() else {
            return Ok((0, 0));
        };
        if m.link() == Link::Offline {
            return Err(SubmitError::Offline);
        }
        let zones: Vec<_> = m.zones().iter().copied().collect();
        if zones.is_empty() {
            // A process that follows no zones keeps no cache.
            return Ok((0, 0));
        }
        let (mut fetched, mut pages) = (0, 0);
        loop {
            let after = lock(&m.cache).upto;
            let op = Op::Query(Query::ChangesSince(ChangesSince {
                zones: zones.clone(),
                after,
                limit: MAX_CHANGE_ITEMS,
            }));
            // Tagged so the analysis keeps these reads out of the measured
            // latency and throughput.
            let done = reader
                .submit_tagged(op, Instant::now(), Some("reconcile"))
                .await?;
            match done.result {
                OpResult::Changes(c) => {
                    let mut cache = lock(&m.cache);
                    fetched += cache.apply(&c);
                    cache.prune(now_ms());
                    drop(cache);
                    pages += 1;
                    if c.complete {
                        return Ok((fetched, pages));
                    }
                }
                other => {
                    return Err(SubmitError::GaveUp {
                        req: done.req,
                        attempts: done.attempts,
                        latency: done.latency,
                        last_error: Some(format!("catch-up refused: {other:?}")),
                    });
                }
            }
        }
    }

    /// The link comes back: catch up, find conflicts, replay the outbox in
    /// order under the original request IDs, go online, catch up again
    /// (module `offline`). If the cloud cannot be reached, or the link is
    /// taken down meanwhile, the link is down again, the outbox keeps what
    /// was not replayed, the episode's totals so far are kept, and the error
    /// is returned so the caller can try later. Only one reconnect runs at a
    /// time: a second call while one is running returns at once.
    pub async fn reconnect(&self, reader: &Client) -> Result<ReconcileStats, SubmitError> {
        let Some(m) = self.offline_manager() else {
            return Ok(ReconcileStats::default());
        };
        if !m.transition(&[Link::Offline], Link::Reconnecting) {
            return Ok(ReconcileStats::default());
        }
        // The time offline is measured once, to the first attempt; the delay
        // runs from there to the end, across attempts that failed.
        let (offline_ms, first_attempt) = {
            let mut ep = lock(&m.episode);
            let first = ep.1.is_none();
            if first {
                ep.1 = Some(std::time::Instant::now());
                ep.0.offline_ms = m.offline_for_ms();
            }
            (ep.0.offline_ms, first)
        };
        if first_attempt {
            let queued = m.queued() as u64;
            m.log_event(EventKind::OfflineEnd, |e| {
                e.field("offline_ms", offline_ms).field("queued", queued)
            });
        }
        if let Err(e) = self.reconcile(&m, reader).await {
            // Down again: the episode goes on, its totals kept.
            m.transition(&[Link::Reconnecting], Link::Offline);
            return Err(e);
        }
        let upto = lock(&m.cache).upto;
        let mut ep = lock(&m.episode);
        let delay_ms = ep.1.map_or(0, |t| t.elapsed().as_millis() as u64);
        ep.0.delay_ms = delay_ms;
        ep.0.upto = upto;
        let done = std::mem::take(&mut ep.0);
        ep.1 = None;
        drop(ep);
        lock(&m.reported).clear();
        m.back();
        let s2 = done.clone();
        m.log_event(EventKind::Reconciled, |e| {
            e.field("offline_ms", s2.offline_ms)
                .field("delay_ms", s2.delay_ms)
                .field("replayed", s2.replayed as u64)
                .field("obsolete_dropped", s2.obsolete_dropped as u64)
                .field("unsendable", s2.unsendable as u64)
                .field("fetched", s2.fetched as u64)
                .field("pages", s2.pages as u64)
                .field("concurrent_updates", s2.concurrent_updates as u64)
                .field("refused_on_replay", s2.refused_on_replay as u64)
                .field("claims_reconciling", s2.claims_reconciling as u64)
                .field("claims_refused", s2.claims_refused as u64)
                .field("upto", s2.upto.0)
        });
        Ok(done)
    }

    /// One reconnect attempt; counts go into the episode's totals as they
    /// happen, so a failed attempt's work is not lost from them.
    async fn reconcile(&self, m: &OfflineManager, reader: &Client) -> Result<(), SubmitError> {
        let add = |f: &dyn Fn(&mut ReconcileStats)| f(&mut lock(&m.episode).0);

        // 1. What changed while away.
        let (f, p) = self.sync_cache(reader).await?;
        add(&|s| {
            s.fetched += f;
            s.pages += p;
        });

        // 2. Queued updates whose target the cloud changed after the cache's
        // last catch-up before they were queued: concurrent with them, as
        // far as the client can tell. The owner's change still goes in.
        let concurrent: Vec<(ReqId, proto::ResourceId)> = {
            let cache = lock(&m.cache);
            let mut reported = lock(&m.reported);
            lock(&m.outbox)
                .iter()
                .filter_map(|q| {
                    let t = q.target?;
                    let changed = cache.version_of(t)? > q.base;
                    (changed && reported.insert(q.req.id)).then_some((q.req.id, t))
                })
                .collect()
        };
        for (req, resource) in &concurrent {
            let resource = resource.to_string();
            m.log_event(EventKind::Conflict, |e| {
                e.req(req)
                    .field("conflict_type", "concurrent_update")
                    .field("resource", resource)
            });
        }
        let n = concurrent.len();
        add(&|s| s.concurrent_updates += n);

        // 3. Replay in order. Writes made meanwhile join the back of the
        // queue; the link goes online, under the queue's lock, only once it
        // is empty, so no new write can overtake an older one.
        loop {
            let next = {
                let outbox = lock(&m.outbox);
                match outbox.front() {
                    Some(q) => q.clone(),
                    None => {
                        if !m.transition(&[Link::Reconnecting], Link::Online) {
                            // Taken down meanwhile (an operator, a schedule).
                            return Err(SubmitError::Offline);
                        }
                        m.truncate_file();
                        break;
                    }
                }
            };
            let id = next.req.id;
            let pop = || {
                let mut outbox = lock(&m.outbox);
                if let Some(i) = outbox.iter().position(|q| q.req.id == id) {
                    outbox.remove(i);
                }
            };
            if next.expires_at_ms.is_some_and(|t| t <= now_ms()) {
                pop();
                next.complete();
                add(&|s| s.obsolete_dropped += 1);
                continue;
            }
            // A speculative claim: did its item change since it was seen?
            let changed = claim_of(&next.req.op).and_then(|(item, seen)| {
                let now = lock(&m.cache).version_of(item.id())?;
                Some(seen.is_some_and(|v| Version::from(now) != v))
            });
            match self.replay(&next).await {
                Ok(done) => {
                    pop();
                    add(&|s| s.replayed += 1);
                    let claim = claim_of(&next.req.op);
                    self.log_claim(&next.req, &done, "reconcile", changed);
                    match (&done.result, claim) {
                        (OpResult::Refused(why), Some((item, Some(_)))) => {
                            add(&|s| {
                                s.refused_on_replay += 1;
                                s.claims_refused += 1;
                            });
                            let (why, item) = (why.clone(), item_name(item));
                            m.log_event(EventKind::Conflict, |e| {
                                e.req(&id)
                                    .field("conflict_type", "speculative_refused")
                                    .field("item", item)
                                    .field("reason", why)
                            });
                        }
                        // Not a claim, or an online claim queued after it
                        // was sent.
                        (OpResult::Refused(why), _) => {
                            add(&|s| s.refused_on_replay += 1);
                            let why = why.clone();
                            m.log_event(EventKind::Conflict, |e| {
                                e.req(&id)
                                    .field("conflict_type", "refused_on_replay")
                                    .field("reason", why)
                            });
                        }
                        (OpResult::Reconciling(l), _) => {
                            add(&|s| s.claims_reconciling += 1);
                            let (item, other) =
                                (item_name(l.item), l.reconciling_with.map(|o| o.to_string()));
                            m.log_event(EventKind::Conflict, |e| {
                                e.req(&id)
                                    .field("conflict_type", "reconciling")
                                    .field("item", item)
                                    .field("lease", id.to_string())
                                    .field("other", other)
                            });
                        }
                        _ => {}
                    }
                }
                Err(SubmitError::Encode(e)) => {
                    // It can never be sent; dropping it keeps one bad entry
                    // from holding the process offline for good.
                    pop();
                    add(&|s| s.unsendable += 1);
                    let why = e.to_string();
                    m.log_event(EventKind::Conflict, |ev| {
                        ev.req(&id)
                            .field("conflict_type", "unsendable")
                            .field("reason", why)
                    });
                }
                Err(e) => return Err(e),
            }
        }

        // 4. Catch up once more, to see the replayed writes committed. The
        // link is up again; a failure here only leaves the cache behind.
        if let Ok((f, p)) = self.sync_cache(reader).await {
            add(&|s| {
                s.fetched += f;
                s.pages += p;
            });
        }
        Ok(())
    }

    /// Sends a queued request again, under its original id. Its timestamp is
    /// renewed: the cloud orders and times the write when it arrives, and an
    /// old timestamp would drag the committed clients' clock back for every
    /// client (DL-072). Completes the sequence number when answered (or if
    /// it cannot be encoded); leaves it outstanding if the cloud cannot be
    /// reached, since the entry stays queued.
    async fn replay(&self, q: &Queued) -> Result<Completed, SubmitError> {
        let inner = &*self.0;
        let acks = q
            .acks
            .clone()
            .unwrap_or_else(|| Arc::new(Mutex::new(AckTracker::default())));
        let mut req = q.req.clone();
        req.sent_at_ms = now_ms();
        let ctx = ReqCtx {
            op: op_name(&req.op),
            phase: "reconcile",
            req,
            started: Instant::now(),
        };
        inner.inflight.fetch_add(1, Ordering::Relaxed);
        let mut reg = inner.net.register(q.req.id);
        let out = self.drive(&ctx, &mut reg, &acks).await;
        inner.inflight.fetch_sub(1, Ordering::Relaxed);
        match &out {
            Ok(c) => {
                inner.completed.fetch_add(1, Ordering::Relaxed);
                inner
                    .retries
                    .fetch_add(u64::from(c.attempts - 1), Ordering::Relaxed);
                q.complete();
            }
            Err(SubmitError::Encode(_)) => q.complete(),
            Err(SubmitError::GaveUp { attempts, .. }) => {
                inner.gave_up.fetch_add(1, Ordering::Relaxed);
                inner
                    .retries
                    .fetch_add(u64::from(attempts - 1), Ordering::Relaxed);
            }
            Err(_) => {}
        }
        out
    }

    pub fn shutdown(&self) {
        self.0.net.shutdown();
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Resolves when the link goes down; never, without an offline manager.
async fn link_down(rx: &mut Option<tokio::sync::watch::Receiver<Link>>) {
    let Some(rx) = rx else {
        return std::future::pending().await;
    };
    loop {
        if *rx.borrow_and_update() == Link::Offline {
            return;
        }
        if rx.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

/// A random incarnation number for a starting process (DL-021). Mixes the
/// wall clock, the process ID and a caller-supplied salt.
pub fn fresh_incarnation(salt: u64) -> u32 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mixed = seed_from(&[nanos, u64::from(std::process::id()), salt]);
    (mixed >> 32) as u32
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The item of a claim, and the version it was made against (`None`
/// online); `None` for any other operation.
pub fn claim_of(op: &Op) -> Option<(ClaimItem, Option<Version>)> {
    match op {
        Op::ClaimResource {
            resource,
            seen_version,
            ..
        } => Some((ClaimItem::Resource(*resource), *seen_version)),
        Op::ClaimTask {
            incident,
            seen_version,
            ..
        } => Some((ClaimItem::Task(*incident), *seen_version)),
        _ => None,
    }
}

/// Makes a claim speculative, against `seen`, unless it already is.
fn set_seen(op: &mut Op, seen: Version) {
    if let Op::ClaimResource { seen_version, .. } | Op::ClaimTask { seen_version, .. } = op
        && seen_version.is_none()
    {
        *seen_version = Some(seen);
    }
}

/// `resource:<id>` or `task:<id>`, for event logs.
pub fn item_name(item: ClaimItem) -> String {
    match item {
        ClaimItem::Resource(id) => format!("resource:{id}"),
        ClaimItem::Task(id) => format!("task:{id}"),
    }
}

pub fn op_name(op: &Op) -> &'static str {
    match op {
        Op::ReportIncident { .. } => "report_incident",
        Op::OfferResource { .. } => "offer_resource",
        Op::UpdateResource { .. } => "update_resource",
        Op::ClaimResource { .. } => "claim_resource",
        Op::ClaimTask { .. } => "claim_task",
        Op::RenewLease { .. } => "renew_lease",
        Op::ReleaseLease { .. } => "release_lease",
        Op::ResolveReconciling { .. } => "resolve_reconciling",
        Op::Presence(p) => p.name(),
        Op::Query(_) => "query",
    }
}

/// Highest `n` such that this client is finished with every sequence number
/// `1..=n`: each was answered or given up on. Requests complete out of order
/// when several are outstanding, and nodes may forget everything at or below
/// this value, so it must have no gaps.
///
/// A given-up request counts as finished: the client never sends it again,
/// and leaving it as a gap would stop the watermark for the rest of the run,
/// so nodes could never forget this user's rows and `above` would grow
/// without bound. A late execution of it is still harmless: the coordinator
/// commits at most one result per request (design log DL-048).
#[derive(Debug, Default)]
pub struct AckTracker {
    watermark: u64,
    above: BTreeSet<u64>,
}

impl AckTracker {
    pub fn complete(&mut self, seq: u64) {
        if seq <= self.watermark {
            return;
        }
        self.above.insert(seq);
        while self.above.remove(&(self.watermark + 1)) {
            self.watermark += 1;
        }
    }

    pub fn watermark(&self) -> u64 {
        self.watermark
    }
}

/// A successful request.
#[derive(Debug, Clone)]
pub struct Completed {
    pub req: ReqId,
    /// The node whose reply arrived first.
    pub from: NodeId,
    pub result: OpResult,
    /// Sends made, including the first.
    pub attempts: u32,
    /// First send to first `Ok` reply, on this process's clock.
    pub latency: Duration,
}

#[derive(Debug)]
pub enum SubmitError {
    /// No `Ok` reply after every allowed attempt.
    GaveUp {
        req: ReqId,
        attempts: u32,
        latency: Duration,
        /// Text of the last `Error` reply, if any arrived.
        last_error: Option<String>,
    },
    Encode(CodecError),
    /// The link is down: the write joined the outbox under this `ReqId` and
    /// will be replayed when the process reconnects (DL-087).
    QueuedOffline {
        req: ReqId,
    },
    /// The link is down: a read is not sent. `cached` is the local cache's
    /// answer, if it has one.
    OfflineRead {
        cached: Option<Box<OpResult>>,
    },
    /// The link is down and this operation is not queued: a presence
    /// operation, since a user that is offline should lapse from the
    /// directory, not refresh it late.
    Offline,
    /// The link went down while this request was being sent.
    WentOffline {
        req: ReqId,
    },
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubmitError::GaveUp {
                req,
                attempts,
                latency,
                last_error,
            } => write!(
                f,
                "request {req} gave up after {attempts} attempts in {latency:?} ({})",
                last_error.as_deref().unwrap_or("no reply")
            ),
            SubmitError::Encode(e) => write!(f, "cannot encode request: {e}"),
            SubmitError::QueuedOffline { req } => {
                write!(f, "request {req} was queued for replay after reconnect")
            }
            SubmitError::OfflineRead { cached } => write!(
                f,
                "offline: read {}",
                if cached.is_some() {
                    "answered from the local cache"
                } else {
                    "not answerable from the local cache"
                }
            ),
            SubmitError::Offline => write!(f, "offline: not sent"),
            SubmitError::WentOffline { req } => write!(f, "{req}: the link went down"),
        }
    }
}

impl std::error::Error for SubmitError {}

struct ReqCtx {
    req: Request,
    op: &'static str,
    phase: &'static str,
    started: Instant,
}

/// One simulated user. `submit` takes `&self`, so a user may have several
/// requests outstanding (the open-loop generator does this).
pub struct Client {
    mw: Middleware,
    id: ClientId,
    next_seq: AtomicU64,
    /// Shared with this user's queued writes, which complete their
    /// sequence numbers when replayed (DL-087).
    acks: Arc<Mutex<AckTracker>>,
}

impl Client {
    pub fn id(&self) -> ClientId {
        self.id
    }

    pub fn acked_up_to(&self) -> u64 {
        self.acks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watermark()
    }

    /// Sends `op` and waits for its result, retrying as described in the
    /// module documentation. Sequence numbers start at 1.
    pub async fn submit(&self, op: Op) -> Result<Completed, SubmitError> {
        self.submit_at(op, Instant::now()).await
    }

    /// Like [`Client::submit`], but the reported latency is measured from
    /// `scheduled`, the time the workload meant to issue the request. In an
    /// open-loop run a busy client may start a request late; that wait is part
    /// of what a user experiences, so it is counted rather than hidden
    /// (coordinated omission). A `scheduled` time in the future counts as now.
    pub async fn submit_at(&self, op: Op, scheduled: Instant) -> Result<Completed, SubmitError> {
        self.submit_tagged(op, scheduled, None).await
    }

    /// Like [`Client::submit`], logged under `phase` instead of the
    /// middleware's, so the analysis leaves it out of the workload's latency
    /// and throughput: the load generator's own bookkeeping, such as an
    /// owner looking for pairs in `Reconciling` (DL-090).
    pub async fn submit_as(&self, op: Op, phase: &'static str) -> Result<Completed, SubmitError> {
        self.submit_tagged(op, Instant::now(), Some(phase)).await
    }

    /// `submit_at` with the event log's `phase` set to `phase` instead of
    /// the run's (the offline catch-up reads use `reconcile`).
    pub(crate) async fn submit_tagged(
        &self,
        op: Op,
        scheduled: Instant,
        phase: Option<&'static str>,
    ) -> Result<Completed, SubmitError> {
        let inner = &*self.mw.0;
        let manager = self.mw.offline_manager();
        // The link is down (DL-087): reads use the cache and take no
        // sequence number; presence operations are not sent at all; other
        // writes join the outbox below, under their own request id.
        if let Some(m) = &manager {
            let link = m.link();
            if link == Link::Offline && !op.is_write() {
                return Err(self.offline_read(m, &op));
            }
            if link != Link::Online && matches!(op, Op::Presence(_)) {
                return Err(SubmitError::Offline);
            }
        }
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed) + 1;
        let id = ReqId {
            client: self.id,
            incarnation: inner.incarnation,
            seq,
        };
        let ctx = ReqCtx {
            op: op_name(&op),
            phase: phase.unwrap_or_else(|| self.mw.phase().as_str()),
            req: Request {
                id,
                sent_at_ms: now_ms(),
                op,
            },
            started: scheduled.min(Instant::now()),
        };
        let complete = || lock(&self.acks).complete(seq);
        if let Some(m) = &manager
            && m.link() != Link::Online
            && ctx.req.op.is_write()
        {
            if matches!(ctx.req.op, Op::Presence(_)) {
                // The link went down after the check above.
                complete();
                return Err(SubmitError::Offline);
            }
            // Offline, or reconnecting with older writes still to replay. If
            // the link came up meanwhile, it is sent below instead.
            if self.queue_as(m, &ctx, true) {
                return Err(SubmitError::QueuedOffline { req: id });
            }
        }
        inner.submitted.fetch_add(1, Ordering::Relaxed);
        let out = loop {
            inner.inflight.fetch_add(1, Ordering::Relaxed);
            let mut reg = inner.net.register(id);
            let out = self.mw.drive(&ctx, &mut reg, &self.acks).await;
            inner.inflight.fetch_sub(1, Ordering::Relaxed);
            match (&out, &manager) {
                // The link went down while it was being sent. A write may or
                // may not have reached the cloud: queue it under the same id
                // (the replay is idempotent, I1), its number outstanding
                // until then. If the link is already up again, send it again.
                // A claim already sent stays an online claim: it may have
                // been committed as one (DL-090).
                (Err(SubmitError::WentOffline { .. }), Some(m))
                    if ctx.req.op.is_write() && !matches!(ctx.req.op, Op::Presence(_)) =>
                {
                    if self.queue_as(m, &ctx, false) {
                        return Err(SubmitError::QueuedOffline { req: id });
                    }
                }
                _ => break out,
            }
        };
        match out {
            Ok(c) => {
                inner.completed.fetch_add(1, Ordering::Relaxed);
                inner
                    .retries
                    .fetch_add(u64::from(c.attempts - 1), Ordering::Relaxed);
                complete();
                self.mw.log_claim(&ctx.req, &c, ctx.phase, None);
                Ok(c)
            }
            Err(e @ SubmitError::GaveUp { attempts, .. }) => {
                inner.gave_up.fetch_add(1, Ordering::Relaxed);
                inner
                    .retries
                    .fetch_add(u64::from(attempts - 1), Ordering::Relaxed);
                complete();
                Err(e)
            }
            // The link went down while it was being sent (a read, or a
            // presence operation: not queued).
            Err(SubmitError::WentOffline { .. }) => match &manager {
                Some(m) if !ctx.req.op.is_write() => {
                    complete();
                    Err(self.offline_read(m, &ctx.req.op))
                }
                _ => {
                    complete();
                    Err(SubmitError::Offline)
                }
            },
            Err(e) => {
                complete();
                Err(e)
            }
        }
    }

    /// Puts a write in the outbox, keeping its sequence number outstanding;
    /// false if the link is up again and nothing was queued.
    ///
    /// A claim made while the link is down is speculative (DL-090): it
    /// carries the version of its item in the cache, 0 if the cache does not
    /// hold it, and is labelled as such in its `offline_queued` event.
    /// A claim that was already sent once is queued as it was sent
    /// (`speculative` false).
    fn queue_as(&self, m: &OfflineManager, ctx: &ReqCtx, speculative: bool) -> bool {
        let mut req = ctx.req.clone();
        let base = {
            let cache = lock(&m.cache);
            if let Some(item) = claim_of(&req.op)
                .map(|(item, _)| item)
                .filter(|_| speculative)
            {
                let seen = Version::from(cache.version_of(item.id()).unwrap_or(Seq(0)));
                set_seen(&mut req.op, seen);
            }
            cache.upto
        };
        m.enqueue(Queued::new(req, base, self.acks.clone()), ctx.op)
    }

    /// The local cache's answer to a read made while offline.
    fn offline_read(&self, m: &OfflineManager, op: &Op) -> SubmitError {
        let cached = match op {
            Op::Query(q) => lock(&m.cache).answer(q, m.zones(), now_ms()),
            _ => None,
        };
        let (name, hit) = (op_name(op), cached.is_some());
        m.log_event(EventKind::OfflineRead, |e| {
            e.field("op", name).field("cached", hit)
        });
        SubmitError::OfflineRead {
            cached: cached.map(Box::new),
        }
    }
}

impl Middleware {
    /// Sends a request and waits for its result, with retries. Stops with
    /// `WentOffline` as soon as the link goes down: nothing more is sent and
    /// later replies are not taken.
    async fn drive(
        &self,
        ctx: &ReqCtx,
        reg: &mut Registration,
        acks: &Mutex<AckTracker>,
    ) -> Result<Completed, SubmitError> {
        let inner = &*self.0;
        let mut link = self.offline_manager().map(|m| m.subscribe());
        let went_offline = |l: Option<&tokio::sync::watch::Receiver<Link>>| {
            l.is_some_and(|rx| *rx.borrow() == Link::Offline)
        };
        let pol = &inner.policy;
        let id = ctx.req.id;
        let mut rng = Rng::new(seed_from(&[
            u64::from(id.client.machine),
            u64::from(id.client.process),
            u64::from(id.client.user),
            u64::from(id.incarnation),
            id.seq,
        ]));
        let base = self.base_timeout();
        let mut last_error = None;

        for attempt in 0..=pol.max_retries {
            if went_offline(link.as_ref()) {
                return Err(SubmitError::WentOffline { req: id });
            }
            let frame = self.encode(&ctx.req, acks)?;
            inner.net.send_all(&frame);
            self.log_send(ctx, attempt);
            let attempt_start = Instant::now();
            let timeout = pol.attempt_timeout(base, attempt, &mut rng);
            let mut deadline = attempt_start + timeout;
            // Nodes that answered `Busy` to this attempt. One busy node takes
            // no part while the others still serve the request, so only when
            // every node is busy does the client resend early (DL-075).
            let mut busy_from: u8 = 0;
            loop {
                tokio::select! {
                    msg = reg.rx.recv() => {
                        let Some(reply) = msg else { break };
                        match reply.body {
                            ReplyBody::Ok(result) => {
                                let latency = ctx.started.elapsed();
                                let attempt_latency = attempt_start.elapsed();
                                if attempt == 0 {
                                    inner.window.record(attempt_latency.as_micros() as u64);
                                }
                                self.log_reply(ctx, attempt, Some(reply.from), "ok", latency, attempt_latency);
                                return Ok(Completed {
                                    req: id,
                                    from: reply.from,
                                    result,
                                    attempts: attempt + 1,
                                    latency,
                                });
                            }
                            ReplyBody::Busy => {
                                self.log_reply(ctx, attempt, Some(reply.from), "busy", ctx.started.elapsed(), attempt_start.elapsed());
                                busy_from |= 1 << (reply.from.0 & 7);
                                if busy_from.count_ones() as usize >= NodeId::ALL.len() {
                                    deadline = deadline.min(Instant::now() + pol.busy_delay(attempt, &mut rng));
                                }
                            }
                            ReplyBody::Error(e) => {
                                self.log_reply(ctx, attempt, Some(reply.from), "error", ctx.started.elapsed(), attempt_start.elapsed());
                                last_error = Some(e);
                                deadline = deadline.min(Instant::now() + pol.busy_delay(attempt, &mut rng));
                            }
                        }
                    }
                    () = time::sleep_until(deadline) => break,
                    () = link_down(&mut link) => {
                        return Err(SubmitError::WentOffline { req: id });
                    }
                }
            }
            if attempt < pol.max_retries {
                self.log_retry(ctx, attempt + 1, timeout);
            }
        }

        let latency = ctx.started.elapsed();
        self.log_reply(ctx, pol.max_retries, None, "gave_up", latency, latency);
        Err(SubmitError::GaveUp {
            req: id,
            attempts: pol.max_retries + 1,
            latency,
            last_error,
        })
    }

    fn encode(&self, req: &Request, acks: &Mutex<AckTracker>) -> Result<Arc<[u8]>, SubmitError> {
        let msg = ClientMsg::Req(ClientReq {
            version: PROTOCOL_VERSION,
            req: req.clone(),
            rtt_us: self.0.net.rtt_us(),
            acked_up_to: lock(acks).watermark(),
        });
        codec::encode_frame(self.0.net.format(), &msg)
            .map(Arc::from)
            .map_err(SubmitError::Encode)
    }

    /// The `lease_claim` event for a claim, renewal, release or resolution
    /// that was answered (DL-090); nothing for other operations.
    /// `version_changed` is known only for a speculative claim replayed on
    /// reconnection.
    fn log_claim(
        &self,
        req: &Request,
        done: &Completed,
        phase: &str,
        version_changed: Option<bool>,
    ) {
        let item = match &req.op {
            Op::ClaimResource { .. } | Op::ClaimTask { .. } => claim_of(&req.op).map(|(i, _)| i),
            Op::RenewLease { .. } | Op::ReleaseLease { .. } | Op::ResolveReconciling { .. } => None,
            _ => return,
        };
        let Some(log) = &self.0.log else { return };
        let speculative = claim_of(&req.op).is_some_and(|(_, seen)| seen.is_some());
        let (outcome, lease) = match &done.result {
            OpResult::Claimed(l) => ("claimed", Some(l)),
            OpResult::Reconciling(l) => ("reconciling", Some(l)),
            OpResult::Refused(_) => ("refused", None),
            OpResult::Released(_) => ("released", None),
            _ => ("accepted", None),
        };
        let item = item.or(lease.map(|l| l.item));
        let mut ev = log
            .event(EventKind::LeaseClaim)
            .req(&req.id)
            .field("op", op_name(&req.op))
            .field("outcome", outcome)
            .field("speculative", speculative)
            .field("latency_us", done.latency.as_micros() as u64)
            .field("phase", phase.to_owned());
        if let Some(item) = item {
            ev = ev.field("item", item_name(item));
        }
        if let Some(l) = lease {
            ev = ev
                .field("lease", l.id.to_string())
                .field("expires_at_ms", l.expires_at_ms)
                .field("claimed_at_ms", l.claimed_at_ms);
            if let Some(o) = l.reconciling_with {
                ev = ev.field("other", o.to_string());
            }
        }
        if let (Op::ReleaseLease { lease }, OpResult::Released(to)) = (&req.op, &done.result) {
            ev = ev.field("lease", lease.to_string());
            if let Some(to) = to {
                ev = ev
                    .field("item", item_name(to.item))
                    .field("other", to.id.to_string());
            }
        }
        if let Some(c) = version_changed {
            ev = ev.field("version_changed", c);
        }
        if let OpResult::Refused(why) = &done.result {
            ev = ev.field("reason", why.clone());
        }
        log.emit(ev);
    }

    fn log_send(&self, ctx: &ReqCtx, attempt: u32) {
        if let Some(log) = &self.0.log {
            log.emit(
                log.event(EventKind::ClientSend)
                    .req(&ctx.req.id)
                    .field("attempt", attempt)
                    .field("op", ctx.op)
                    .field("phase", ctx.phase),
            );
        }
    }

    /// `latency_us` is measured from the first send of the request, so the
    /// reply that completes it carries the latency the user experienced;
    /// `attempt_latency_us` is from the latest send. Outcomes: `ok`, `busy`,
    /// `error`, and `gave_up` (no `from`).
    fn log_reply(
        &self,
        ctx: &ReqCtx,
        attempt: u32,
        from: Option<NodeId>,
        outcome: &str,
        latency: Duration,
        attempt_latency: Duration,
    ) {
        if let Some(log) = &self.0.log {
            let mut ev = log
                .event(EventKind::ClientReply)
                .req(&ctx.req.id)
                .field("attempt", attempt)
                .field("outcome", outcome)
                .field("latency_us", latency.as_micros() as u64)
                .field("attempt_latency_us", attempt_latency.as_micros() as u64)
                .field("op", ctx.op)
                .field("phase", ctx.phase);
            if let Some(n) = from {
                ev = ev.field("from", n.0);
            }
            log.emit(ev);
        }
    }

    fn log_retry(&self, ctx: &ReqCtx, attempt: u32, timeout: Duration) {
        if let Some(log) = &self.0.log {
            log.emit(
                log.event(EventKind::ClientRetry)
                    .req(&ctx.req.id)
                    .field("attempt", attempt)
                    .field("timeout_ms", timeout.as_millis() as u64)
                    .field("phase", ctx.phase),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_watermark_has_no_gaps() {
        let mut a = AckTracker::default();
        a.complete(2);
        a.complete(3);
        assert_eq!(a.watermark(), 0, "1 is still outstanding");
        a.complete(1);
        assert_eq!(a.watermark(), 3);
        a.complete(5);
        assert_eq!(a.watermark(), 3, "4 is missing");
        a.complete(4);
        assert_eq!(a.watermark(), 5);
        a.complete(2);
        assert_eq!(a.watermark(), 5);
    }

    #[test]
    fn timeouts_grow_and_stay_in_bounds() {
        let p = RetryPolicy::from_cfg(&ClientCfg::default());
        let mut rng = Rng::new(1);
        let base = Duration::from_millis(100);
        for attempt in 0..4 {
            let nominal = 100.0 * 2f64.powi(attempt as i32);
            for _ in 0..200 {
                let t = p.attempt_timeout(base, attempt, &mut rng).as_secs_f64() * 1000.0;
                assert!(
                    t >= nominal * 0.75 - 1e-6 && t <= nominal * 1.25 + 1e-6,
                    "{t}"
                );
            }
        }
        let huge = p.attempt_timeout(Duration::from_secs(20), 4, &mut rng);
        assert_eq!(huge, p.max_timeout);
    }

    #[test]
    fn adaptive_timeout_needs_enough_samples() {
        let w = LatencyWindow::new(200);
        for i in 0..1000u64 {
            w.record(1000 + i % 100);
        }
        let p99 = w.p99().expect("enough samples");
        assert!(p99 >= Duration::from_micros(1090) && p99 <= Duration::from_micros(1100));
        assert!(LatencyWindow::new(200).p99().is_none());
    }
}
