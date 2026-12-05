//! Offline operation of one client process (Phase 2, workstream E; design
//! log DL-087). Started by Sara (the outbox file, version vectors);
//! completed in integration (DL-087) after review.
//!
//! The process's link to the cloud is in one of three states:
//!
//! | Link | New writes | New reads | In flight |
//! |---|---|---|---|
//! | Online | sent | sent | as usual |
//! | Offline | queued in the outbox under their own `ReqId` | answered from the local cache if it can, else refused | not sent again; replies ignored; writes join the outbox |
//! | Reconnecting | queued behind the outbox, so order is kept | sent | as usual |
//!
//! Reconnecting ([`crate::Middleware::reconnect`]):
//! 1. catch up from the cache's position through `ChangesSince`, so the
//!    client sees what changed while it was away;
//! 2. a queued update whose target the cloud changed after the update was
//!    queued is a conflict (`concurrent_update`): the owner's change is
//!    still replayed, since the owner is authoritative for its resource
//!    (plan decision 9), and the conflict is logged;
//! 3. replay the outbox in order, each request under its original `ReqId`.
//!    The cloud's request table returns the stored result for one it had
//!    already committed (invariant I1), so replay is idempotent. A replay
//!    the cloud refuses (the resource expired meanwhile, say) is a
//!    `refused_on_replay` conflict. An entry whose TTL ran out before it
//!    could be replayed is obsolete and dropped;
//! 4. go online once the outbox is empty (under its lock, so no new write
//!    overtakes an older one), then catch up again to include the replayed
//!    writes (`Middleware::reconnect`).
//!
//! The request's sequence number stays outstanding while it is queued, so
//! `ackedUpTo` waits for it and the nodes keep its request-table row until
//! the replay is answered (DL-048); it completes when the replay does, or
//! when the entry is dropped as obsolete.
//!
//! The local cache holds the incidents, resources and assignments of the
//! process's zones as the cloud last committed them, each with the log
//! position of its last write. The cloud's log position is the authority
//! for committed state (plan decision 10). Version vectors
//! ([`VersionVector`]) are for copies that peers change while offline,
//! which arrive with the peer layer (workstream B).

use crate::eventlog::EventLog;
use crate::middleware::AckTracker;
use proto::event::{Event, EventKind};
use proto::{
    Assignment, Changes, ClaimItem, Incident, IncidentId, IncidentStatus, Lease, LeaseId, Op,
    OpResult, Query, Request, ResourceId, ResourceOffer, Seq, ZoneId,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::sync::watch;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// ------------------------------------------------------------ version vectors

/// Per-origin change counters for copies changed while disconnected (plan
/// decision 10). Written by Sara; used by the peer layer once it exists.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct VersionVector(pub BTreeMap<String, u64>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Causality {
    Before,
    After,
    Equal,
    Concurrent,
}

impl VersionVector {
    pub fn increment(&mut self, origin: impl Into<String>) {
        let e = self.0.entry(origin.into()).or_default();
        *e = e.saturating_add(1);
    }

    pub fn compare(&self, other: &Self) -> Causality {
        let keys: BTreeSet<_> = self.0.keys().chain(other.0.keys()).collect();
        let mut less = false;
        let mut greater = false;
        for key in keys {
            let a = self.0.get(key).copied().unwrap_or(0);
            let b = other.0.get(key).copied().unwrap_or(0);
            less |= a < b;
            greater |= a > b;
        }
        match (less, greater) {
            (true, true) => Causality::Concurrent,
            (true, false) => Causality::Before,
            (false, true) => Causality::After,
            (false, false) => Causality::Equal,
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (origin, count) in &other.0 {
            let current = self.0.entry(origin.clone()).or_default();
            *current = (*current).max(*count);
        }
    }
}

// ------------------------------------------------------------------ the link

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Online,
    Offline,
    Reconnecting,
}

impl Link {
    fn from_u8(v: u8) -> Link {
        match v {
            1 => Link::Offline,
            2 => Link::Reconnecting,
            _ => Link::Online,
        }
    }
}

// ------------------------------------------------------------------ the outbox

/// One write made while the link was down, waiting for replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Queued {
    /// The original request, `ReqId` included: replayed unchanged.
    pub req: Request,
    /// The cache's log position when it was queued: a change to its target
    /// committed after this is concurrent with it.
    pub base: Seq,
    /// The item the write changes, if it already exists (an update).
    pub target: Option<ResourceId>,
    /// When the write stops mattering (the report's TTL, the offer's
    /// lease); dropped as obsolete if not replayed by then.
    pub expires_at_ms: Option<u64>,
    pub queued_at_ms: u64,
    /// The user's acknowledgment tracker, to complete the sequence number
    /// when the replay is answered or the entry dropped. Not written to the
    /// outbox file.
    #[serde(skip)]
    pub(crate) acks: Option<Arc<Mutex<AckTracker>>>,
}

impl Queued {
    pub(crate) fn new(req: Request, base: Seq, acks: Arc<Mutex<AckTracker>>) -> Queued {
        let (target, expires_at_ms) = match &req.op {
            Op::ReportIncident { ttl_ms, .. } => {
                (None, Some(req.sent_at_ms.saturating_add(*ttl_ms)))
            }
            Op::OfferResource { lease_ms, .. } => {
                (None, Some(req.sent_at_ms.saturating_add(*lease_ms)))
            }
            Op::UpdateResource { resource, .. } => (Some(*resource), None),
            _ => (None, None),
        };
        Queued {
            req,
            base,
            target,
            expires_at_ms,
            queued_at_ms: crate::middleware::now_ms(),
            acks: Some(acks),
        }
    }

    /// Marks the request finished for `ackedUpTo`.
    pub(crate) fn complete(&self) {
        if let Some(acks) = &self.acks {
            lock(acks).complete(self.req.id.seq);
        }
    }
}

// ------------------------------------------------------------------ the cache

/// The cloud's committed state for this process's zones, as last fetched.
#[derive(Debug, Clone, Default)]
pub struct Cache {
    /// Every change in the zones up to this log position has been applied.
    pub upto: Seq,
    pub incidents: BTreeMap<IncidentId, (Incident, Seq)>,
    pub resources: BTreeMap<ResourceId, (ResourceOffer, Seq)>,
    pub assignments: BTreeMap<(IncidentId, ResourceId), (Assignment, Seq)>,
    /// Leases on the zones' items (DL-090). The catch-up lists a lease as
    /// last written, not when it was released or resolved away, so a copy
    /// here may outlive its lease until its expiry: best effort.
    pub leases: BTreeMap<LeaseId, (Lease, Seq)>,
}

impl Cache {
    /// `l` as of `now`: out of `Reconciling` unless its pair is still live
    /// here, as the cloud answers (`incident::claims::as_of`).
    fn lease_as_of(&self, l: &Lease, now: u64) -> Lease {
        let mut l = l.clone();
        let paired = l
            .reconciling_with
            .and_then(|o| self.leases.get(&o))
            .is_some_and(|(o, _)| o.expires_at_ms > now && o.reconciling_with == Some(l.id));
        if !paired {
            l.reconciling_with = None;
        }
        l
    }

    /// The live leases on `item` in the cache, as of `now`.
    pub fn claims(&self, item: ClaimItem, now: u64) -> Vec<Lease> {
        self.leases
            .values()
            .filter(|(l, _)| l.item == item && l.expires_at_ms > now)
            .map(|(l, _)| self.lease_as_of(l, now))
            .collect()
    }

    /// Applies one catch-up answer. Returns the number of items it carried.
    pub fn apply(&mut self, c: &Changes) -> usize {
        for (i, at) in &c.incidents {
            self.incidents.insert(i.id, (i.clone(), *at));
        }
        for (r, at) in &c.resources {
            self.resources.insert(r.id, (r.clone(), *at));
        }
        for (a, at) in &c.assignments {
            self.assignments
                .insert((a.incident, a.resource), (a.clone(), *at));
        }
        for (l, at) in &c.leases {
            self.leases.insert(l.id, (l.clone(), *at));
        }
        self.upto = self.upto.max(c.upto);
        c.incidents.len() + c.resources.len() + c.assignments.len() + c.leases.len()
    }

    /// The log position of the last write to a cached resource or incident:
    /// its version (`Version::from`).
    pub fn version_of(&self, id: ResourceId) -> Option<Seq> {
        self.resources
            .get(&id)
            .map(|(_, v)| *v)
            .or_else(|| self.incidents.get(&id).map(|(_, v)| *v))
    }

    /// Answers a read from the cache, as of `now`, if the cache can: an item
    /// it holds, or a zone it follows. `None` if it cannot (an unknown item
    /// may simply not be cached).
    pub fn answer(&self, q: &Query, zones: &BTreeSet<ZoneId>, now: u64) -> Option<OpResult> {
        let live = |i: &Incident| i.reported_at_ms.saturating_add(i.ttl_ms) > now;
        match q {
            Query::Incident(id) => self.incidents.get(id).map(|(i, _)| {
                let mut i = i.clone();
                if !live(&i) && i.status != IncidentStatus::Resolved {
                    i.status = IncidentStatus::Expired;
                }
                OpResult::Incident(Some(i))
            }),
            Query::IncidentsInZone(z) if zones.contains(z) => Some(OpResult::Incidents(
                self.incidents
                    .values()
                    .filter(|(i, _)| i.zone == *z && live(i))
                    .map(|(i, _)| i.clone())
                    .collect(),
            )),
            Query::Resource(id) => self.resources.get(id).map(|(r, _)| {
                // Holds that expired since are free again, as the cloud
                // answers (`incident::planner::release_expired`).
                let mut r = r.clone();
                let freed: u32 = r
                    .holds
                    .iter()
                    .filter(|h| h.expires_at_ms <= now)
                    .map(|h| h.units)
                    .sum();
                r.holds.retain(|h| h.expires_at_ms > now);
                r.available = r.available.saturating_add(freed);
                OpResult::Resource(Some(r))
            }),
            Query::Lease(id) => self.leases.get(id).map(|(l, _)| {
                OpResult::Lease((l.expires_at_ms > now).then(|| self.lease_as_of(l, now)))
            }),
            // Only for an item the cache holds: an unknown one may simply
            // not be cached, and "no claims" would be a guess.
            Query::Claims(item)
                if self.resources.contains_key(&item.id())
                    || self.incidents.contains_key(&item.id()) =>
            {
                Some(OpResult::Leases(self.claims(*item, now)))
            }
            _ => None,
        }
    }

    /// Forgets what expired more than a minute before `now`, as the cloud
    /// prunes it, so the cache does not grow for the whole run.
    pub fn prune(&mut self, now: u64) {
        let cut = now.saturating_sub(60_000);
        self.incidents
            .retain(|_, (i, _)| i.reported_at_ms.saturating_add(i.ttl_ms) > cut);
        self.resources.retain(|_, (r, _)| r.expires_at_ms > cut);
        self.assignments.retain(|_, (a, _)| a.expires_at_ms > cut);
        self.leases.retain(|_, (l, _)| l.expires_at_ms > cut);
    }

    pub fn len(&self) -> usize {
        self.incidents.len() + self.resources.len() + self.assignments.len() + self.leases.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// ------------------------------------------------------------------ manager

/// What one reconnection did, also logged as a `reconciled` event.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    /// How long the link was down, ms.
    pub offline_ms: u64,
    /// From the start of reconnecting until the final catch-up is done,
    /// ms: the reconciliation delay. Covers every attempt of the episode.
    pub delay_ms: u64,
    pub replayed: usize,
    pub obsolete_dropped: usize,
    /// Entries that could not be encoded (too large for a frame): dropped,
    /// so one bad entry cannot keep the process offline.
    pub unsendable: usize,
    /// Committed items fetched by the catch-up reads.
    pub fetched: usize,
    pub pages: usize,
    pub concurrent_updates: usize,
    pub refused_on_replay: usize,
    /// Speculative claims (DL-090) whose replay moved their item into
    /// `Reconciling`, and those refused (also in `refused_on_replay`).
    pub claims_reconciling: usize,
    pub claims_refused: usize,
    pub upto: Seq,
}

/// The offline state of one client process: the link, the outbox, the
/// cache. Shared by every simulated user of the process (decision 11:
/// the switch is per process).
pub struct OfflineManager {
    link: AtomicU8,
    tx: watch::Sender<Link>,
    pub(crate) outbox: Mutex<VecDeque<Queued>>,
    pub(crate) cache: Mutex<Cache>,
    zones: BTreeSet<ZoneId>,
    /// Appended to on every queued write (one JSON line each), so the
    /// outbox is logged locally (spec p. 3); rewritten empty once drained.
    path: Option<PathBuf>,
    origin: String,
    log: Option<Arc<EventLog>>,
    went_offline: Mutex<Option<Instant>>,
    /// The episode's totals so far, across reconnect attempts that failed,
    /// and when the first attempt began.
    pub(crate) episode: Mutex<(ReconcileStats, Option<Instant>)>,
    /// Requests already reported as conflicts this episode, so a retried
    /// reconnect does not report them twice.
    pub(crate) reported: Mutex<BTreeSet<proto::ReqId>>,
}

impl OfflineManager {
    /// `origin` names the process in events (`client<m>.<p>`); `zones` are
    /// the zones its cache follows (at most 64, `ChangesSince`'s limit).
    pub fn new(
        origin: impl Into<String>,
        zones: impl IntoIterator<Item = ZoneId>,
        path: Option<PathBuf>,
        log: Option<Arc<EventLog>>,
    ) -> OfflineManager {
        let (tx, _) = watch::channel(Link::Online);
        OfflineManager {
            link: AtomicU8::new(0),
            tx,
            outbox: Mutex::new(VecDeque::new()),
            cache: Mutex::new(Cache::default()),
            zones: zones.into_iter().collect(),
            path,
            origin: origin.into(),
            log,
            went_offline: Mutex::new(None),
            episode: Mutex::new((ReconcileStats::default(), None)),
            reported: Mutex::new(BTreeSet::new()),
        }
    }

    pub fn link(&self) -> Link {
        Link::from_u8(self.link.load(Ordering::Acquire))
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Link> {
        self.tx.subscribe()
    }

    /// Moves the link to `to` if it is in one of `from`; false otherwise.
    /// Every transition goes through here, so two callers cannot both
    /// believe they made the same move (an operator's `go_offline` landing
    /// during a reconnect, or two reconnects at once).
    pub(crate) fn transition(&self, from: &[Link], to: Link) -> bool {
        let mut cur = self.link.load(Ordering::Acquire);
        loop {
            if !from.contains(&Link::from_u8(cur)) {
                return false;
            }
            match self
                .link
                .compare_exchange(cur, to as u8, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.tx.send_replace(to);
                    return true;
                }
                Err(now) => cur = now,
            }
        }
    }

    /// Reads the local cache.
    pub fn with_cache<R>(&self, f: impl FnOnce(&Cache) -> R) -> R {
        f(&lock(&self.cache))
    }

    pub fn zones(&self) -> &BTreeSet<ZoneId> {
        &self.zones
    }

    pub fn queued(&self) -> usize {
        lock(&self.outbox).len()
    }

    pub fn cache_len(&self) -> usize {
        lock(&self.cache).len()
    }

    pub fn cache_upto(&self) -> Seq {
        lock(&self.cache).upto
    }

    /// The link goes down: from now on nothing reaches the cloud. During a
    /// reconnect, the episode simply continues (no new `offline_start`).
    pub fn go_offline(&self) {
        if self.transition(&[Link::Online], Link::Offline) {
            *lock(&self.went_offline) = Some(Instant::now());
            let queued = self.queued() as u64;
            self.log_event(EventKind::OfflineStart, |e| e.field("queued", queued));
        } else {
            self.transition(&[Link::Reconnecting], Link::Offline);
        }
    }

    /// How long the link has been down, ms (0 if it is up).
    pub(crate) fn offline_for_ms(&self) -> u64 {
        lock(&self.went_offline).map_or(0, |t| t.elapsed().as_millis() as u64)
    }

    pub(crate) fn back(&self) {
        *lock(&self.went_offline) = None;
    }

    /// Adds a write to the outbox and to the outbox file, if the link is
    /// still down; returns false, queuing nothing, if it is up again. The
    /// check is made under the outbox lock, the lock under which reconnect
    /// puts the link up, so a write is never left in the outbox of an
    /// online process.
    pub(crate) fn enqueue(&self, q: Queued, op_name: &str) -> bool {
        let req = q.req.id;
        let mut outbox = lock(&self.outbox);
        if self.link() == Link::Online {
            return false;
        }
        if !outbox.iter().any(|x| x.req.id == req) {
            if let Some(path) = &self.path {
                let line = serde_json::to_string(&q).unwrap_or_default();
                let wrote = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .and_then(|mut f| writeln!(f, "{line}"));
                if let Err(e) = wrote {
                    self.io_error(&e);
                }
            }
            outbox.push_back(q);
        }
        let n = outbox.len() as u64;
        drop(outbox);
        self.log_event(EventKind::OfflineQueued, |e| {
            e.req(&req).field("op", op_name).field("queued", n)
        });
        true
    }

    /// The outbox is drained: empty its file too. Called under the outbox
    /// lock.
    pub(crate) fn truncate_file(&self) {
        if let Some(path) = &self.path
            && let Err(e) = std::fs::write(path, b"")
        {
            self.io_error(&e);
        }
    }

    fn io_error(&self, e: &io::Error) {
        let msg = e.to_string();
        self.log_event(EventKind::OfflineQueued, |ev| ev.field("error", msg));
    }

    /// Logs an event of this process, if it has an event log.
    pub(crate) fn log_event(&self, kind: EventKind, f: impl FnOnce(Event) -> Event) {
        if let Some(log) = &self.log {
            log.emit(f(log.event(kind).field("process", self.origin.clone())));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{Category, ClientId, ReqId, ResourceKind, Severity};

    fn req(seq: u64, op: Op) -> Request {
        Request {
            id: ReqId {
                client: ClientId {
                    machine: 1,
                    process: 0,
                    user: 3,
                },
                incarnation: 7,
                seq,
            },
            sent_at_ms: 1_000,
            op,
        }
    }

    #[test]
    fn version_vectors_detect_concurrency_and_merge() {
        let mut a = VersionVector::default();
        a.increment("a");
        a.increment("a");
        let mut b = VersionVector::default();
        b.increment("b");
        assert_eq!(a.compare(&b), Causality::Concurrent);
        let mut m = a.clone();
        m.merge(&b);
        assert_eq!(m.compare(&a), Causality::After);
        assert_eq!(a.compare(&m), Causality::Before);
        assert_eq!(m.0["b"], 1);
    }

    #[test]
    fn a_queued_write_knows_its_target_and_when_it_stops_mattering() {
        let acks = Arc::new(Mutex::new(AckTracker::default()));
        let report = Queued::new(
            req(
                1,
                Op::ReportIncident {
                    category: Category::Flooding,
                    zone: ZoneId(2),
                    severity: Severity(3),
                    ttl_ms: 60_000,
                    attachment: None,
                },
            ),
            Seq(5),
            acks.clone(),
        );
        assert_eq!((report.target, report.expires_at_ms), (None, Some(61_000)));
        let rid = report.req.id;
        let update = Queued::new(
            req(
                2,
                Op::UpdateResource {
                    resource: rid,
                    available: 1,
                    extend_lease_ms: None,
                },
            ),
            Seq(5),
            acks.clone(),
        );
        assert_eq!(update.target, Some(rid));
        // Completing a queued request moves the watermark only when every
        // earlier one is done.
        update.complete();
        assert_eq!(lock(&acks).watermark(), 0);
        report.complete();
        assert_eq!(lock(&acks).watermark(), 2);
        let _ = ResourceKind::Medic;
    }

    #[test]
    fn the_outbox_is_logged_to_a_file_and_emptied_once_drained() {
        let dir = std::env::temp_dir().join(format!("rm-outbox-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("client1.0.outbox.jsonl");
        let _ = std::fs::remove_file(&path);
        let m = OfflineManager::new("client1.0", [ZoneId(1)], Some(path.clone()), None);
        m.go_offline();
        let acks = Arc::new(Mutex::new(AckTracker::default()));
        let op = Op::UpdateResource {
            resource: req(
                9,
                Op::Query(Query::Resource(
                    req(1, Op::Query(Query::IncidentsInZone(ZoneId(0)))).id,
                )),
            )
            .id,
            available: 1,
            extend_lease_ms: None,
        };
        m.enqueue(
            Queued::new(req(1, op.clone()), Seq(0), acks.clone()),
            "update_resource",
        );
        // The same request twice (a retry moved to the outbox) is kept once.
        m.enqueue(Queued::new(req(1, op), Seq(0), acks), "update_resource");
        assert_eq!(m.queued(), 1);
        let text = std::fs::read_to_string(&path).unwrap();
        let back: Queued = serde_json::from_str(text.lines().next().unwrap()).unwrap();
        assert_eq!(back.req.id.seq, 1, "the original request id is kept");
        m.truncate_file();
        assert!(std::fs::read_to_string(&path).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nothing_is_queued_once_the_link_is_up_again() {
        // Review (DL-087): the check is made under the outbox lock, the lock
        // under which reconnect puts the link up.
        let m = OfflineManager::new("client1.0", [], None, None);
        let acks = Arc::new(Mutex::new(AckTracker::default()));
        let op = Op::Query(Query::IncidentsInZone(ZoneId(0)));
        assert!(!m.enqueue(Queued::new(req(1, op.clone()), Seq(0), acks.clone()), "x"));
        m.go_offline();
        assert!(m.enqueue(Queued::new(req(2, op), Seq(0), acks), "x"));
        assert_eq!(m.queued(), 1);
        // Transitions are compare-and-swap: one reconnect wins.
        assert!(m.transition(&[Link::Offline], Link::Reconnecting));
        assert!(!m.transition(&[Link::Offline], Link::Reconnecting));
        // Going offline during a reconnect continues the same episode.
        m.go_offline();
        assert_eq!(m.link(), Link::Offline);
    }

    #[test]
    fn the_cache_answers_what_it_holds_and_only_for_its_zones() {
        let mut c = Cache::default();
        let id = req(1, Op::Query(Query::IncidentsInZone(ZoneId(0)))).id;
        let inc = Incident {
            id,
            owner: id.client,
            category: Category::Flooding,
            zone: ZoneId(2),
            severity: Severity(3),
            reported_at_ms: 1_000,
            status: IncidentStatus::Open,
            ttl_ms: 10_000,
            attachment: None,
        };
        let n = c.apply(&Changes {
            incidents: vec![(inc.clone(), Seq(7))],
            resources: vec![],
            assignments: vec![],
            leases: vec![],
            upto: Seq(9),
            complete: true,
        });
        assert_eq!((n, c.upto, c.version_of(id)), (1, Seq(9), Some(Seq(7))));
        let zones: BTreeSet<ZoneId> = [ZoneId(2)].into();
        assert_eq!(
            c.answer(&Query::IncidentsInZone(ZoneId(2)), &zones, 5_000),
            Some(OpResult::Incidents(vec![inc.clone()]))
        );
        // Claims on an item the cache does not hold: a miss, not "none".
        let unknown = proto::ClaimItem::Task(IncidentId {
            client: id.client,
            incarnation: id.incarnation,
            seq: id.seq + 1,
        });
        assert_eq!(c.answer(&Query::Claims(unknown), &zones, 5_000), None);
        assert_eq!(
            c.answer(&Query::Claims(proto::ClaimItem::Task(id)), &zones, 5_000),
            Some(OpResult::Leases(vec![]))
        );
        assert_eq!(
            c.answer(&Query::IncidentsInZone(ZoneId(3)), &zones, 5_000),
            None
        );
        // Past its TTL the cached copy reads as expired, as the cloud would.
        let Some(OpResult::Incident(Some(late))) = c.answer(&Query::Incident(id), &zones, 20_000)
        else {
            panic!()
        };
        assert_eq!(late.status, IncidentStatus::Expired);
    }
}
