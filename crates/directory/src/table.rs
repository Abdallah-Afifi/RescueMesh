//! The directory: who is online, applied from committed presence writes.
//!
//! Every node applies the same writes in log order with the rules below, so
//! every node holds the same directory after the same entries (design log
//! DL-078). Nothing here reads a local clock. Time comes from the requests
//! themselves (DL-079). A write is applied at its client timestamp, capped
//! at [`CLOCK_SLACK_MS`] past whichever is later: the user's own current
//! expiry, or the newest time any other recent writer was applied at. A
//! client whose clock runs ahead therefore cannot register itself far into
//! the future, and since writes are recorded at the capped time, it cannot
//! move anyone else's cap either. A client whose clock runs behind only
//! shortens its own lease. Pruning uses a committed clock that one fast
//! clock cannot move: the second-highest applied time of the last
//! [`CLOCK_WINDOW`] distinct writers.
//!
//! Queries are answered at the query's own timestamp, like incident queries:
//! the same query gives the same answer on every node that applied the same
//! entries, and a wrong clock only misleads the client that has it.
//!
//! # The six cases of spec p. 4
//!
//! | Case | Rule | Where |
//! |---|---|---|
//! | Delayed heartbeat | A refresh is applied at the time it was sent. If the record had already expired by then, the refresh registers the user again ([`Outcome::Reregistered`]). | [`Directory::apply`] |
//! | Expired registration | A record is offline from `expires_at_ms` on: no query returns it, judged at the query's time. It is removed at the next prune. | [`Directory::find`], [`Directory::on_entry`] |
//! | Duplicate registration | One record per [`ClientId`]. Within one run of the client, a request older than the last applied one is ignored. A registration from another run replaces the record only if it is newer. A repeated `reqID` never reaches the directory twice (invariant I1). | [`Directory::apply`] |
//! | Server failure | The directory is part of the replicated log, so the other nodes have it. | replication |
//! | State reconstruction | A node that rejoins applies the same entries and ends with the same directory, checked by [`Directory::digest`]. | replication |
//! | Moving between zones | A move updates the zone index in the same step as the record. | [`Directory::apply`] |

use proto::{
    ClientId, PresenceFilter, PresenceInfo, PresenceOp, PresenceRecord, PresenceWrite,
    ResourceKind, Seq, Version, ZoneId,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// How far a write's or a query's client timestamp may stray from the
/// committed clock. The same value the planner uses (`CLOCK_SLACK_MS`).
pub const CLOCK_SLACK_MS: u64 = 5_000;
/// Distinct recent writers whose latest timestamps give the committed clock.
pub const CLOCK_WINDOW: usize = 31;
/// Pruning runs at every entry whose `seq` is a multiple of this, so every
/// node prunes at the same log positions (as the incident state does).
pub const PRUNE_EVERY: u64 = 1_024;
/// Records are removed this long after they expire, and a user's ordering
/// mark this long after its last write once it has no record.
pub const PRUNE_SLACK_MS: u64 = 60_000;

/// What applying one presence write did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Outcome {
    /// A new record: first registration, or the old record was gone.
    Registered,
    /// A registration from a newer run of the client replaced its record.
    Replaced,
    /// The lease was extended (a refresh, or a repeated registration).
    Refreshed,
    /// A refresh or move arrived after the record expired, and registered
    /// the user again (the delayed-heartbeat case).
    Reregistered,
    /// The user's zone changed; the lease was extended too.
    Moved,
    Deregistered,
    /// Older than a request of the same run already applied: dropped, so a
    /// late retry cannot undo a newer move or a deregistration.
    IgnoredStale,
    /// From another run of the client while the record is live, and not a
    /// newer registration: dropped.
    IgnoredOtherRun,
    /// Sent before the last prune's cut: dropped, so it cannot bring back a
    /// user whose record and history were already pruned.
    IgnoredPruned,
    /// A deregistration for a user with no record.
    IgnoredUnknown,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Registered => "registered",
            Outcome::Replaced => "replaced",
            Outcome::Refreshed => "refreshed",
            Outcome::Reregistered => "reregistered",
            Outcome::Moved => "moved",
            Outcome::Deregistered => "deregistered",
            Outcome::IgnoredStale => "ignored_stale",
            Outcome::IgnoredOtherRun => "ignored_other_run",
            Outcome::IgnoredPruned => "ignored_pruned",
            Outcome::IgnoredUnknown => "ignored_unknown",
        }
    }

    /// Whether the directory changed.
    pub fn changed(self) -> bool {
        !matches!(
            self,
            Outcome::IgnoredStale
                | Outcome::IgnoredOtherRun
                | Outcome::IgnoredPruned
                | Outcome::IgnoredUnknown
        )
    }
}

/// The result of [`Directory::apply`], for the event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    pub user: ClientId,
    pub outcome: Outcome,
    /// The user's zone after the write, if it has a record.
    pub zone: Option<ZoneId>,
    /// `Some((from, to))` when the write changed the user's zone.
    pub moved: Option<(ZoneId, ZoneId)>,
    pub expires_at_ms: Option<u64>,
}

/// A record removed by a prune.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pruned {
    pub user: ClientId,
    pub expires_at_ms: u64,
}

/// The last write applied for a user, kept after a deregistration so that
/// an older request of the same run cannot bring the user back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mark {
    incarnation: u32,
    req_seq: u64,
    sent_at_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct Directory {
    records: BTreeMap<ClientId, PresenceRecord>,
    marks: BTreeMap<ClientId, Mark>,
    by_zone: BTreeMap<ZoneId, BTreeSet<ClientId>>,
    by_capability: BTreeMap<ResourceKind, BTreeSet<ClientId>>,
    /// Every record by expiry, to count who is online without a scan.
    by_expiry: BTreeSet<(u64, ClientId)>,
    /// The users that wrote most recently, oldest first, at most
    /// [`CLOCK_WINDOW`], and the latest timestamp of each.
    clock_users: VecDeque<ClientId>,
    clock_ms: BTreeMap<ClientId, u64>,
    pruned_cut: u64,
    applied: Seq,
}

/// The lowest and highest [`ClientId`], for ranges over the expiry index.
const FIRST: ClientId = ClientId {
    machine: 0,
    process: 0,
    user: 0,
};
const LAST: ClientId = ClientId {
    machine: u16::MAX,
    process: u16::MAX,
    user: u32::MAX,
};

/// The second-highest value of `v`, the only one if there is one, 0 if none.
fn second_highest(v: impl Iterator<Item = u64>) -> u64 {
    let (mut first, mut second) = (None, None);
    for x in v {
        if first.is_none_or(|f| x > f) {
            second = first;
            first = Some(x);
        } else if second.is_none_or(|s| x > s) {
            second = Some(x);
        }
    }
    second.or(first).unwrap_or(0)
}

fn remove_from<K: Ord>(index: &mut BTreeMap<K, BTreeSet<ClientId>>, key: K, user: ClientId) {
    if let Some(set) = index.get_mut(&key) {
        set.remove(&user);
        if set.is_empty() {
            index.remove(&key);
        }
    }
}

impl Directory {
    pub fn new() -> Directory {
        Directory::default()
    }

    /// The committed clock used for pruning: the second-highest applied time
    /// of the recent distinct writers, 0 before any write.
    pub fn clock_ms(&self) -> u64 {
        second_highest(self.clock_ms.values().copied())
    }

    /// Records `user`'s timestamp in the committed clock.
    fn observe(&mut self, user: ClientId, sent_at_ms: u64) {
        let latest = self.clock_ms.entry(user).or_insert(0);
        *latest = (*latest).max(sent_at_ms);
        if let Some(pos) = self.clock_users.iter().position(|&u| u == user) {
            self.clock_users.remove(pos);
        }
        self.clock_users.push_back(user);
        if self.clock_users.len() > CLOCK_WINDOW
            && let Some(old) = self.clock_users.pop_front()
        {
            self.clock_ms.remove(&old);
        }
    }

    /// The time `user`'s write sent at `sent_at_ms` is applied at: its own
    /// timestamp, capped at [`CLOCK_SLACK_MS`] past the later of the user's
    /// current expiry and the newest applied time of any other recent writer.
    /// Uncapped only for the very first writer.
    pub fn time_of(&self, user: ClientId, sent_at_ms: u64) -> u64 {
        let others = self
            .clock_ms
            .iter()
            .filter(|(u, _)| **u != user)
            .map(|(_, t)| *t)
            .max();
        let own = self.records.get(&user).map(|r| r.expires_at_ms);
        match others.max(own) {
            Some(base) => sent_at_ms.min(base.saturating_add(CLOCK_SLACK_MS)),
            None => sent_at_ms,
        }
    }

    /// The last entry seen (presence or not).
    pub fn applied(&self) -> Seq {
        self.applied
    }

    /// Every stored record, including expired ones not yet pruned.
    pub fn records(&self) -> &BTreeMap<ClientId, PresenceRecord> {
        &self.records
    }

    /// Users online at `now`.
    pub fn online(&self, now: u64) -> usize {
        self.by_expiry
            .range((now.saturating_add(1), FIRST)..)
            .count()
    }

    fn index(&mut self, r: &PresenceRecord) {
        self.by_zone.entry(r.zone).or_default().insert(r.user);
        for &c in &r.capabilities {
            self.by_capability.entry(c).or_default().insert(r.user);
        }
        self.by_expiry.insert((r.expires_at_ms, r.user));
    }

    fn unindex(&mut self, r: &PresenceRecord) {
        remove_from(&mut self.by_zone, r.zone, r.user);
        for &c in &r.capabilities {
            remove_from(&mut self.by_capability, c, r.user);
        }
        self.by_expiry.remove(&(r.expires_at_ms, r.user));
    }

    /// Stores `r`, keeping every index in step with it.
    fn put(&mut self, r: PresenceRecord) {
        if let Some(old) = self.records.remove(&r.user) {
            self.unindex(&old);
        }
        self.index(&r);
        self.records.insert(r.user, r);
    }

    fn drop_record(&mut self, user: ClientId) -> Option<PresenceRecord> {
        let r = self.records.remove(&user)?;
        self.unindex(&r);
        Some(r)
    }

    /// Called for every committed entry, in `seq` order, whether or not it
    /// carries presence writes. Prunes at fixed log positions.
    pub fn on_entry(&mut self, seq: Seq) -> Vec<Pruned> {
        self.applied = seq;
        if seq.0 != 0 && seq.0.is_multiple_of(PRUNE_EVERY) {
            self.prune()
        } else {
            Vec::new()
        }
    }

    /// Removes records that expired more than [`PRUNE_SLACK_MS`] before the
    /// committed clock, and the marks of users with no record and no write
    /// since then.
    fn prune(&mut self) -> Vec<Pruned> {
        let clock = self.clock_ms();
        if clock == 0 {
            return Vec::new();
        }
        let cut = clock.saturating_sub(PRUNE_SLACK_MS);
        self.pruned_cut = self.pruned_cut.max(cut);
        let gone: Vec<(u64, ClientId)> = self.by_expiry.range(..=(cut, LAST)).copied().collect();
        let mut out = Vec::with_capacity(gone.len());
        for (expires_at_ms, user) in gone {
            self.drop_record(user);
            out.push(Pruned {
                user,
                expires_at_ms,
            });
        }
        let records = &self.records;
        self.marks
            .retain(|u, m| records.contains_key(u) || m.sent_at_ms > cut);
        out
    }

    /// Applies one committed presence write from entry `seq`. Deterministic:
    /// depends only on the directory and the write.
    pub fn apply(&mut self, seq: Seq, w: &PresenceWrite) -> Applied {
        let user = w.user;
        let t = self.time_of(user, w.sent_at_ms);
        // Every write moves the clock, ignored ones included, at its capped
        // time, so an inflated timestamp never raises anyone else's cap.
        self.observe(user, t);

        let ignored = |outcome| Applied {
            user,
            outcome,
            zone: None,
            moved: None,
            expires_at_ms: None,
        };
        if t <= self.pruned_cut {
            return ignored(Outcome::IgnoredPruned);
        }
        let mark = self.marks.get(&user).copied();
        let same_run = mark.is_some_and(|m| m.incarnation == w.incarnation);
        if same_run && mark.is_some_and(|m| w.req_seq <= m.req_seq) {
            return ignored(Outcome::IgnoredStale);
        }
        let live = self
            .records
            .get(&user)
            .filter(|r| r.expires_at_ms > t)
            .cloned();
        if !same_run && live.is_some() {
            // Another run of this client while its record is live: only a
            // registration sent after the record's last update replaces it.
            // Incarnations are random (ids.rs), so "newer" is judged by the
            // client's own clock, which both runs share (DL-080).
            let newer = mark.is_none_or(|m| w.sent_at_ms >= m.sent_at_ms);
            if !(matches!(w.op, PresenceOp::Register { .. }) && newer) {
                return ignored(Outcome::IgnoredOtherRun);
            }
        }
        // From here on the write is applied, so it becomes the user's mark.
        self.marks.insert(
            user,
            Mark {
                incarnation: w.incarnation,
                req_seq: w.req_seq,
                sent_at_ms: w.sent_at_ms,
            },
        );

        let (info, lease_ms) = match &w.op {
            PresenceOp::Deregister => {
                return match self.drop_record(user) {
                    Some(r) => Applied {
                        user,
                        outcome: Outcome::Deregistered,
                        zone: Some(r.zone),
                        moved: None,
                        expires_at_ms: None,
                    },
                    None => ignored(Outcome::IgnoredUnknown),
                };
            }
            PresenceOp::Register { info, lease_ms }
            | PresenceOp::Refresh { info, lease_ms }
            | PresenceOp::Move { info, lease_ms } => (info.clone().normalized(), *lease_ms),
        };
        let is_register = matches!(w.op, PresenceOp::Register { .. });
        let outcome = match &live {
            Some(_) if !same_run => Outcome::Replaced,
            Some(r) if r.zone != info.zone => Outcome::Moved,
            Some(_) => Outcome::Refreshed,
            // A refresh or move with no live record: the user's lease ran
            // out before this arrived, so it registers the user again.
            None if !is_register => Outcome::Reregistered,
            None => Outcome::Registered,
        };
        let registered_at_ms = match (&live, outcome) {
            (Some(r), Outcome::Refreshed | Outcome::Moved) => r.registered_at_ms,
            _ => t,
        };
        let old_zone = self.records.get(&user).map(|r| r.zone);
        let record = record_of(
            user,
            w.incarnation,
            info,
            registered_at_ms,
            t,
            lease_ms,
            seq,
        );
        let zone = record.zone;
        let expires_at_ms = record.expires_at_ms;
        self.put(record);
        Applied {
            user,
            outcome,
            zone: Some(zone),
            moved: old_zone.filter(|&z| z != zone).map(|z| (z, zone)),
            expires_at_ms: Some(expires_at_ms),
        }
    }

    /// Users matching `filter` and online at `now`, in `ClientId` order:
    /// at most `limit` of them, and how many matched in all.
    pub fn find(
        &self,
        filter: &PresenceFilter,
        limit: usize,
        now: u64,
    ) -> (Vec<PresenceRecord>, u32) {
        let live = |u: &ClientId| self.records.get(u).filter(|r| r.expires_at_ms > now);
        let empty = BTreeSet::new();
        let ids: Box<dyn Iterator<Item = &ClientId> + '_> = match filter {
            PresenceFilter::Online => Box::new(self.records.keys()),
            PresenceFilter::User(u) => {
                Box::new(self.records.get_key_value(u).map(|(k, _)| k).into_iter())
            }
            PresenceFilter::InZone(z) => Box::new(self.by_zone.get(z).unwrap_or(&empty).iter()),
            PresenceFilter::WithCapability(c) => {
                Box::new(self.by_capability.get(c).unwrap_or(&empty).iter())
            }
            PresenceFilter::InZoneWithCapability(z, c) => {
                let zone = self.by_zone.get(z).unwrap_or(&empty);
                let cap = self.by_capability.get(c).unwrap_or(&empty);
                // Walk the smaller set and look each user up in the other.
                let (small, large) = if zone.len() <= cap.len() {
                    (zone, cap)
                } else {
                    (cap, zone)
                };
                Box::new(small.iter().filter(move |u| large.contains(u)))
            }
        };
        if matches!(filter, PresenceFilter::Online) {
            // Counting from the expiry index is cheaper than filtering all.
            let matched = self.online(now);
            let records = ids.filter_map(live).take(limit).cloned().collect();
            return (records, u32::try_from(matched).unwrap_or(u32::MAX));
        }
        let mut records = Vec::new();
        let mut matched = 0u32;
        for r in ids.filter_map(live) {
            matched = matched.saturating_add(1);
            if records.len() < limit {
                records.push(r.clone());
            }
        }
        (records, matched)
    }

    /// `(records stored, users online at now, hash)`: equal on two nodes
    /// that applied the same entries. The hash covers every record and every
    /// ordering mark, in `ClientId` order (FNV-1a).
    pub fn digest(&self, now: u64) -> (u32, u32, u64) {
        let mut h = Fnv::new();
        for r in self.records.values() {
            h.client(r.user);
            h.u64(u64::from(r.incarnation));
            h.u64(r.role as u64);
            h.u64(u64::from(r.zone.0));
            h.bytes(r.endpoint.addr.as_bytes());
            for &c in &r.capabilities {
                h.u64(c as u64);
            }
            h.u64(r.registered_at_ms);
            h.u64(r.refreshed_at_ms);
            h.u64(r.expires_at_ms);
            h.u64(r.version.0);
        }
        for (u, m) in &self.marks {
            h.client(*u);
            h.u64(u64::from(m.incarnation));
            h.u64(m.req_seq);
            h.u64(m.sent_at_ms);
        }
        h.u64(self.clock_ms());
        h.u64(self.pruned_cut);
        let n = |x: usize| u32::try_from(x).unwrap_or(u32::MAX);
        (n(self.records.len()), n(self.online(now)), h.0)
    }

    /// Checks every index against the records. For tests.
    pub fn check_indexes(&self) -> Result<(), String> {
        let mut d = Directory::new();
        for r in self.records.values() {
            d.index(r);
        }
        if d.by_zone != self.by_zone {
            return Err("zone index differs from the records".into());
        }
        if d.by_capability != self.by_capability {
            return Err("capability index differs from the records".into());
        }
        if d.by_expiry != self.by_expiry {
            return Err("expiry index differs from the records".into());
        }
        Ok(())
    }
}

fn record_of(
    user: ClientId,
    incarnation: u32,
    info: PresenceInfo,
    registered_at_ms: u64,
    t: u64,
    lease_ms: u64,
    seq: Seq,
) -> PresenceRecord {
    PresenceRecord {
        user,
        incarnation,
        role: info.role,
        zone: info.zone,
        endpoint: info.endpoint,
        capabilities: info.capabilities,
        registered_at_ms,
        refreshed_at_ms: t,
        expires_at_ms: t.saturating_add(lease_ms),
        version: Version::from(seq),
    }
}

/// 64-bit FNV-1a: stable across machines and Rust versions, unlike
/// `std`'s hasher.
struct Fnv(u64);

impl Fnv {
    fn new() -> Fnv {
        Fnv(0xcbf2_9ce4_8422_2325)
    }
    fn bytes(&mut self, b: &[u8]) {
        for &x in b {
            self.0 ^= u64::from(x);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
        // Length, so ("ab", "c") and ("a", "bc") differ.
        self.u64_raw(b.len() as u64);
    }
    fn u64_raw(&mut self, v: u64) {
        for x in v.to_le_bytes() {
            self.0 ^= u64::from(x);
            self.0 = self.0.wrapping_mul(0x0100_0000_01b3);
        }
    }
    fn u64(&mut self, v: u64) {
        self.u64_raw(v);
    }
    fn client(&mut self, c: ClientId) {
        self.u64(u64::from(c.machine));
        self.u64(u64::from(c.process));
        self.u64(u64::from(c.user));
    }
}
