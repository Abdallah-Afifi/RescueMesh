//! The directory: who is online, applied from committed presence writes.
//!
//! Every node applies the same writes in log order with the rules below, so
//! every node holds the same directory after the same entries (design log
//! DL-078). Nothing here reads a local clock. Time comes from the requests
//! themselves (DL-079, amended by DL-085). A write is applied at its client
//! timestamp, capped at [`CLOCK_SLACK_MS`] past whichever is later: the
//! user's own current expiry, or the lower median of the other users in the
//! clock sample. The committed clock that pruning uses is the lower median
//! of the whole sample. The sample holds, for each user still writing, the
//! latest time it claimed:
//! - a user's write counts in it at most once per `presence.refresh_ms` of
//!   its own claimed time, so writing more often buys no weight;
//! - a user leaves it when it deregisters, is pruned, or goes stale: some
//!   other user made three counted writes since its own last one, so it
//!   missed about two rounds.
//!
//! What a wrong clock can do:
//! - **Others are unaffected** while fewer than half of the users still
//!   writing have wrong clocks, which covers every user of one client
//!   machine out of three, at any write rate. A minority cannot move a
//!   median, so no fast clock can prune, hide or shorten anyone else's
//!   record, or make their writes be ignored. The dead leave the sample
//!   within about two rounds, so they cannot hold the clock back, and since
//!   the sample keeps claims rather than capped times, the clock is back to
//!   the present within a round after any pause (DL-085, both reviews).
//! - **A fast clock helps only itself.** Its own expiry is part of its cap,
//!   so each refresh can be applied up to a lease past the last one, until
//!   it reaches its own clock: a client `d` ahead can stay listed up to `d`
//!   after its last refresh. Bounding that by the other writers would cap an
//!   honest user whose only peers went quiet (the test
//!   `a_user_who_stops_refreshing_does_not_shorten_anyone_elses_lease`).
//! - **A slow clock hurts only itself.** A client more than a lease behind
//!   writes records that have already expired by everyone else's time, and
//!   one more than [`PRUNE_SLACK_MS`] behind the committed clock is ignored
//!   after the next prune ([`Outcome::IgnoredPruned`]), although the cloud
//!   still answers `Committed`.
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
use std::collections::{BTreeMap, BTreeSet};

/// A user's write counts in the clock sample at most once per this many
/// milliseconds of its claimed time, unless the node sets
/// `presence.refresh_ms` ([`Directory::with_count_every`]).
pub const DEFAULT_COUNT_EVERY_MS: u64 = 10_000;
/// How far a write's or a query's client timestamp may stray from the
/// committed clock. The same value the planner uses (`CLOCK_SLACK_MS`).
pub const CLOCK_SLACK_MS: u64 = 5_000;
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
    /// The write was a deregistration.
    left: bool,
}

/// One user in the clock sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Writer {
    /// The latest time it claimed (its requests' `sent_at_ms`).
    latest: u64,
    /// The claimed time of its last counted write.
    counted_at: u64,
    /// The numbers of its last three counted writes, oldest first; 0: none.
    pos: [u64; 3],
}

#[derive(Debug, Clone, Default)]
pub struct Directory {
    records: BTreeMap<ClientId, PresenceRecord>,
    marks: BTreeMap<ClientId, Mark>,
    by_zone: BTreeMap<ZoneId, BTreeSet<ClientId>>,
    by_capability: BTreeMap<ResourceKind, BTreeSet<ClientId>>,
    /// Every record by expiry, to count who is online without a scan.
    by_expiry: BTreeSet<(u64, ClientId)>,
    /// A user's write counts in the clock sample at most once per this many
    /// milliseconds of its own claimed time (`presence.refresh_ms`).
    count_every_ms: u64,
    /// Counted writes so far.
    writes: u64,
    /// The clock sample: users still writing.
    recent: BTreeMap<ClientId, Writer>,
    /// The sample by last counted write number, oldest first, to evict.
    by_write: BTreeMap<u64, ClientId>,
    /// A writer whose last counted write is numbered below this has missed
    /// about two rounds while another user wrote three times: it is stale.
    stale_before: u64,
    /// The sample's `(latest, user)`, sorted: the clock is its lower median.
    /// A sorted vector, not a tree, because the median needs the k-th
    /// element; an update moves about 16 bytes per user in the sample.
    by_time: Vec<(u64, ClientId)>,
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
        Directory::default().with_count_every(DEFAULT_COUNT_EVERY_MS)
    }

    /// Counts a user's write in the clock sample at most once per `ms` of
    /// its own claimed time; the node passes `presence.refresh_ms`.
    pub fn with_count_every(mut self, ms: u64) -> Directory {
        self.count_every_ms = ms;
        self
    }

    /// The committed clock used for pruning: the lower median of the times
    /// the users in the clock sample last claimed, 0 when it is empty.
    pub fn clock_ms(&self) -> u64 {
        let n = self.by_time.len();
        if n == 0 {
            0
        } else {
            self.by_time[(n - 1) / 2].0
        }
    }

    /// The lower median of the sample's claimed times except `user`'s,
    /// `None` if no one else is in the sample.
    fn median_of_others(&self, user: ClientId) -> Option<u64> {
        let own = self
            .recent
            .get(&user)
            .and_then(|w| self.by_time.binary_search(&(w.latest, user)).ok());
        let others = self.by_time.len() - usize::from(own.is_some());
        if others == 0 {
            return None;
        }
        let m = (others - 1) / 2;
        // Skip the user's own entry if it sits at or below the median.
        let i = match own {
            Some(p) if p <= m => m + 1,
            _ => m,
        };
        Some(self.by_time[i].0)
    }

    /// Takes `user`'s write, which claimed time `claim`, into the clock
    /// sample, and drops the writers that went stale.
    ///
    /// - The sample keeps each user's latest claim: a claimed time, not the
    ///   capped one, so after a pause an honest majority moves the clock to
    ///   the present within a round, instead of capped times holding it in
    ///   the past.
    /// - A write counts at most once per `count_every_ms` of the user's own
    ///   claimed time, so writing more often gives no more weight.
    /// - A user is stale once some other user has made three counted writes
    ///   since its own last one: it missed about two rounds. Dead users
    ///   therefore leave the sample however many of them there are, and an
    ///   honest user that refreshes on time never does.
    fn observe(&mut self, user: ClientId, claim: u64) {
        let prev = self.recent.get(&user).copied();
        if let Some(p) = prev
            && let Ok(at) = self.by_time.binary_search(&(p.latest, user))
        {
            self.by_time.remove(at);
        }
        let counts = prev.is_none_or(|p| claim >= p.counted_at.saturating_add(self.count_every_ms));
        let mut w = prev.unwrap_or(Writer {
            latest: claim,
            counted_at: claim,
            pos: [0; 3],
        });
        // A late retry never moves a writer back in time.
        w.latest = w.latest.max(claim);
        if counts {
            self.writes += 1;
            if let Some(p) = prev {
                self.by_write.remove(&p.pos[2]);
            }
            w.counted_at = claim;
            w.pos = [w.pos[1], w.pos[2], self.writes];
            self.by_write.insert(self.writes, user);
            self.stale_before = self.stale_before.max(w.pos[0]);
        }
        self.recent.insert(user, w);
        let at = self.by_time.partition_point(|x| *x < (w.latest, user));
        self.by_time.insert(at, (w.latest, user));
        while let Some((&n, &old)) = self.by_write.first_key_value()
            && n < self.stale_before
        {
            self.forget_writer(old);
        }
    }

    /// Takes `user` out of the clock sample (it left, was pruned, or went
    /// stale).
    fn forget_writer(&mut self, user: ClientId) {
        if let Some(w) = self.recent.remove(&user) {
            self.by_write.remove(&w.pos[2]);
            if let Ok(at) = self.by_time.binary_search(&(w.latest, user)) {
                self.by_time.remove(at);
            }
        }
    }

    /// The time `user`'s write sent at `sent_at_ms` is applied at: its own
    /// timestamp, capped at [`CLOCK_SLACK_MS`] past the later of the user's
    /// current expiry and the lower median of the other users' last applied
    /// times. Uncapped only when the directory holds no one else and the
    /// user has no record.
    pub fn time_of(&self, user: ClientId, sent_at_ms: u64) -> u64 {
        let others = self.median_of_others(user);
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
            self.forget_writer(user);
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
        // Every write is a sample of its client's clock, ignored ones too. The
        // claim goes in, not the capped time: a median of claims cannot be
        // moved by a minority, and it follows an honest majority at once.
        self.observe(user, w.sent_at_ms);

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
        // Another run's request sent before a newer run deregistered is late:
        // otherwise an old run's delayed refresh could bring the user back
        // (DL-085). Only after a deregistration: if the record merely lapsed,
        // a client whose clock was set back must be able to come back.
        // While the record is live the rule below applies.
        if !same_run && mark.is_some_and(|m| m.left && w.sent_at_ms < m.sent_at_ms) {
            return ignored(Outcome::IgnoredOtherRun);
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
                left: matches!(w.op, PresenceOp::Deregister),
            },
        );

        let (info, lease_ms) = match &w.op {
            PresenceOp::Deregister => {
                // It left: its clock no longer speaks for anyone.
                self.forget_writer(user);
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
        // Only a live record has a zone to move from: a user registering
        // again after its lease ran out did not move (DL-085).
        let old_zone = live.as_ref().map(|r| r.zone);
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
            h.u64(u64::from(m.left));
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
        let mut times: Vec<(u64, ClientId)> =
            self.recent.iter().map(|(&u, w)| (w.latest, u)).collect();
        times.sort_unstable();
        let by_write: BTreeMap<u64, ClientId> =
            self.recent.iter().map(|(&u, w)| (w.pos[2], u)).collect();
        if times != self.by_time || by_write != self.by_write {
            return Err("clock sample out of step".into());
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
