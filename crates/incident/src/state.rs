//! Committed incidents, resources and assignments (design log DL-029), changed
//! only by applying committed log entries in `seq` order.
//!
//! The planning snapshot is shared with planning threads through an `Arc`, so
//! applying an entry while a plan holds the old snapshot copies it. The
//! snapshot is therefore kept small: every resource, but only open incidents
//! and no assignments (DL-058). Full state lives beside it for queries.
//!
//! Applying an entry only stores what the plan wrote. Time-dependent views,
//! an incident past its TTL or the units of an expired hold, are worked out
//! when read: queries from the request's `sent_at_ms`, plans from theirs,
//! kept near the committed clients' time (`planner::plan_time`). That time,
//! [`State::clients_now_ms`], is the median client timestamp of the last
//! [`CLOCK_WINDOW`] committed entries, so one client with a wrong clock
//! cannot move it; the snapshot carries it for planning. Pruning is the one
//! change apply makes on its own, and it removes only what expired well
//! before that time. A plan computed before a prune and committed after it
//! must not bring pruned items back, so apply ignores writes of anything
//! that expired by the last prune's cut. Every node therefore holds the same
//! state after the same entries, with no local clock involved.
//!
//! A change index records, per zone, the log position of each item's last
//! write, so a client back from being offline can ask for only what changed
//! in its zones since the position it last saw ([`Query::ChangesSince`],
//! design log DL-082). Each live item has exactly one place in it, so it
//! grows with the state, not with the log.

use crate::claims;
use crate::planner::{expiry, plan_time, release_expired};
use proto::{
    Assignment, Changes, ChangesSince, ClaimItem, Entry, EntryKind, Incident, IncidentId,
    IncidentStatus, LeaseId, MAX_CHANGE_ITEMS, MAX_CHANGE_ZONES, OpResult, Query, Request,
    ResourceId, Seq, Snapshot, StateMachine, Version, Write, ZoneId,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

/// Expired items are dropped this long after they expire, measured on the
/// clients' clocks, which may disagree by this much.
pub const PRUNE_SLACK_MS: u64 = 60_000;
/// Pruning runs at every entry whose `seq` is a multiple of this, so every
/// node prunes at the same log positions.
pub const PRUNE_EVERY: u64 = 1_024;
/// Committed entries whose client timestamps give the clients' clock (odd,
/// so the median is one of them). Moving the median takes 16 of the last 31
/// entries from wrong clocks. A longer window resists longer bursts but
/// lags further behind real time, by about half the window's span: 31
/// entries lag 1.5 s at 10 requests/s, inside the planner's
/// `CLOCK_SLACK_MS`, where 255 entries lagged 13 s and held back every
/// hold's release by about that much.
pub const CLOCK_WINDOW: usize = 31;

/// An item a catch-up read can return.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Item {
    Incident(IncidentId),
    Resource(ResourceId),
    Assignment(IncidentId, ResourceId),
    /// In its item's zone (DL-089).
    Lease(LeaseId),
}

/// Where each live item was last written, by zone and log position, for
/// [`Query::ChangesSince`]. Assignments belong to their incident's zone.
#[derive(Debug, Default)]
struct ChangeIndex {
    by_zone: BTreeMap<ZoneId, BTreeMap<Seq, BTreeSet<Item>>>,
    last: BTreeMap<Item, (ZoneId, Seq)>,
}

impl ChangeIndex {
    fn unlink(&mut self, zone: ZoneId, seq: Seq, item: Item) {
        if let Some(at) = self.by_zone.get_mut(&zone) {
            if let Some(items) = at.get_mut(&seq) {
                items.remove(&item);
                if items.is_empty() {
                    at.remove(&seq);
                }
            }
            if at.is_empty() {
                self.by_zone.remove(&zone);
            }
        }
    }

    /// `item` was written at `seq`: it moves to that position.
    fn record(&mut self, item: Item, zone: ZoneId, seq: Seq) {
        if let Some((z, s)) = self.last.insert(item, (zone, seq)) {
            self.unlink(z, s, item);
        }
        self.by_zone
            .entry(zone)
            .or_default()
            .entry(seq)
            .or_default()
            .insert(item);
    }

    /// `item` was pruned.
    fn forget(&mut self, item: Item) {
        if let Some((z, s)) = self.last.remove(&item) {
            self.unlink(z, s, item);
        }
    }

    fn len(&self) -> usize {
        self.last.len()
    }
}

#[derive(Debug, Default)]
pub struct State {
    snap: Arc<Snapshot>,
    incidents: BTreeMap<IncidentId, Incident>,
    /// The incidents of each zone, so a zone query reads only its own.
    by_zone: BTreeMap<ZoneId, BTreeSet<IncidentId>>,
    assignments: BTreeMap<(IncidentId, ResourceId), Assignment>,
    /// The client timestamp of each of the last [`CLOCK_WINDOW`] committed
    /// entries that carried one (the latest of its writes). Pruning compares
    /// against their median, never against a local clock, so it is
    /// deterministic, and a minority of clients with wrong clocks cannot
    /// move it.
    recent_ms: VecDeque<u64>,
    /// The last prune's cut. Anything that expired by then is gone, and
    /// writes of it from plans computed before the prune are ignored.
    pruned_cut: u64,
    /// Last applied entry. The snapshot's own `applied` is the last entry
    /// that changed it: entries without writes leave the snapshot alone, so
    /// they never force a copy while planning jobs hold it.
    applied: Seq,
    /// Each live item's last write, for catch-up reads.
    changes: ChangeIndex,
}

/// `i` as seen at `now`: `Expired` once its TTL has run out, unless it was
/// resolved first.
fn as_of(i: &Incident, now: u64) -> Incident {
    let mut i = i.clone();
    if expiry(&i) <= now && i.status != IncidentStatus::Resolved {
        i.status = IncidentStatus::Expired;
    }
    i
}

/// The median of `recent`, 0 if it is empty.
fn median(recent: &VecDeque<u64>) -> u64 {
    let mut v: Vec<u64> = recent.iter().copied().collect();
    if v.is_empty() {
        return 0;
    }
    let mid = v.len() / 2;
    *v.select_nth_unstable(mid).1
}

impl State {
    /// The clients' time as committed: the median of the recent entries'
    /// client timestamps (0 before any). Also `Snapshot::clients_now_ms`.
    pub fn clients_now_ms(&self) -> u64 {
        median(&self.recent_ms)
    }

    pub fn new() -> State {
        State::default()
    }

    /// Every incident not yet pruned, as last written.
    pub fn incidents(&self) -> &BTreeMap<IncidentId, Incident> {
        &self.incidents
    }

    /// Every assignment not yet pruned.
    pub fn assignments(&self) -> &BTreeMap<(IncidentId, ResourceId), Assignment> {
        &self.assignments
    }

    /// Items in the change index; equal to the live incidents, resources,
    /// assignments and leases it covers (tests check this).
    pub fn indexed_changes(&self) -> usize {
        self.changes.len()
    }

    /// Every incident and resource in `q.zones`, every assignment to an
    /// incident in them and every lease on an item in them, last written
    /// after `q.after`, in log order, as seen at `now` (like the other
    /// queries). The answer stops after the first
    /// log position that brings it to `q.limit` items, never inside one
    /// position, so `upto` is exact: everything up to it is in the answer
    /// and nothing after it is.
    pub fn changes_since(&self, q: &ChangesSince, now: u64) -> Changes {
        let limit = q.limit.clamp(1, MAX_CHANGE_ITEMS) as usize;
        // `query` refuses more zones; a direct caller gets the first ones.
        let zones: BTreeSet<ZoneId> = q.zones.iter().copied().collect();
        let zones: BTreeSet<ZoneId> = zones.into_iter().take(MAX_CHANGE_ZONES).collect();
        let from = Seq(q.after.0.saturating_add(1));
        let mut cursors: Vec<_> = zones
            .iter()
            .filter_map(|z| self.changes.by_zone.get(z))
            .map(|at| at.range(from..).peekable())
            .collect();
        let mut picked: Vec<(Item, Seq)> = Vec::new();
        let mut upto = None;
        let mut complete = true;
        // Each round takes the lowest log position any zone still has to give.
        while let Some(seq) = cursors
            .iter_mut()
            .filter_map(|c| c.peek().map(|(s, _)| **s))
            .min()
        {
            let mut group: Vec<(Item, Seq)> = Vec::new();
            for c in &mut cursors {
                if let Some((s, items)) = c.peek()
                    && **s == seq
                {
                    group.extend(items.iter().map(|&i| (i, seq)));
                    c.next();
                }
            }
            if !picked.is_empty() && picked.len() + group.len() > limit {
                complete = false;
                break;
            }
            picked.extend(group);
            upto = Some(seq);
            if picked.len() >= limit {
                complete = cursors.iter_mut().all(|c| c.peek().is_none());
                break;
            }
        }
        let mut out = Changes {
            incidents: Vec::new(),
            resources: Vec::new(),
            assignments: Vec::new(),
            leases: Vec::new(),
            // A complete answer is current to everything this node applied.
            // Never behind `after`: a client that already saw a later
            // position from another node must not be sent backwards.
            upto: if complete {
                self.applied.max(q.after)
            } else {
                upto.unwrap_or(q.after)
            },
            complete,
        };
        for (item, at) in picked {
            match item {
                Item::Incident(id) => {
                    if let Some(i) = self.incidents.get(&id) {
                        out.incidents.push((as_of(i, now), at));
                    }
                }
                Item::Resource(id) => {
                    if let Some((r, _)) = self.snap.resources.get(&id) {
                        out.resources.push((release_expired(r.clone(), now), at));
                    }
                }
                Item::Assignment(i, r) => {
                    if let Some(a) = self.assignments.get(&(i, r)) {
                        out.assignments.push((a.clone(), at));
                    }
                }
                Item::Lease(id) => {
                    if let Some((l, _)) = self.snap.leases.get(&id) {
                        out.leases.push((l.clone(), at));
                    }
                }
            }
        }
        out
    }

    /// Drops incidents, assignments, resources and leases that expired more than
    /// [`PRUNE_SLACK_MS`] before the latest committed client timestamp.
    /// Resource holds are never touched here: their units go back only in
    /// a plan's writes (see `planner`), and a pruned resource takes its holds
    /// with it.
    fn prune(&mut self, seq: Seq) {
        if self.recent_ms.is_empty() {
            return;
        }
        let cut = self.clients_now_ms().saturating_sub(PRUNE_SLACK_MS);
        self.pruned_cut = self.pruned_cut.max(cut);
        let gone = |i: &Incident| expiry(i) <= cut;
        // Copy the snapshot only if something in it will go.
        let stale = self.snap.incidents.values().any(|(i, _)| gone(i))
            || self
                .snap
                .resources
                .values()
                .any(|(r, _)| r.expires_at_ms <= cut)
            || self
                .snap
                .leases
                .values()
                .any(|(l, _)| l.expires_at_ms <= cut);
        let changes = &mut self.changes;
        if stale {
            let s = Arc::make_mut(&mut self.snap);
            s.applied = seq;
            s.incidents.retain(|_, (i, _)| !gone(i));
            s.resources.retain(|id, (r, _)| {
                let keep = r.expires_at_ms > cut;
                if !keep {
                    changes.forget(Item::Resource(*id));
                }
                keep
            });
            // A lease never outlives its item, so none outlives a pruned one.
            s.leases.retain(|id, (l, _)| {
                let keep = l.expires_at_ms > cut;
                if !keep {
                    changes.forget(Item::Lease(*id));
                }
                keep
            });
        }
        let by_zone = &mut self.by_zone;
        self.incidents.retain(|id, i| {
            let keep = !gone(i);
            if !keep {
                changes.forget(Item::Incident(*id));
                if let Some(ids) = by_zone.get_mut(&i.zone) {
                    ids.remove(id);
                    if ids.is_empty() {
                        by_zone.remove(&i.zone);
                    }
                }
            }
            keep
        });
        self.assignments.retain(|&(i, r), a| {
            let keep = a.expires_at_ms > cut;
            if !keep {
                changes.forget(Item::Assignment(i, r));
            }
            keep
        });
    }
}

impl StateMachine for State {
    fn apply(&mut self, entry: &Entry) {
        let version = Version::from(entry.seq);
        self.applied = entry.seq;
        // Presence writes belong to the directory. An entry with only those
        // must not copy the snapshot (Phase 2 plan, decision 4).
        if let EntryKind::Result { writes, .. } = &entry.kind
            && writes.iter().any(|w| !matches!(w, Write::Presence(_)))
        {
            // Copy-on-write: copies the snapshot only if a job still holds it.
            let s = Arc::make_mut(&mut self.snap);
            s.applied = entry.seq;
            let mut stamp = 0;
            let cut = self.pruned_cut;
            let mut assigned: Vec<(IncidentId, ResourceId)> = Vec::new();
            for w in writes {
                match w {
                    // Already pruned: a plan from before the prune.
                    Write::PutIncident(i) if expiry(i) <= cut => {
                        stamp = stamp.max(i.reported_at_ms);
                    }
                    Write::PutResource(r) if r.expires_at_ms <= cut => {}
                    Write::PutAssignment(a) if a.expires_at_ms <= cut => {
                        stamp = stamp.max(a.created_at_ms);
                    }
                    Write::PutIncident(i) => {
                        stamp = stamp.max(i.reported_at_ms);
                        if i.status == IncidentStatus::Open {
                            s.incidents.insert(i.id, (i.clone(), version));
                        } else {
                            s.incidents.remove(&i.id);
                        }
                        // Zones never change, but keep the index right if one did.
                        if let Some(old) = self.incidents.insert(i.id, i.clone())
                            && old.zone != i.zone
                            && let Some(ids) = self.by_zone.get_mut(&old.zone)
                        {
                            ids.remove(&i.id);
                        }
                        self.by_zone.entry(i.zone).or_default().insert(i.id);
                        self.changes.record(Item::Incident(i.id), i.zone, entry.seq);
                    }
                    Write::PutResource(r) => {
                        s.resources.insert(r.id, (r.clone(), version));
                        self.changes.record(Item::Resource(r.id), r.zone, entry.seq);
                    }
                    Write::PutAssignment(a) => {
                        stamp = stamp.max(a.created_at_ms);
                        self.assignments.insert((a.incident, a.resource), a.clone());
                        assigned.push((a.incident, a.resource));
                    }
                    // Ended by the last prune's cut: a plan from before it.
                    Write::PutLease(l) if l.expires_at_ms <= cut => {
                        stamp = stamp.max(l.requested_at_ms);
                    }
                    Write::PutLease(l) => {
                        stamp = stamp.max(l.requested_at_ms);
                        let mut l = l.clone();
                        // Granted by this entry, unless it was granted before.
                        l.granted_at = s
                            .leases
                            .get(&l.id)
                            .map_or(version, |(old, _)| old.granted_at);
                        // The item is written earlier in the same entry or
                        // is already known; a task's incident may no longer
                        // be open, so it is looked up in the full state.
                        let zone = match l.item {
                            ClaimItem::Resource(r) => s.resources.get(&r).map(|(r, _)| r.zone),
                            ClaimItem::Task(i) => self.incidents.get(&i).map(|i| i.zone),
                        };
                        match zone {
                            Some(z) => self.changes.record(Item::Lease(l.id), z, entry.seq),
                            None => self.changes.forget(Item::Lease(l.id)),
                        }
                        s.leases.insert(l.id, (l, version));
                    }
                    Write::DeleteLease(id) => {
                        s.leases.remove(id);
                        self.changes.forget(Item::Lease(*id));
                    }
                    Write::Presence(_) => {}
                }
            }
            // After the loop, so an incident written in the same entry is known.
            // An assignment whose incident is unknown (already pruned) has no
            // zone and cannot be asked for.
            for (i, r) in assigned {
                match self.incidents.get(&i) {
                    Some(inc) => self
                        .changes
                        .record(Item::Assignment(i, r), inc.zone, entry.seq),
                    // No longer askable: drop any older place in the index
                    // rather than keep a stale one.
                    None => self.changes.forget(Item::Assignment(i, r)),
                }
            }
            if stamp > 0 {
                if self.recent_ms.len() == CLOCK_WINDOW {
                    self.recent_ms.pop_front();
                }
                self.recent_ms.push_back(stamp);
                s.clients_now_ms = median(&self.recent_ms);
            }
        }
        if entry.seq.0.is_multiple_of(PRUNE_EVERY) {
            self.prune(entry.seq);
        }
    }

    fn snapshot(&self) -> Arc<Snapshot> {
        Arc::clone(&self.snap)
    }

    fn version_of(&self, id: ResourceId) -> Option<Version> {
        let s = &self.snap;
        s.resources
            .get(&id)
            .map(|(_, v)| *v)
            .or_else(|| s.incidents.get(&id).map(|(_, v)| *v))
            .or_else(|| s.leases.get(&id).map(|(_, v)| *v))
    }

    fn applied(&self) -> Seq {
        self.applied
    }

    /// Answers as of the request's own timestamp: an incident past its TTL is
    /// `Expired`, a zone lists only incidents still live, and a resource
    /// shows the units free at that time, expired holds released. An
    /// incident or resource already pruned is unknown (`None`). Leases are
    /// judged at `plan_time` of that timestamp instead, as plans judge them
    /// (`claims`, DL-089).
    fn query(&self, req: &Request) -> OpResult {
        let now = req.sent_at_ms;
        match &req.op {
            proto::Op::Query(Query::Incident(id)) => {
                OpResult::Incident(self.incidents.get(id).map(|i| as_of(i, now)))
            }
            proto::Op::Query(Query::IncidentsInZone(z)) => OpResult::Incidents(
                self.by_zone
                    .get(z)
                    .into_iter()
                    .flatten()
                    .filter_map(|id| self.incidents.get(id))
                    .filter(|i| expiry(i) > now)
                    .cloned()
                    .collect(),
            ),
            proto::Op::Query(Query::Resource(id)) => OpResult::Resource(
                self.snap
                    .resources
                    .get(id)
                    .map(|(r, _)| release_expired(r.clone(), now)),
            ),
            // Leases are judged at a plan's kind of time, so a query and a
            // plan agree on which are live even while the committed clock
            // lags (`claims`, DL-089).
            proto::Op::Query(Query::Lease(id)) => {
                let now = plan_time(&self.snap, now);
                OpResult::Lease(
                    self.snap
                        .leases
                        .get(id)
                        .filter(|(l, _)| claims::live(l, now))
                        .map(|(l, _)| claims::as_of(&self.snap, l, now)),
                )
            }
            proto::Op::Query(Query::Claims(item)) => {
                let now = plan_time(&self.snap, now);
                OpResult::Leases(
                    claims::leases_on(&self.snap, *item, now)
                        .into_iter()
                        .map(|(l, _)| claims::as_of(&self.snap, l, now))
                        .collect(),
                )
            }
            proto::Op::Query(Query::ChangesSince(q)) => {
                let distinct: BTreeSet<ZoneId> = q.zones.iter().copied().collect();
                if distinct.len() > MAX_CHANGE_ZONES {
                    // Truncating would let the client believe it is current
                    // for zones it never got.
                    OpResult::Refused(format!(
                        "at most {MAX_CHANGE_ZONES} zones per catch-up read"
                    ))
                } else {
                    OpResult::Changes(self.changes_since(q, now))
                }
            }
            _ => OpResult::Refused("not a query".into()),
        }
    }
}
