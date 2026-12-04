//! Claims, leases and `Reconciling` (Phase 2, workstream D; design log
//! DL-089 and DL-090).
//!
//! A client claims units of a resource, or the response task of an open
//! incident, for a time-limited lease. Every function here is a pure plan,
//! like the rest of the planner: it reads the snapshot and the request and
//! returns writes, which the coordinator commits only if everything the
//! plan read is still at the version it saw (invariant I3).
//!
//! ## Why this is safe
//!
//! - **Resource units are holds.** A lease on a resource is backed by a
//!   [`Hold`] on the resource with the lease's id, written in the same entry
//!   as the lease. `capacity == available + Σ holds.units` therefore covers
//!   leases too, the planner never gives leased units to an incident, and a
//!   lease's units come back at its expiry exactly as an assignment's do
//!   (`planner::release_expired`).
//! - **Every claim writes its item.** A claim on a resource writes the
//!   resource; a claim on a task writes the incident, unchanged. Two claims
//!   planned against the same version of an item cannot both commit: the
//!   second is stale and is planned again, against the first.
//! - **Every lease has its own version.** Renewals, releases and
//!   resolutions read the leases they change, so two of them on one lease
//!   cannot both commit either.
//!
//! ## Conflict policy (Phase 2 plan, decision 8)
//!
//! - **Online claim** (`seen_version == None`): granted if the item is free
//!   when it is planned, refused otherwise. The first committed claim wins;
//!   no conflict state is needed.
//! - **Speculative claim** (`seen_version == Some(v)`), made offline against
//!   the version `v` the client last saw and sent on reconnection:
//!   - if the item is still free, it is granted like an online claim, even
//!     if the version moved: reconciled automatically;
//!   - if a lease now holds what it needs, both leases move into
//!     `Reconciling`, each naming the other. Units are not given twice: the
//!     resource holds what the larger of the two needs, not both. The item's
//!     owner picks one ([`resolve`]); a release by either claimant gives the
//!     item to the other; or the pair ends when the leases expire. The later
//!     lease never outlives the earlier one, and a lease in `Reconciling`
//!     cannot be renewed, so the pair cannot outlast its first claim.
//!   - if what it needs is held by incidents' assignments, or by a pair
//!     already in `Reconciling`, it is refused: emergency dispatch keeps the
//!     units, and the client learns it on reconnection.
//!
//! ## Time
//!
//! A lease is timed and judged at the plan's time (`now`): the request's
//! timestamp kept within `CLOCK_SLACK_MS` of the committed clients' clock
//! (DL-072), as holds are. A client whose clock is fast cannot lengthen its
//! lease by more than that. Queries about leases judge them at the same kind
//! of time (`planner::plan_time` of the asker's timestamp), so when few
//! requests are committed and that clock lags real time, a query and a plan
//! still agree on which leases are live.
//!
//! ## What a speculative claim may contest
//!
//! Only a lease granted after the version the claim was made against
//! (`Lease::granted_at > seen_version`): one the client could not have seen.
//! A lease it saw is a conflict it knew of, refused like an online claim;
//! one of its own user's leases is no conflict. The client is trusted to
//! report the version it saw, as it is trusted with its timestamps.

use crate::planner::{expiry, release_expired};
use proto::{
    ClaimItem, Hold, Lease, LeaseId, Op, OpResult, PlanOutput, Request, ResourceId, ResourceOffer,
    Snapshot, Version, Write,
};

fn refused(why: &str) -> PlanOutput {
    PlanOutput {
        read_set: Vec::new(),
        writes: Vec::new(),
        result: OpResult::Refused(why.into()),
    }
}

/// True while the lease has not expired. A released or resolved lease is
/// deleted; one past its expiry stays in the snapshot until a prune.
pub fn live(l: &Lease, now: u64) -> bool {
    l.expires_at_ms > now
}

/// True if `l` on resource `r` (expired holds already released) still has
/// the hold of all its units. A plan's time is not monotone across plans
/// (each request is clamped near the committed clock on its own), so a lease
/// live at this plan's time may have lost its hold to an earlier plan made at
/// a later time.
fn backed(r: &ResourceOffer, l: &Lease) -> bool {
    r.holds
        .iter()
        .filter(|h| h.incident == l.id)
        .map(|h| h.units)
        .sum::<u32>()
        >= l.units
}

fn lease<'a>(snap: &'a Snapshot, id: &LeaseId) -> Option<(&'a Lease, Version)> {
    snap.leases.get(id).map(|(l, v)| (l, *v))
}

/// The other lease of `l`'s pair in `Reconciling`, while both are live and
/// still name each other.
pub fn partner<'a>(snap: &'a Snapshot, l: &Lease, now: u64) -> Option<(&'a Lease, Version)> {
    let (o, v) = lease(snap, &l.reconciling_with?)?;
    (live(l, now) && live(o, now) && o.reconciling_with == Some(l.id)).then_some((o, v))
}

/// `l` as seen at `now`: out of `Reconciling` once its pair has ended.
pub fn as_of(snap: &Snapshot, l: &Lease, now: u64) -> Lease {
    let mut out = l.clone();
    if partner(snap, l, now).is_none() {
        out.reconciling_with = None;
    }
    out
}

/// The live leases on `item`, by id. A scan of every lease: leases are few
/// beside resources and incidents (one per claim in its lease time).
pub fn leases_on(snap: &Snapshot, item: ClaimItem, now: u64) -> Vec<(&Lease, Version)> {
    snap.leases
        .values()
        .filter(|(l, _)| l.item == item && live(l, now))
        .map(|(l, v)| (l, *v))
        .collect()
}

fn resource(snap: &Snapshot, id: ResourceId) -> Option<(&ResourceOffer, Version)> {
    snap.resources.get(&id).map(|(r, v)| (r, *v))
}

/// Takes `l`'s hold off `r`, returning its units; 0 if it has none.
fn take_hold(r: &mut ResourceOffer, l: LeaseId) -> u32 {
    let mut units = 0;
    r.holds.retain(|h| {
        let mine = h.incident == l;
        if mine {
            units += h.units;
        }
        !mine
    });
    units
}

/// Claim units of a resource, or an incident's response task.
pub fn claim(snap: &Snapshot, req: &Request, now: u64) -> PlanOutput {
    let (item, units, lease_ms, seen) = match &req.op {
        Op::ClaimResource {
            resource,
            units,
            lease_ms,
            seen_version,
        } => (
            ClaimItem::Resource(*resource),
            *units,
            *lease_ms,
            *seen_version,
        ),
        Op::ClaimTask {
            incident,
            lease_ms,
            seen_version,
        } => (ClaimItem::Task(*incident), 1, *lease_ms, *seen_version),
        _ => return refused("not a claim"),
    };
    if units == 0 || lease_ms == 0 {
        return refused("units and lease must be positive");
    }
    let mut mine = Lease {
        id: req.id,
        item,
        client: req.id.client,
        owner: req.id.client,
        units,
        claimed_at_ms: now,
        updated_at_ms: now,
        requested_at_ms: req.sent_at_ms,
        expires_at_ms: 0,
        item_expires_at_ms: 0,
        seen_version: seen,
        reconciling_with: None,
        granted_at: Version(0),
    };
    // What the claim reads, and the write of its item that serialises it
    // with every other claim on the item.
    let (mut read_set, item_write, mut r) = match item {
        ClaimItem::Resource(id) => {
            let Some((r, v)) = resource(snap, id) else {
                return refused("unknown resource");
            };
            if r.expires_at_ms <= now {
                return refused("the resource has expired");
            }
            mine.owner = r.owner;
            mine.item_expires_at_ms = r.expires_at_ms;
            (vec![(id, v)], None, Some(release_expired(r.clone(), now)))
        }
        ClaimItem::Task(id) => {
            let Some((i, v)) = snap.incidents.get(&id) else {
                return refused("no open incident with that id");
            };
            if expiry(i) <= now {
                return refused("the incident has expired");
            }
            mine.owner = i.owner;
            mine.item_expires_at_ms = expiry(i);
            (vec![(id, *v)], Some(Write::PutIncident(i.clone())), None)
        }
    };
    if r.as_ref().is_some_and(|r| r.capacity < units) {
        return refused("more units than the resource has");
    }
    mine.expires_at_ms = now.saturating_add(lease_ms).min(mine.item_expires_at_ms);
    let held = leases_on(snap, item, now);
    let free = match &r {
        Some(r) => r.available >= units,
        None => held.is_empty(),
    };
    let finish = |r: Option<ResourceOffer>, leases: Vec<Lease>, result, read_set| {
        let mut writes: Vec<Write> = r.map(Write::PutResource).into_iter().collect();
        writes.extend(item_write.clone());
        writes.extend(leases.into_iter().map(Write::PutLease));
        PlanOutput {
            read_set,
            writes,
            result,
        }
    };
    if free {
        if let Some(r) = &mut r {
            r.available -= units;
            r.holds.push(Hold {
                incident: mine.id,
                units,
                expires_at_ms: mine.expires_at_ms,
            });
        }
        return finish(r, vec![mine.clone()], OpResult::Claimed(mine), read_set);
    }
    let taken = match item {
        ClaimItem::Resource(_) => "units not available",
        ClaimItem::Task(_) => "the task is already claimed",
    };
    let Some(seen) = seen else {
        return refused(taken);
    };
    // Speculative, and the item is taken: pair with a live lease the client
    // could not have seen, of another user, not already in a pair, that
    // holds enough of what this claim needs.
    let available = r.as_ref().map_or(0, |r| r.available);
    let contestable = |o: &Lease| {
        o.granted_at > seen && o.client != mine.client && partner(snap, o, now).is_none()
    };
    if !held.iter().any(|(o, _)| contestable(o)) {
        // Taken before the client's view, or only by its own leases or
        // assignments: what it saw already showed this.
        return refused(taken);
    }
    // A task has no hold to show whether a lease still stands: of several
    // live leases (possible across plans made at different times, which are
    // not monotone), contest the one granted last.
    let mut held = held;
    if r.is_none() {
        held.sort_by_key(|(o, _)| std::cmp::Reverse(o.granted_at));
    }
    let Some((other, ov)) = held.into_iter().find(|(o, _)| {
        contestable(o)
            && r.as_ref()
                .is_none_or(|r| backed(r, o) && o.units + available >= units)
    }) else {
        return refused(match item {
            ClaimItem::Resource(_) => {
                "units not available: held by assignments or a pair in Reconciling"
            }
            ClaimItem::Task(_) => "the task is already in Reconciling",
        });
    };
    mine.reconciling_with = Some(other.id);
    mine.expires_at_ms = mine.expires_at_ms.min(other.expires_at_ms);
    if let Some(r) = &mut r {
        // The pair holds what the larger claim needs: the other lease's
        // hold, plus what this one needs beyond it, taken from free units.
        let extra = units.saturating_sub(other.units);
        if extra > 0 {
            r.available -= extra;
            r.holds.push(Hold {
                incident: mine.id,
                units: extra,
                expires_at_ms: mine.expires_at_ms,
            });
        }
    }
    let mut theirs = other.clone();
    theirs.reconciling_with = Some(mine.id);
    theirs.updated_at_ms = now;
    theirs.requested_at_ms = req.sent_at_ms;
    read_set.push((other.id, ov));
    finish(
        r,
        vec![mine.clone(), theirs],
        OpResult::Reconciling(mine),
        read_set,
    )
}

/// Extend a lease by `extend_ms`. Only its holder may, only while it is
/// live, and not while it is in `Reconciling`.
pub fn renew(snap: &Snapshot, req: &Request, now: u64) -> PlanOutput {
    let Op::RenewLease {
        lease: id,
        extend_ms,
    } = &req.op
    else {
        return refused("not a renewal");
    };
    let Some((l, lv)) = lease(snap, id) else {
        return refused("unknown lease");
    };
    if l.client != req.id.client {
        return refused("only the holder may renew a lease");
    }
    if !live(l, now) {
        return refused("the lease has ended");
    }
    if *extend_ms == 0 {
        return refused("the extension must be positive");
    }
    if partner(snap, l, now).is_some() {
        return refused("the lease is in Reconciling: its owner must decide first");
    }
    let mut l2 = as_of(snap, l, now);
    l2.updated_at_ms = now;
    l2.requested_at_ms = req.sent_at_ms;
    let mut read_set = vec![(l.id, lv)];
    let mut writes = Vec::new();
    match l.item {
        ClaimItem::Resource(rid) => {
            let Some((r, rv)) = resource(snap, rid) else {
                return refused("the resource is gone");
            };
            let mut r = release_expired(r.clone(), now);
            l2.item_expires_at_ms = l2.item_expires_at_ms.max(r.expires_at_ms);
            l2.expires_at_ms = l
                .expires_at_ms
                .saturating_add(*extend_ms)
                .min(r.expires_at_ms);
            let Some(h) = r.holds.iter_mut().find(|h| h.incident == l.id) else {
                return refused("the lease's units were released");
            };
            h.expires_at_ms = l2.expires_at_ms;
            read_set.push((rid, rv));
            writes.push(Write::PutResource(r));
        }
        ClaimItem::Task(iid) => {
            // A task has no hold that a newer claim would have taken. Plan
            // times are not monotone, so this lease may look live here after
            // a claim planned at a later time found it over and took the
            // task: then the renewal would leave two responders.
            if leases_on(snap, l.item, now)
                .iter()
                .any(|(o, _)| o.id != l.id && partner(snap, o, now).is_none())
            {
                return refused("the task has been claimed by someone else");
            }
            // Read and write the incident, as a claim does, so a claim and a
            // renewal planned at the same time cannot both commit. An
            // incident no longer open takes no new claims.
            if let Some((i, v)) = snap.incidents.get(&iid) {
                read_set.push((iid, *v));
                writes.push(Write::PutIncident(i.clone()));
            }
            l2.expires_at_ms = l
                .expires_at_ms
                .saturating_add(*extend_ms)
                .min(l.item_expires_at_ms);
        }
    }
    writes.push(Write::PutLease(l2.clone()));
    PlanOutput {
        read_set,
        writes,
        result: OpResult::Claimed(l2),
    }
}

/// Ends the pair `keep`/`drop`: `keep` leaves `Reconciling` with the item,
/// `drop` is deleted. On a resource, `keep`'s hold becomes its full units
/// and what the pair held beyond them goes back to `available`.
fn end_pair(
    snap: &Snapshot,
    (keep, kv): (&Lease, Version),
    (drop, dv): (&Lease, Version),
    now: u64,
    requested_at: u64,
) -> PlanOutput {
    let mut read_set = vec![(keep.id, kv), (drop.id, dv)];
    let mut writes = Vec::new();
    if let ClaimItem::Resource(rid) = keep.item {
        let Some((r, rv)) = resource(snap, rid) else {
            return refused("the resource is gone");
        };
        let mut r = release_expired(r.clone(), now);
        let pair = take_hold(&mut r, keep.id) + take_hold(&mut r, drop.id);
        if pair < keep.units {
            return refused("the pair holds fewer units than the kept lease");
        }
        r.available += pair - keep.units;
        r.holds.push(Hold {
            incident: keep.id,
            units: keep.units,
            expires_at_ms: keep.expires_at_ms,
        });
        read_set.push((rid, rv));
        writes.push(Write::PutResource(r));
    }
    let mut kept = keep.clone();
    kept.reconciling_with = None;
    kept.updated_at_ms = now;
    kept.requested_at_ms = requested_at;
    writes.push(Write::PutLease(kept.clone()));
    writes.push(Write::DeleteLease(drop.id));
    PlanOutput {
        read_set,
        writes,
        result: OpResult::Claimed(kept),
    }
}

/// Give a lease up. Its units go back to the resource; a lease in
/// `Reconciling` gives the item to the other claimant, which the answer
/// names (`Released(Some(..))`).
pub fn release(snap: &Snapshot, req: &Request, now: u64) -> PlanOutput {
    let Op::ReleaseLease { lease: id } = &req.op else {
        return refused("not a release");
    };
    let Some((l, lv)) = lease(snap, id) else {
        return refused("unknown lease");
    };
    if l.client != req.id.client {
        return refused("only the holder may release a lease");
    }
    if !live(l, now) {
        return refused("the lease has ended");
    }
    if let Some(other) = partner(snap, l, now) {
        let mut out = end_pair(snap, other, (l, lv), now, req.sent_at_ms);
        if let OpResult::Claimed(kept) = out.result {
            out.result = OpResult::Released(Some(kept));
        }
        return out;
    }
    let mut read_set = vec![(l.id, lv)];
    let mut writes = Vec::new();
    if let ClaimItem::Resource(rid) = l.item
        && let Some((r, rv)) = resource(snap, rid)
    {
        let mut r = release_expired(r.clone(), now);
        r.available += take_hold(&mut r, l.id);
        read_set.push((rid, rv));
        writes.push(Write::PutResource(r));
    }
    writes.push(Write::DeleteLease(l.id));
    PlanOutput {
        read_set,
        writes,
        result: OpResult::Released(None),
    }
}

/// The item's owner picks which lease of a pair in `Reconciling` keeps the
/// item. Refused once the pair has ended (released, resolved or expired).
pub fn resolve(snap: &Snapshot, req: &Request, now: u64) -> PlanOutput {
    let Op::ResolveReconciling { keep, drop } = &req.op else {
        return refused("not a resolution");
    };
    let Some(k) = lease(snap, keep) else {
        return refused("unknown lease to keep");
    };
    let Some(d) = lease(snap, drop) else {
        return refused("unknown lease to drop");
    };
    if req.id.client != k.0.owner {
        return refused("only the item's owner may resolve");
    }
    if partner(snap, k.0, now).map(|(o, _)| o.id) != Some(*drop) {
        return refused("those leases are not in Reconciling with each other");
    }
    end_pair(snap, k, d, now, req.sent_at_ms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{ClientId, ReqId, ResourceKind, ZoneId};

    fn rid(user: u32, seq: u64) -> ReqId {
        ReqId {
            client: ClientId {
                machine: 1,
                process: 1,
                user,
            },
            incarnation: 1,
            seq,
        }
    }

    fn snap_with(capacity: u32) -> (Snapshot, ResourceId) {
        let id = rid(10, 1);
        let r = ResourceOffer {
            id,
            owner: id.client,
            kind: ResourceKind::Medic,
            capacity,
            available: capacity,
            zone: ZoneId(0),
            expires_at_ms: 1_000_000,
            holds: Vec::new(),
        };
        let mut s = Snapshot::default();
        s.resources.insert(id, (r, Version(1)));
        (s, id)
    }

    fn claim_req(id: ReqId, resource: ResourceId, units: u32, seen: Option<Version>) -> Request {
        Request {
            id,
            sent_at_ms: 100,
            op: Op::ClaimResource {
                resource,
                units,
                lease_ms: 60_000,
                seen_version: seen,
            },
        }
    }

    #[test]
    fn a_granted_claim_is_a_hold_on_its_resource() {
        let (s, r) = snap_with(5);
        let out = claim(&s, &claim_req(rid(20, 1), r, 2, None), 100);
        let OpResult::Claimed(l) = &out.result else {
            panic!("{:?}", out.result)
        };
        assert_eq!(out.read_set, vec![(r, Version(1))]);
        let Write::PutResource(res) = &out.writes[0] else {
            panic!("the resource is written first")
        };
        assert_eq!(res.available, 3);
        assert_eq!(res.holds[0].incident, l.id);
        assert_eq!(res.holds[0].expires_at_ms, l.expires_at_ms);
        assert_eq!(l.expires_at_ms, 60_100);
    }

    #[test]
    fn a_lease_never_outlives_its_resource() {
        let (s, r) = snap_with(5);
        let mut req = claim_req(rid(20, 1), r, 1, None);
        req.op = Op::ClaimResource {
            resource: r,
            units: 1,
            lease_ms: u64::MAX,
            seen_version: None,
        };
        let OpResult::Claimed(l) = claim(&s, &req, 100).result else {
            panic!()
        };
        assert_eq!(l.expires_at_ms, 1_000_000);
    }

    #[test]
    fn an_online_claim_is_refused_when_the_units_are_taken() {
        let (s, r) = snap_with(1);
        let out = claim(&s, &claim_req(rid(20, 1), r, 2, None), 100);
        assert!(matches!(out.result, OpResult::Refused(_)));
        assert!(out.writes.is_empty());
    }
}
