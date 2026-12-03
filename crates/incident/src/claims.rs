//! Phase 2 leases and reservations (design log DL-078).
//!
//! A client claims units of a resource for a lease. The invariant
//!
//! ```text
//! capacity == available + Σ holds.units + Σ active leases.units
//! ```
//!
//! always holds, so a unit is never given out twice. All functions here are
//! pure: they read the snapshot and the request and return a [`PlanOutput`].
//! They never touch state directly; the coordinator applies the writes.
//!
//! ## Conflict policy
//!
//! - **Online claim** (`seen_version == None`): the units are either free
//!   now or the claim is refused. First-committed wins.
//! - **Speculative claim** (`seen_version == Some(v)`): the client saw the
//!   resource at version `v` while offline. If the units are still free, it
//!   commits as a normal lease. If they are not, the claim still commits and
//!   is marked `reconciling_with` the lease that holds the overlap. Both
//!   leases are kept until one is released, expires, or the resource owner
//!   picks a winner with `ResolveReconciling`.

use proto::{Lease, Op, OpResult, PlanOutput, Request, ResourceOffer, Write};

/// Units free at time `now`.
///
/// `r.available` already tracks planner-driven holds (capacity minus the
/// active holds). We then account for leases, which the planner does not:
/// subtract active leases (counting a reconciling pair only once, since
/// both sides cover the same units), and add back expired holds and
/// expired leases that have not yet been released by a write.
pub fn units_free(r: &ResourceOffer, leases_on_r: &[&Lease], now: u64) -> u32 {
    let expired_holds: u32 = r
        .holds
        .iter()
        .filter(|h| h.expires_at_ms <= now)
        .map(|h| h.units)
        .sum();
    let (mut active_leases, mut expired_leases) = (0u32, 0u32);
    for l in leases_on_r {
        if l.expires_at_ms <= now {
            expired_leases = expired_leases.saturating_add(l.units);
            continue;
        }
        // A reconciling pair covers the same units twice; count the smaller id.
        if let Some(other) = l.reconciling_with && other < l.id {
            continue;
        }
        active_leases = active_leases.saturating_add(l.units);
    }
    r.available
        .saturating_add(expired_holds)
        .saturating_add(expired_leases)
        .saturating_sub(active_leases)
}

/// All active leases on one resource.
fn leases_on<'a>(
    snap: &'a proto::Snapshot,
    resource: proto::ResourceId,
) -> Vec<&'a Lease> {
    snap.leases
        .values()
        .filter(|l| l.resource == resource)
        .collect()
}

fn refused(why: &str) -> PlanOutput {
    PlanOutput {
        read_set: Vec::new(),
        writes: Vec::new(),
        result: OpResult::Refused(why.into()),
    }
}

/// Picks the first active lease that overlaps the units we would hand out.
/// Used by a speculative claim to decide whether to reconcile with someone.
fn pick_overlap<'a>(leases: &[&'a Lease], now: u64) -> Option<&'a Lease> {
    leases
        .iter()
        .copied()
        .find(|l| l.expires_at_ms > now && l.reconciling_with.is_none())
}

/// Claim units of a resource for a lease. Routed from `planner::plan`.
pub fn claim_resource(
    snap: &proto::Snapshot,
    req: &Request,
    now: u64,
) -> PlanOutput {
    let Op::ClaimResource {
        resource,
        units,
        lease_ms,
        seen_version,
    } = &req.op
    else {
        return refused("not a claim");
    };
    if *units == 0 || *lease_ms == 0 {
        return refused("units and lease must be positive");
    }
    let Some((r, v)) = snap.resources.get(resource) else {
        return refused("unknown resource");
    };
    let leases = leases_on(snap, *resource);
    let free = units_free(r, &leases, now);

    let my_lease = Lease {
        id: req.id,
        resource: *resource,
        client: req.id.client,
        units: *units,
        expires_at_ms: now.saturating_add(*lease_ms),
        seen_version: *seen_version,
        reconciling_with: None,
    };

    // Online claim: must fit now or be refused. First-committed wins.
    if seen_version.is_none() {
        if free < *units {
            return refused("units not available");
        }
        return PlanOutput {
            read_set: vec![(*resource, *v)],
            writes: vec![Write::PutLease(my_lease.clone())],
            result: OpResult::Claimed(my_lease),
        };
    }

    // Speculative claim: commit either way. If the units do not fit, mark
    // both leases reconciling with each other.
    if free >= *units {
        return PlanOutput {
            read_set: vec![(*resource, *v)],
            writes: vec![Write::PutLease(my_lease.clone())],
            result: OpResult::Claimed(my_lease),
        };
    }
    let Some(other) = pick_overlap(&leases, now) else {
        // Nothing to reconcile with (all overlaps already reconciling): refuse.
        return refused("units not available");
    };
    let mut mine = my_lease.clone();
    mine.reconciling_with = Some(other.id);
    let mut their = other.clone();
    their.reconciling_with = Some(req.id);
    PlanOutput {
        read_set: vec![(*resource, *v)],
        writes: vec![Write::PutLease(mine.clone()), Write::PutLease(their)],
        result: OpResult::Reconciling(mine),
    }
}

/// Extend an existing lease. Only the holder can renew.
pub fn renew_lease(snap: &proto::Snapshot, req: &Request, now: u64) -> PlanOutput {
    let Op::RenewLease { lease, extend_ms } = &req.op else {
        return refused("not a renew");
    };
    let Some(l) = snap.leases.get(lease) else {
        return refused("unknown lease");
    };
    if l.client != req.id.client {
        return refused("only the holder may renew");
    }
    if l.expires_at_ms <= now {
        return refused("lease already expired");
    }
    let mut extended = l.clone();
    extended.expires_at_ms = extended.expires_at_ms.saturating_add(*extend_ms);
    PlanOutput {
        read_set: Vec::new(),
        writes: vec![Write::PutLease(extended.clone())],
        result: OpResult::Claimed(extended),
    }
}

/// Release a lease. Units return to the resource by the state machine.
pub fn release_lease(snap: &proto::Snapshot, req: &Request) -> PlanOutput {
    let Op::ReleaseLease { lease } = &req.op else {
        return refused("not a release");
    };
    let Some(l) = snap.leases.get(lease) else {
        return refused("unknown lease");
    };
    if l.client != req.id.client {
        return refused("only the holder may release");
    }
    PlanOutput {
        read_set: Vec::new(),
        writes: vec![Write::DeleteLease(*lease)],
        result: OpResult::Accepted,
    }
}

/// Resolve a reconciling pair. The resource owner picks which lease keeps
/// the units; the other is dropped. The kept lease loses its reconciling
/// flag and continues until it expires or is released.
pub fn resolve_reconciling(snap: &proto::Snapshot, req: &Request) -> PlanOutput {
    let Op::ResolveReconciling { keep, drop } = &req.op else {
        return refused("not a resolve");
    };
    let Some(k) = snap.leases.get(keep) else {
        return refused("unknown keep");
    };
    let Some(d) = snap.leases.get(drop) else {
        return refused("unknown drop");
    };
    if k.resource != d.resource {
        return refused("leases are on different resources");
    }
    let Some((r, _)) = snap.resources.get(&k.resource) else {
        return refused("resource gone");
    };
    if req.id.client != r.owner {
        return refused("only the resource owner may resolve");
    }
    if k.reconciling_with != Some(*drop) || d.reconciling_with != Some(*keep) {
        return refused("those leases are not reconciling with each other");
    }
    let mut cleared = k.clone();
    cleared.reconciling_with = None;
    PlanOutput {
        read_set: Vec::new(),
        writes: vec![Write::PutLease(cleared), Write::DeleteLease(*drop)],
        result: OpResult::Accepted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{
        ClientId, Hold, ReqId, ResourceKind, Snapshot, Version, ZoneId,
    };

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

    fn resource(id: ReqId, capacity: u32, available: u32, expires_ms: u64) -> ResourceOffer {
        ResourceOffer {
            id,
            owner: id.client,
            kind: ResourceKind::Medic,
            capacity,
            available,
            zone: ZoneId(0),
            expires_at_ms: expires_ms,
            holds: Vec::new(),
        }
    }

    fn snap_with(r: ResourceOffer) -> Snapshot {
        let mut s = Snapshot::default();
        let id = r.id;
        s.resources.insert(id, (r, Version(1)));
        s
    }

    fn req(id: ReqId, at: u64, op: Op) -> Request {
        Request {
            id,
            sent_at_ms: at,
            op,
        }
    }

    #[test]
    fn units_free_counts_expired_holds_and_leases() {
        let mut r = resource(rid(10, 1), 5, 0, 1_000_000);
        r.holds.push(Hold {
            incident: rid(99, 1),
            units: 3,
            expires_at_ms: 1_000,
        });
        let now_before = 500;
        let now_after = 2_000;
        assert_eq!(units_free(&r, &[], now_before), 0);
        assert_eq!(units_free(&r, &[], now_after), 3);
    }

    #[test]
    fn online_claim_takes_units() {
        let r = resource(rid(10, 1), 5, 5, 1_000_000);
        let snap = snap_with(r.clone());
        let op = Op::ClaimResource {
            resource: r.id,
            units: 2,
            lease_ms: 60_000,
            seen_version: None,
        };
        let out = claim_resource(&snap, &req(rid(20, 1), 100, op), 100);
        match out.result {
            OpResult::Claimed(l) => assert_eq!(l.units, 2),
            _ => panic!("expected Claimed, got {:?}", out.result),
        }
    }

    #[test]
    fn online_claim_refused_when_no_units() {
        let r = resource(rid(10, 1), 5, 0, 1_000_000);
        let snap = snap_with(r.clone());
        let op = Op::ClaimResource {
            resource: r.id,
            units: 2,
            lease_ms: 60_000,
            seen_version: None,
        };
        let out = claim_resource(&snap, &req(rid(20, 1), 100, op), 100);
        assert!(matches!(out.result, OpResult::Refused(_)));
    }

    #[test]
    fn speculative_claim_overlaps_goes_reconciling() {
        // Someone already holds the lease we overlap with.
        let r = resource(rid(10, 1), 5, 0, 1_000_000);
        let other = Lease {
            id: rid(30, 1),
            resource: r.id,
            client: rid(30, 1).client,
            units: 5,
            expires_at_ms: 1_000_000,
            seen_version: None,
            reconciling_with: None,
        };
        let mut snap = snap_with(r.clone());
        snap.leases.insert(other.id, other.clone());
        let op = Op::ClaimResource {
            resource: r.id,
            units: 3,
            lease_ms: 60_000,
            seen_version: Some(Version(1)),
        };
        let out = claim_resource(&snap, &req(rid(40, 1), 100, op), 100);
        match out.result {
            OpResult::Reconciling(l) => {
                assert_eq!(l.reconciling_with, Some(other.id));
                assert_eq!(out.writes.len(), 2);
            }
            _ => panic!("expected Reconciling, got {:?}", out.result),
        }
    }

    #[test]
    fn renew_only_by_holder() {
        let r = resource(rid(10, 1), 5, 3, 1_000_000);
        let mine = Lease {
            id: rid(50, 1),
            resource: r.id,
            client: rid(50, 1).client,
            units: 2,
            expires_at_ms: 100_000,
            seen_version: None,
            reconciling_with: None,
        };
        let mut snap = snap_with(r);
        snap.leases.insert(mine.id, mine.clone());

        // Stranger: refused.
        let op = Op::RenewLease {
            lease: mine.id,
            extend_ms: 60_000,
        };
        let out = renew_lease(&snap, &req(rid(99, 1), 10, op.clone()), 10);
        assert!(matches!(out.result, OpResult::Refused(_)));

        // Holder: Claimed.
        let out = renew_lease(&snap, &req(mine.id, 10, op), 10);
        match out.result {
            OpResult::Claimed(l) => assert_eq!(l.expires_at_ms, 160_000),
            _ => panic!("expected Claimed"),
        }
    }

    #[test]
    fn release_by_holder_writes_delete() {
        let r = resource(rid(10, 1), 5, 3, 1_000_000);
        let mine = Lease {
            id: rid(50, 1),
            resource: r.id,
            client: rid(50, 1).client,
            units: 2,
            expires_at_ms: 100_000,
            seen_version: None,
            reconciling_with: None,
        };
        let mut snap = snap_with(r);
        snap.leases.insert(mine.id, mine.clone());
        let op = Op::ReleaseLease { lease: mine.id };
        let out = release_lease(&snap, &req(mine.id, 10, op));
        assert!(matches!(out.result, OpResult::Accepted));
        assert_eq!(out.writes, vec![Write::DeleteLease(mine.id)]);
    }

    #[test]
    fn resolve_keeps_one_drops_other() {
        let r = resource(rid(10, 1), 5, 0, 1_000_000);
        let keep = Lease {
            id: rid(60, 1),
            resource: r.id,
            client: rid(60, 1).client,
            units: 3,
            expires_at_ms: 100_000,
            seen_version: None,
            reconciling_with: Some(rid(70, 1)),
        };
        let drop = Lease {
            id: rid(70, 1),
            resource: r.id,
            client: rid(70, 1).client,
            units: 3,
            expires_at_ms: 100_000,
            seen_version: None,
            reconciling_with: Some(rid(60, 1)),
        };
        let mut snap = snap_with(r.clone());
        snap.leases.insert(keep.id, keep.clone());
        snap.leases.insert(drop.id, drop.clone());
        let op = Op::ResolveReconciling {
            keep: keep.id,
            drop: drop.id,
        };
        // Only the resource owner may resolve. r.owner == rid(10, 1).client.
        let req_owner = ReqId {
            client: r.owner,
            incarnation: 1,
            seq: 99,
        };
        let out = resolve_reconciling(&snap, &req(req_owner, 10, op));
        assert!(matches!(out.result, OpResult::Accepted));
        assert_eq!(out.writes.len(), 2);
    }
}
