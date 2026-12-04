//! Phase 2, workstream D: two claims under every ordering (design log
//! DL-089, DL-090), against a stand-in for the coordinator that commits a
//! plan only if what it read is still current (invariant I3), and plans a
//! stale one again, as the executor does.
//!
//! The policy:
//! - Both online: the first committed claim wins, the second is refused.
//! - One delayed: the same, decided by commit order. A claim planned before
//!   the other committed is stale, and planned again.
//! - One offline: its speculative claim is granted if the item is still
//!   free, even if it changed; if a lease holds it, both leases move into
//!   `Reconciling`, each naming the other.
//! - Both offline: the first to arrive is granted, the second makes the pair.
//!
//! Done when no interleaving over-commits a resource, and every conflict not
//! resolved automatically ends visible in `Reconciling`.

use incident::{IncidentPlanner, State, claims};
use proto::{
    Category, ClaimItem, ClientId, Entry, EntryKind, IncidentId, Lease, LeaseId, NodeId, Op,
    OpResult, Planner, Query, ReqId, Request, ResourceId, ResourceKind, Seq, Severity, Snapshot,
    StateMachine, Version, Write, ZoneId,
};
use std::collections::BTreeMap;
use std::sync::Arc;

const T0: u64 = 1_000_000;
const LEASE: u64 = 60_000;

fn cid(user: u32) -> ClientId {
    ClientId {
        machine: 1,
        process: 1,
        user,
    }
}

fn rid(user: u32, seq: u64) -> ReqId {
    ReqId {
        client: cid(user),
        incarnation: 1,
        seq,
    }
}

fn req(id: ReqId, at: u64, op: Op) -> Request {
    Request {
        id,
        sent_at_ms: at,
        op,
    }
}

fn claim(resource: ResourceId, units: u32, seen: Option<Version>) -> Op {
    Op::ClaimResource {
        resource,
        units,
        lease_ms: LEASE,
        seen_version: seen,
    }
}

fn task(incident: IncidentId, seen: Option<Version>) -> Op {
    Op::ClaimTask {
        incident,
        lease_ms: LEASE,
        seen_version: seen,
    }
}

/// The ids a committed write versions, as the coordinator counts them
/// (`replication::core::versioned_ids`).
fn versioned(w: &Write) -> Option<ReqId> {
    match w {
        Write::PutResource(r) => Some(r.id),
        Write::PutIncident(i) => Some(i.id),
        Write::PutLease(l) => Some(l.id),
        Write::DeleteLease(id) => Some(*id),
        Write::PutAssignment(_) | Write::Presence(_) => None,
    }
}

/// One replica plus the coordinator's version check.
struct Cloud {
    planner: IncidentPlanner,
    state: State,
    seq: u64,
    versions: BTreeMap<ReqId, Version>,
}

impl Cloud {
    fn new() -> Cloud {
        Cloud {
            planner: IncidentPlanner::new(30, 50),
            state: State::new(),
            seq: 0,
            versions: BTreeMap::new(),
        }
    }

    fn snap(&self) -> Arc<Snapshot> {
        self.state.snapshot()
    }

    fn plan(&self, snap: &Snapshot, r: &Request) -> proto::PlanOutput {
        self.planner.plan(snap, r)
    }

    /// Commits a plan if everything it read is current; `None` if stale.
    fn commit(&mut self, r: &Request, out: &proto::PlanOutput) -> Option<OpResult> {
        let stale = out
            .read_set
            .iter()
            .any(|(id, v)| self.versions.get(id).copied().unwrap_or(Version(0)) != *v);
        if stale {
            return None;
        }
        self.seq += 1;
        for id in out.writes.iter().filter_map(versioned) {
            self.versions.insert(id, Version(self.seq));
        }
        self.state.apply(&Entry {
            seq: Seq(self.seq),
            epoch: proto::Epoch(1),
            kind: EntryKind::Result {
                req: r.id,
                executor: NodeId(1),
                writes: out.writes.clone(),
                result: out.result.clone(),
            },
        });
        Some(out.result.clone())
    }

    /// Plans against the current state and commits, planning again while
    /// stale (it cannot be here: nothing else commits in between).
    fn submit(&mut self, r: &Request) -> OpResult {
        let out = self.plan(&self.snap(), r);
        self.commit(r, &out)
            .expect("planned against the current state")
    }

    /// A plan made earlier against `old`, committed now; planned again
    /// against the current state if stale, as the executor does.
    fn submit_late(&mut self, old: &Snapshot, r: &Request) -> (OpResult, bool) {
        let out = self.plan(old, r);
        match self.commit(r, &out) {
            Some(res) => (res, false),
            None => (self.submit(r), true),
        }
    }

    fn version(&self, id: ReqId) -> Version {
        self.versions.get(&id).copied().unwrap_or(Version(0))
    }

    fn query(&self, at: u64, q: Query) -> OpResult {
        self.state
            .query(&req(rid(999, self.seq + 1), at, Op::Query(q)))
    }

    fn lease(&self, id: LeaseId, at: u64) -> Option<Lease> {
        match self.query(at, Query::Lease(id)) {
            OpResult::Lease(l) => l,
            other => panic!("{other:?}"),
        }
    }

    fn claims(&self, item: ClaimItem, at: u64) -> Vec<Lease> {
        match self.query(at, Query::Claims(item)) {
            OpResult::Leases(v) => v,
            other => panic!("{other:?}"),
        }
    }

    fn resource(&self, id: ResourceId) -> proto::ResourceOffer {
        self.snap().resources[&id].0.clone()
    }

    fn offer(&mut self, user: u32, capacity: u32) -> ResourceId {
        let id = rid(user, 1);
        let r = req(
            id,
            T0,
            Op::OfferResource {
                kind: ResourceKind::Generator,
                capacity,
                zone: ZoneId(0),
                lease_ms: 10_000_000,
            },
        );
        assert_eq!(self.submit(&r), OpResult::Accepted);
        id
    }

    /// An open incident no resource can serve (no generator is offered for
    /// medical help... and none at all), so it stays open: a task to claim.
    fn incident(&mut self, user: u32) -> IncidentId {
        let id = rid(user, 1);
        let r = req(
            id,
            T0,
            Op::ReportIncident {
                category: Category::MedicalAssistance,
                zone: ZoneId(3),
                severity: Severity(3),
                ttl_ms: 10_000_000,
                attachment: None,
            },
        );
        self.submit(&r);
        assert!(self.snap().incidents.contains_key(&id), "still open");
        id
    }

    /// Commits enough requests stamped `at` that the committed clients'
    /// clock reaches it.
    fn advance(&mut self, at: u64) {
        for k in 0..incident::state::CLOCK_WINDOW as u64 {
            let n = self.seq;
            self.submit(&req(
                rid(70, n + k),
                at,
                Op::ReportIncident {
                    category: Category::BlockedRoad,
                    zone: ZoneId(9),
                    severity: Severity(1),
                    ttl_ms: 1_000_000_000,
                    attachment: None,
                },
            ));
        }
    }

    /// No unit is given twice: `capacity == available + Σ holds`, every
    /// live lease outside a pair is backed by a hold of its units, and a
    /// pair by a hold of what its larger claim needs.
    fn check(&self, now: u64) {
        let snap = self.snap();
        for (r, _) in snap.resources.values() {
            let held: u32 = r.holds.iter().map(|h| h.units).sum();
            assert_eq!(r.capacity, r.available + held, "{r:?}");
            let hold = |id: LeaseId| {
                r.holds
                    .iter()
                    .filter(|h| h.incident == id && h.expires_at_ms > now)
                    .map(|h| h.units)
                    .sum::<u32>()
            };
            for (l, _) in claims::leases_on(&snap, ClaimItem::Resource(r.id), now) {
                match claims::partner(&snap, l, now) {
                    None => assert_eq!(hold(l.id), l.units, "{l:?} in {r:?}"),
                    Some((o, _)) => assert_eq!(
                        hold(l.id) + hold(o.id),
                        l.units.max(o.units),
                        "pair {l:?} / {o:?} in {r:?}"
                    ),
                }
            }
        }
        let mut tasks: BTreeMap<ClaimItem, Vec<&Lease>> = BTreeMap::new();
        for (l, _) in snap.leases.values() {
            if claims::live(l, now) && matches!(l.item, ClaimItem::Task(_)) {
                tasks.entry(l.item).or_default().push(l);
            }
        }
        for (item, ls) in tasks {
            let unpaired = ls
                .iter()
                .filter(|l| claims::partner(&snap, l, now).is_none())
                .count();
            assert!(
                ls.len() == 1 || (ls.len() == 2 && unpaired == 0),
                "{item:?} has {} live leases, {unpaired} unpaired",
                ls.len()
            );
        }
    }
}

fn claimed(r: &OpResult) -> &Lease {
    match r {
        OpResult::Claimed(l) => l,
        other => panic!("expected Claimed, got {other:?}"),
    }
}

fn reconciling(r: &OpResult) -> &Lease {
    match r {
        OpResult::Reconciling(l) => l,
        other => panic!("expected Reconciling, got {other:?}"),
    }
}

fn is_refused(r: &OpResult) -> bool {
    matches!(r, OpResult::Refused(_))
}

// ---- both online ---------------------------------------------------------

#[test]
fn both_online_first_wins_second_refused() {
    let mut c = Cloud::new();
    let res = c.offer(10, 3);
    let a = c.submit(&req(rid(20, 1), T0 + 100, claim(res, 3, None)));
    assert_eq!(claimed(&a).units, 3);
    let b = c.submit(&req(rid(21, 1), T0 + 200, claim(res, 1, None)));
    assert!(is_refused(&b), "{b:?}");
    assert_eq!(c.resource(res).available, 0);
    c.check(T0 + 300);
}

#[test]
fn two_online_claims_planned_together_cannot_both_commit() {
    // Both planned against the same state, each seeing all 3 units free.
    let mut c = Cloud::new();
    let res = c.offer(10, 3);
    let snap = c.snap();
    let (a, b) = (
        req(rid(20, 1), T0 + 100, claim(res, 2, None)),
        req(rid(21, 1), T0 + 100, claim(res, 2, None)),
    );
    let (pa, pb) = (c.plan(&snap, &a), c.plan(&snap, &b));
    assert!(matches!(pa.result, OpResult::Claimed(_)));
    assert!(matches!(pb.result, OpResult::Claimed(_)));
    assert!(c.commit(&a, &pa).is_some());
    assert!(c.commit(&b, &pb).is_none(), "stale: the resource changed");
    // Planned again, it sees one unit left.
    assert!(is_refused(&c.submit(&b)));
    c.check(T0 + 200);
}

// ---- one delayed ---------------------------------------------------------

#[test]
fn a_delayed_claim_is_planned_again_and_refused() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    let early = c.snap();
    c.submit(&req(rid(20, 1), T0 + 100, claim(res, 1, None)));
    let (b, replanned) = c.submit_late(&early, &req(rid(21, 1), T0 + 50, claim(res, 1, None)));
    assert!(replanned);
    assert!(is_refused(&b));
    c.check(T0 + 200);
}

// ---- one offline (speculative) -------------------------------------------

#[test]
fn a_speculative_claim_on_a_free_resource_is_granted_even_if_it_changed() {
    let mut c = Cloud::new();
    let res = c.offer(10, 5);
    let seen = c.version(res);
    // The resource changes while the client is away...
    c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, None)));
    assert_ne!(c.version(res), seen);
    // ...but still has the units: reconciled automatically.
    let r = c.submit(&req(rid(30, 1), T0 + 200, claim(res, 3, Some(seen))));
    let l = claimed(&r);
    assert!(l.speculative() && l.reconciling_with.is_none());
    assert_eq!(c.resource(res).available, 0);
    c.check(T0 + 300);
}

#[test]
fn a_speculative_claim_on_a_taken_resource_moves_both_into_reconciling() {
    let mut c = Cloud::new();
    let res = c.offer(10, 3);
    let seen = c.version(res);
    let online = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, None)))).clone();
    let r = c.submit(&req(rid(30, 1), T0 + 200, claim(res, 3, Some(seen))));
    let spec = reconciling(&r).clone();
    assert_eq!(spec.reconciling_with, Some(online.id));
    // Visible to queries, with both claimants.
    let both = c.claims(ClaimItem::Resource(res), T0 + 300);
    assert_eq!(both.len(), 2);
    assert_eq!(
        c.lease(online.id, T0 + 300).unwrap().reconciling_with,
        Some(spec.id)
    );
    // Units are not given twice: the pair holds 3 (the larger claim), not 5.
    let r = c.resource(res);
    assert_eq!(r.available, 0);
    assert_eq!(r.holds.iter().map(|h| h.units).sum::<u32>(), 3);
    // The later lease never outlives the earlier one.
    assert!(spec.expires_at_ms <= online.expires_at_ms);
    c.check(T0 + 300);
}

#[test]
fn a_speculative_claim_on_units_held_by_assignments_is_refused() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    let seen = c.version(res);
    // A power outage takes the generator: an assignment, not a lease.
    c.submit(&req(
        rid(40, 1),
        T0 + 100,
        Op::ReportIncident {
            category: Category::PowerOutage,
            zone: ZoneId(0),
            severity: Severity(5),
            ttl_ms: 600_000,
            attachment: None,
        },
    ));
    assert_eq!(c.resource(res).available, 0);
    let r = c.submit(&req(rid(30, 1), T0 + 200, claim(res, 1, Some(seen))));
    assert!(is_refused(&r), "{r:?}");
    c.check(T0 + 300);
}

// ---- both offline --------------------------------------------------------

#[test]
fn both_speculative_the_first_is_granted_the_second_makes_the_pair() {
    let mut c = Cloud::new();
    let res = c.offer(10, 2);
    let seen = c.version(res);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, Some(seen))))).clone();
    let b = reconciling(&c.submit(&req(rid(21, 1), T0 + 200, claim(res, 1, Some(seen))))).clone();
    assert_eq!(b.reconciling_with, Some(a.id));
    assert_eq!(
        c.lease(a.id, T0 + 300).unwrap().reconciling_with,
        Some(b.id)
    );
    // A third claimant cannot join the pair.
    let third = c.submit(&req(rid(22, 1), T0 + 300, claim(res, 1, Some(seen))));
    assert!(is_refused(&third));
    c.check(T0 + 400);
}

// ---- leaving Reconciling ---------------------------------------------------

fn pair(c: &mut Cloud, online_units: u32, spec_units: u32) -> (ResourceId, Lease, Lease) {
    let res = c.offer(10, 4);
    let seen = c.version(res);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, online_units, None)))).clone();
    let r = c.submit(&req(
        rid(30, 1),
        T0 + 200,
        claim(res, spec_units, Some(seen)),
    ));
    (res, a, reconciling(&r).clone())
}

#[test]
fn the_owner_resolves_for_the_speculative_claim() {
    let mut c = Cloud::new();
    // 4 units: 3 online, then a speculative claim of 4 (1 more than free + 3).
    let (res, a, b) = pair(&mut c, 3, 4);
    assert_eq!(c.resource(res).available, 0);
    // Only the owner may decide.
    let stranger = req(
        rid(30, 2),
        T0 + 300,
        Op::ResolveReconciling {
            keep: b.id,
            drop: a.id,
        },
    );
    assert!(is_refused(&c.submit(&stranger)));
    let owner = req(
        rid(10, 2),
        T0 + 300,
        Op::ResolveReconciling {
            keep: b.id,
            drop: a.id,
        },
    );
    let kept = claimed(&c.submit(&owner)).clone();
    assert_eq!((kept.id, kept.reconciling_with), (b.id, None));
    assert!(c.lease(a.id, T0 + 400).is_none(), "the other lease ended");
    let r = c.resource(res);
    assert_eq!(r.holds.len(), 1);
    assert_eq!((r.holds[0].incident, r.holds[0].units), (b.id, 4));
    // Resolving again is refused: the pair has ended.
    assert!(is_refused(&c.submit(&req(
        rid(10, 3),
        T0 + 500,
        Op::ResolveReconciling {
            keep: b.id,
            drop: a.id
        }
    ))));
    c.check(T0 + 500);
}

#[test]
fn the_owner_resolves_for_the_first_claim_and_units_come_back() {
    let mut c = Cloud::new();
    let (res, a, b) = pair(&mut c, 2, 3);
    // 2 held by a, 1 more for b's larger claim.
    assert_eq!(c.resource(res).available, 1);
    let owner = req(
        rid(10, 2),
        T0 + 300,
        Op::ResolveReconciling {
            keep: a.id,
            drop: b.id,
        },
    );
    claimed(&c.submit(&owner));
    assert_eq!(c.resource(res).available, 2);
    assert!(c.lease(b.id, T0 + 400).is_none());
    c.check(T0 + 400);
}

#[test]
fn releasing_one_side_of_a_pair_gives_the_item_to_the_other() {
    let mut c = Cloud::new();
    let (res, a, b) = pair(&mut c, 2, 3);
    let r = c.submit(&req(rid(20, 2), T0 + 300, Op::ReleaseLease { lease: a.id }));
    let OpResult::Released(Some(to)) = r else {
        panic!("{r:?}")
    };
    assert_eq!(
        (to.id, to.reconciling_with),
        (b.id, None),
        "the answer names b"
    );
    let b2 = c.lease(b.id, T0 + 400).unwrap();
    assert_eq!(b2.reconciling_with, None);
    let r = c.resource(res);
    assert_eq!((r.available, r.holds.len()), (1, 1));
    assert_eq!(r.holds[0].units, 3);
    c.check(T0 + 400);
}

#[test]
fn a_pair_ends_when_its_leases_expire_and_the_units_come_back() {
    let mut c = Cloud::new();
    let (res, a, b) = pair(&mut c, 2, 3);
    let after = a.expires_at_ms.max(b.expires_at_ms);
    // Plans, and queries about leases, judge expiry by the committed
    // clients' clock (DL-072): move it.
    c.advance(after);
    assert!(c.lease(a.id, after).is_none() && c.lease(b.id, after).is_none());
    assert!(c.claims(ClaimItem::Resource(res), after).is_empty());
    // The next claim, at that time, has all four units.
    let r = c.submit(&req(rid(50, 1), after, claim(res, 4, None)));
    assert_eq!(claimed(&r).units, 4);
    c.check(after);
}

#[test]
fn a_lease_in_reconciling_cannot_be_renewed() {
    let mut c = Cloud::new();
    let (_, a, b) = pair(&mut c, 2, 3);
    for (who, l) in [(20, &a), (30, &b)] {
        let r = c.submit(&req(
            rid(who, 9),
            T0 + 300,
            Op::RenewLease {
                lease: l.id,
                extend_ms: 60_000,
            },
        ));
        assert!(is_refused(&r), "{r:?}");
    }
}

// ---- renew and release -----------------------------------------------------

#[test]
fn renew_extends_the_lease_and_its_hold_only_for_the_holder() {
    let mut c = Cloud::new();
    let res = c.offer(10, 3);
    let l = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, None)))).clone();
    let renew = Op::RenewLease {
        lease: l.id,
        extend_ms: 30_000,
    };
    assert!(is_refused(&c.submit(&req(
        rid(21, 1),
        T0 + 200,
        renew.clone()
    ))));
    let l2 = claimed(&c.submit(&req(rid(20, 2), T0 + 200, renew))).clone();
    assert_eq!(l2.expires_at_ms, l.expires_at_ms + 30_000);
    let r = c.resource(res);
    assert_eq!(r.holds[0].expires_at_ms, l2.expires_at_ms);
    c.check(l.expires_at_ms + 1);
}

#[test]
fn release_gives_the_units_back_and_only_the_holder_may() {
    let mut c = Cloud::new();
    let res = c.offer(10, 3);
    let l = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, None)))).clone();
    let release = Op::ReleaseLease { lease: l.id };
    assert!(is_refused(&c.submit(&req(
        rid(21, 1),
        T0 + 200,
        release.clone()
    ))));
    assert_eq!(
        c.submit(&req(rid(20, 2), T0 + 200, release)),
        OpResult::Released(None)
    );
    assert_eq!(c.resource(res).available, 3);
    assert!(c.lease(l.id, T0 + 300).is_none());
    c.check(T0 + 300);
}

#[test]
fn a_release_and_a_resolution_planned_together_cannot_both_commit() {
    let mut c = Cloud::new();
    let (_, a, b) = pair(&mut c, 2, 3);
    let snap = c.snap();
    let rel = req(rid(20, 2), T0 + 300, Op::ReleaseLease { lease: a.id });
    let res = req(
        rid(10, 2),
        T0 + 300,
        Op::ResolveReconciling {
            keep: a.id,
            drop: b.id,
        },
    );
    let (p1, p2) = (c.plan(&snap, &rel), c.plan(&snap, &res));
    assert!(c.commit(&rel, &p1).is_some());
    assert!(c.commit(&res, &p2).is_none(), "the leases changed");
    assert!(is_refused(&c.submit(&res)), "the pair has ended");
    assert!(c.lease(b.id, T0 + 400).is_some(), "b kept the item");
    c.check(T0 + 400);
}

// ---- the planner and leases ------------------------------------------------

#[test]
fn the_planner_never_gives_leased_units_to_an_incident() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    c.submit(&req(rid(20, 1), T0 + 100, claim(res, 1, None)));
    let r = c.submit(&req(
        rid(40, 1),
        T0 + 200,
        Op::ReportIncident {
            category: Category::PowerOutage,
            zone: ZoneId(0),
            severity: Severity(5),
            ttl_ms: 600_000,
            attachment: None,
        },
    ));
    let OpResult::Planned(p) = r else {
        panic!("{r:?}")
    };
    assert!(p.assignments.is_empty(), "the only generator is leased");
    c.check(T0 + 300);
}

// ---- tasks -----------------------------------------------------------------

#[test]
fn task_claims_follow_the_same_policy() {
    let mut c = Cloud::new();
    let inc = c.incident(40);
    let seen = c.version(inc);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, task(inc, None)))).clone();
    // Online race: refused.
    assert!(is_refused(&c.submit(&req(
        rid(21, 1),
        T0 + 200,
        task(inc, None)
    ))));
    // Offline: Reconciling, with both claimants.
    let b = reconciling(&c.submit(&req(rid(30, 1), T0 + 300, task(inc, Some(seen))))).clone();
    assert_eq!(b.reconciling_with, Some(a.id));
    assert_eq!(c.claims(ClaimItem::Task(inc), T0 + 400).len(), 2);
    c.check(T0 + 400);
    // The incident's reporter decides.
    let r = c.submit(&req(
        rid(40, 2),
        T0 + 500,
        Op::ResolveReconciling {
            keep: b.id,
            drop: a.id,
        },
    ));
    assert_eq!(claimed(&r).id, b.id);
    assert_eq!(c.claims(ClaimItem::Task(inc), T0 + 600).len(), 1);
    c.check(T0 + 600);
}

#[test]
fn two_task_claims_planned_together_cannot_both_commit() {
    let mut c = Cloud::new();
    let inc = c.incident(40);
    let snap = c.snap();
    let (a, b) = (
        req(rid(20, 1), T0 + 100, task(inc, None)),
        req(rid(21, 1), T0 + 100, task(inc, None)),
    );
    let (pa, pb) = (c.plan(&snap, &a), c.plan(&snap, &b));
    assert!(c.commit(&a, &pa).is_some());
    assert!(c.commit(&b, &pb).is_none());
    assert!(is_refused(&c.submit(&b)));
    c.check(T0 + 200);
}

#[test]
fn a_task_can_be_claimed_only_while_its_incident_is_open() {
    let mut c = Cloud::new();
    let r = c.submit(&req(rid(20, 1), T0, task(rid(77, 1), None)));
    assert!(is_refused(&r));
}

// ---- every interleaving ------------------------------------------------------

/// A tiny deterministic generator, so the test needs no extra crate.
struct Lcg(u64);
impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[test]
fn no_interleaving_over_commits_a_resource_or_a_task() {
    for seed in 0..60 {
        let mut rng = Lcg(seed);
        let mut c = Cloud::new();
        let res = c.offer(10, 1 + rng.below(4) as u32);
        let inc = c.incident(11);
        // Snapshots clients saw earlier: offline caches and delayed plans.
        let mut seen: Vec<Arc<Snapshot>> = vec![c.snap()];
        let mut leases: Vec<(u32, LeaseId)> = Vec::new();
        let mut now = T0;
        for step in 0..120u64 {
            now += rng.below(4_000);
            let user = 20 + rng.below(6) as u32;
            let id = rid(user, 100 + step);
            let item_seen = |c: &Cloud, s: &Snapshot, id: ReqId| {
                s.resources
                    .get(&id)
                    .map(|(_, v)| *v)
                    .or_else(|| s.incidents.get(&id).map(|(_, v)| *v))
                    .unwrap_or(c.version(id))
            };
            let old = seen[rng.below(seen.len() as u64) as usize].clone();
            let speculative = rng.below(2) == 0;
            let op = match rng.below(6) {
                0 | 1 => claim(
                    res,
                    1 + rng.below(3) as u32,
                    speculative.then(|| item_seen(&c, &old, res)),
                ),
                2 => task(inc, speculative.then(|| item_seen(&c, &old, inc))),
                3 if !leases.is_empty() => {
                    let (holder, l) = leases[rng.below(leases.len() as u64) as usize];
                    let _ = holder;
                    Op::ReleaseLease { lease: l }
                }
                4 if !leases.is_empty() => {
                    let (_, l) = leases[rng.below(leases.len() as u64) as usize];
                    Op::RenewLease {
                        lease: l,
                        extend_ms: 1 + rng.below(20_000),
                    }
                }
                _ => {
                    let snap = c.snap();
                    match snap.leases.values().find_map(|(l, _)| {
                        claims::partner(&snap, l, now).map(|(o, _)| (l.clone(), o.id))
                    }) {
                        Some((l, o)) => Op::ResolveReconciling {
                            keep: if rng.below(2) == 0 { l.id } else { o },
                            drop: if rng.below(2) == 0 { o } else { l.id },
                        },
                        None => claim(res, 1, None),
                    }
                }
            };
            // Releases and renewals come from the holder; resolutions from
            // the owner (resource 10, incident 11) or anyone.
            let client = match &op {
                Op::ReleaseLease { lease } | Op::RenewLease { lease, .. } if rng.below(5) > 0 => {
                    lease.client
                }
                Op::ResolveReconciling { keep, .. } => {
                    match c.snap().leases.get(keep).map(|(l, _)| l.owner) {
                        Some(owner) if rng.below(4) > 0 => owner,
                        _ => cid(user),
                    }
                }
                _ => cid(user),
            };
            let r = req(
                ReqId {
                    client,
                    incarnation: 1,
                    seq: 100 + step,
                },
                now,
                op,
            );
            // Half are planned against an older snapshot, as a delayed
            // request is; the coordinator decides.
            let result = if rng.below(2) == 0 {
                c.submit_late(&old, &r).0
            } else {
                c.submit(&r)
            };
            if let OpResult::Claimed(l) | OpResult::Reconciling(l) = &result {
                leases.push((user, l.id));
            }
            let _ = id;
            c.check(now);
            if rng.below(3) == 0 {
                seen.push(c.snap());
            }
        }
    }
}

// ---- pruning ---------------------------------------------------------------

#[test]
fn ended_leases_are_pruned_and_never_written_back() {
    let mut c = Cloud::new();
    let res = c.offer(10, 2);
    let l = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 1, None)))).clone();
    // Commit entries far past the lease's expiry until a prune runs.
    let late = l.expires_at_ms + incident::state::PRUNE_SLACK_MS + 10_000;
    while !c.seq.is_multiple_of(incident::state::PRUNE_EVERY) {
        let n = c.seq;
        c.submit(&req(
            rid(60, n),
            late,
            Op::ReportIncident {
                category: Category::BlockedRoad,
                zone: ZoneId(9),
                severity: Severity(1),
                ttl_ms: 1_000_000_000,
                attachment: None,
            },
        ));
    }
    assert!(!c.snap().leases.contains_key(&l.id), "pruned");
    // A plan computed before the prune that writes the lease again is ignored.
    let mut stale = l.clone();
    stale.updated_at_ms = late;
    c.seq += 1;
    c.state.apply(&Entry {
        seq: Seq(c.seq),
        epoch: proto::Epoch(1),
        kind: EntryKind::Result {
            req: rid(20, 2),
            executor: NodeId(1),
            writes: vec![Write::PutLease(stale)],
            result: OpResult::Accepted,
        },
    });
    assert!(!c.snap().leases.contains_key(&l.id));
}

#[test]
fn queries_and_plans_agree_on_a_lease_while_the_committed_clock_lags() {
    // Nothing committed for ten minutes: the committed clock is still at T0,
    // and plans run at most 5 s past it (DL-072). The lease is timed from the
    // plan's time, and a query, asked by the wall clock, judges it at the
    // same kind of time: still live, as the planner sees it.
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    // Reports at T0 set the committed clock (an offer alone does not).
    c.advance(T0);
    let later = T0 + 600_000;
    let l = claimed(&c.submit(&req(rid(20, 1), later, claim(res, 1, None)))).clone();
    assert!(l.claimed_at_ms <= T0 + 5_000);
    assert!(
        c.lease(l.id, later + 1_000).is_some(),
        "live, as plans see it"
    );
    assert_eq!(c.claims(ClaimItem::Resource(res), later + 1_000).len(), 1);
}

#[test]
fn a_fast_client_clock_cannot_lengthen_a_lease() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    // Reports at T0 set the committed clock (an offer alone does not).
    c.advance(T0);
    let hour_ahead = T0 + 3_600_000;
    let l = claimed(&c.submit(&req(rid(20, 1), hour_ahead, claim(res, 1, None)))).clone();
    assert!(l.expires_at_ms <= T0 + 5_000 + LEASE, "{l:?}");
}

// ---- what a speculative claim may contest (review of DL-090) -------------

#[test]
fn a_speculative_claim_cannot_contest_a_lease_it_had_seen() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 1, None)))).clone();
    // B's version already shows A's lease: no conflict B did not know of.
    let seen = c.version(res);
    let r = c.submit(&req(rid(21, 1), T0 + 200, claim(res, 1, Some(seen))));
    assert!(is_refused(&r), "{r:?}");
    // A's lease is untouched and can still be renewed.
    assert_eq!(c.lease(a.id, T0 + 300).unwrap().reconciling_with, None);
    let renew = Op::RenewLease {
        lease: a.id,
        extend_ms: 1_000,
    };
    claimed(&c.submit(&req(rid(20, 2), T0 + 300, renew)));
    c.check(T0 + 300);
}

#[test]
fn a_user_never_contests_its_own_lease() {
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    let seen = c.version(res);
    c.submit(&req(rid(20, 1), T0 + 100, claim(res, 1, None)));
    let r = c.submit(&req(rid(20, 2), T0 + 200, claim(res, 1, Some(seen))));
    assert!(is_refused(&r), "{r:?}");
}

#[test]
fn a_speculative_claim_does_not_pair_with_a_lease_that_lost_its_hold() {
    // Plan times are not monotone: each request is clamped near the
    // committed clock on its own. A's lease expires at E. A plan at E + 4 s
    // gives A's units to C; a later plan at E - 4 s still sees A live, but A
    // holds nothing, so D's speculative claim must not pair with it.
    let mut c = Cloud::new();
    let res = c.offer(10, 2);
    let seen = c.version(res);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, claim(res, 2, None)))).clone();
    let e = a.expires_at_ms;
    c.advance(e);
    let cl = claimed(&c.submit(&req(rid(21, 1), e + 4_000, claim(res, 2, None)))).clone();
    assert_eq!(cl.units, 2, "A's units went to C");
    let r = c.submit(&req(rid(22, 1), e - 4_000, claim(res, 2, Some(seen))));
    match &r {
        OpResult::Reconciling(l) => assert_eq!(l.reconciling_with, Some(cl.id), "only with C"),
        other => assert!(is_refused(other), "{other:?}"),
    }
    c.check(e + 4_000);
}

#[test]
fn leases_reach_the_catch_up_read_with_their_pairs() {
    let mut c = Cloud::new();
    let (res, a, b) = pair(&mut c, 2, 3);
    let q = Query::ChangesSince(proto::ChangesSince {
        zones: vec![ZoneId(0)],
        after: Seq(0),
        limit: 100,
    });
    let OpResult::Changes(ch) = c.query(T0 + 300, q) else {
        panic!()
    };
    let mut got: Vec<_> = ch
        .leases
        .iter()
        .map(|(l, _)| (l.id, l.reconciling_with))
        .collect();
    got.sort();
    let mut want = vec![(a.id, Some(b.id)), (b.id, Some(a.id))];
    want.sort();
    assert_eq!(got, want);
    assert!(
        ch.leases
            .iter()
            .all(|(l, _)| l.item == ClaimItem::Resource(res))
    );
    assert!(ch.leases.iter().all(|(l, _)| l.granted_at > Version(0)));
}

#[test]
fn claims_alone_keep_the_committed_clock_moving() {
    // Only offers and claims, no reports: lease entries must still carry the
    // clients' time into the committed clock (DL-072), not plan times, which
    // are at most 5 s past it and would let it fall ever further behind.
    let mut c = Cloud::new();
    let res = c.offer(10, 1);
    c.advance(T0);
    let later = T0 + 600_000;
    for k in 0..40u64 {
        let l = c.submit(&req(rid(20, 2 * k + 1), later + k, claim(res, 1, None)));
        if let OpResult::Claimed(l) = l {
            c.submit(&req(
                rid(20, 2 * k + 2),
                later + k,
                Op::ReleaseLease { lease: l.id },
            ));
        }
    }
    assert!(
        c.snap().clients_now_ms >= later,
        "{}",
        c.snap().clients_now_ms
    );
}

#[test]
fn a_late_renewal_cannot_take_back_a_task_someone_else_claimed() {
    // A's task lease ends at E. B's claim, planned just after E, finds it
    // over and takes the task. A's renewal, sent just before E and planned
    // after B's claim committed, still sees A live at its own time: it must
    // not extend A, or the task would have two responders.
    let mut c = Cloud::new();
    let inc = c.incident(40);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, task(inc, None)))).clone();
    let e = a.expires_at_ms;
    c.advance(e);
    claimed(&c.submit(&req(rid(21, 1), e + 1_000, task(inc, None))));
    let renew = Op::RenewLease {
        lease: a.id,
        extend_ms: 60_000,
    };
    let r = c.submit(&req(rid(20, 2), e - 100, renew.clone()));
    assert!(is_refused(&r), "{r:?}");
    c.check(e + 1_000);
    // Planned together against the state before B's claim, the two cannot
    // both commit: the renewal reads the incident the claim writes.
    let mut c = Cloud::new();
    let inc = c.incident(40);
    let a = claimed(&c.submit(&req(rid(20, 1), T0 + 100, task(inc, None)))).clone();
    let e = a.expires_at_ms;
    c.advance(e);
    let snap = c.snap();
    let b = req(rid(21, 1), e + 1_000, task(inc, None));
    let rn = req(
        rid(20, 2),
        e - 100,
        Op::RenewLease {
            lease: a.id,
            extend_ms: 60_000,
        },
    );
    let (pb, pr) = (c.plan(&snap, &b), c.plan(&snap, &rn));
    assert!(matches!(pb.result, OpResult::Claimed(_)));
    assert!(matches!(pr.result, OpResult::Claimed(_)));
    assert!(c.commit(&b, &pb).is_some());
    assert!(c.commit(&rn, &pr).is_none(), "stale: the incident changed");
    assert!(is_refused(&c.submit(&rn)));
    c.check(e + 1_000);
}
