//! Phase 2 D: two claims under every ordering.
//!
//! The policy (DL-078):
//! - Two online claims: first committed wins, second is refused.
//! - One delayed: same as two online, because what matters is the order the
//!   coordinator commits them in.
//! - One offline: the offline client sends a speculative claim with the
//!   version it last saw. If the units are still free, it commits. If not,
//!   both leases are kept with `reconciling_with` set to each other.
//! - Both offline: both speculative claims commit, and both end up
//!   reconciling with each other.
//!
//! All cases keep the invariant: no lease hands units already held online.

use incident::{IncidentPlanner, State};
use proto::{
    ClientId, Entry, EntryKind, NodeId, Op, OpResult, Planner, ReqId, Request, ResourceKind, Seq,
    StateMachine, Version, ZoneId,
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

fn req(id: ReqId, at: u64, op: Op) -> Request {
    Request {
        id,
        sent_at_ms: at,
        op,
    }
}

fn offer(kind: ResourceKind, capacity: u32, zone: u16) -> Op {
    Op::OfferResource {
        kind,
        capacity,
        zone: ZoneId(zone),
        lease_ms: 10_000_000,
    }
}

/// Minimal one-node setup. Runs the planner against the latest snapshot,
/// commits the writes immediately. Matches how the Phase 1 tests do it.
struct Node {
    planner: IncidentPlanner,
    state: State,
    seq: u64,
}

impl Node {
    fn new() -> Self {
        Node {
            planner: IncidentPlanner::new(30, 50),
            state: State::new(),
            seq: 0,
        }
    }

    fn apply_req(&mut self, r: &Request) -> OpResult {
        let snap = self.state.snapshot();
        let out = self.planner.plan(&snap, r);
        self.seq += 1;
        let entry = Entry {
            seq: Seq(self.seq),
            epoch: proto::Epoch(1),
            kind: EntryKind::Result {
                req: r.id,
                executor: NodeId(1),
                writes: out.writes.clone(),
                result: out.result.clone(),
            },
        };
        self.state.apply(&entry);
        out.result
    }

    /// Returns the version of the resource as the coordinator would see it.
    fn version_of(&self, id: proto::ResourceId) -> Version {
        self.state.version_of(id).unwrap_or(Version(0))
    }
}

/// Create a resource with enough units for one small claim.
fn setup_single_resource(n: &mut Node, units: u32) -> proto::ResourceId {
    let id = rid(10, 1);
    let r = req(id, 1_000, offer(ResourceKind::Medic, units, 0));
    let _ = n.apply_req(&r);
    id
}

// ---- both online ---------------------------------------------------------

#[test]
fn both_online_first_wins_second_refused() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 3);

    let a = req(
        rid(20, 1),
        2_000,
        Op::ClaimResource {
            resource: res,
            units: 3,
            lease_ms: 60_000,
            seen_version: None,
        },
    );
    let b = req(
        rid(21, 1),
        2_100,
        Op::ClaimResource {
            resource: res,
            units: 1,
            lease_ms: 60_000,
            seen_version: None,
        },
    );

    assert!(matches!(n.apply_req(&a), OpResult::Claimed(_)));
    assert!(matches!(n.apply_req(&b), OpResult::Refused(_)));
}

// ---- one delayed (still online, but arrives second) ----------------------

#[test]
fn delayed_online_still_refused() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 2);

    // a is older in sent_at_ms, but arrives second at the coordinator.
    let b = req(
        rid(21, 1),
        2_000,
        Op::ClaimResource {
            resource: res,
            units: 2,
            lease_ms: 60_000,
            seen_version: None,
        },
    );
    let a = req(
        rid(20, 1),
        1_500,
        Op::ClaimResource {
            resource: res,
            units: 2,
            lease_ms: 60_000,
            seen_version: None,
        },
    );

    assert!(matches!(n.apply_req(&b), OpResult::Claimed(_)));
    assert!(matches!(n.apply_req(&a), OpResult::Refused(_)));
}

// ---- one offline (speculative) -------------------------------------------

#[test]
fn speculative_claim_against_free_resource_commits_as_lease() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 5);
    let v = n.version_of(res);

    let op = Op::ClaimResource {
        resource: res,
        units: 2,
        lease_ms: 60_000,
        seen_version: Some(v),
    };
    let out = n.apply_req(&req(rid(30, 1), 2_000, op));
    assert!(matches!(out, OpResult::Claimed(_)));
}

#[test]
fn online_takes_first_then_speculative_arrives_reconciling() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 3);
    let v_at_claim = n.version_of(res);

    // Online claim grabs all 3 units.
    let online = req(
        rid(20, 1),
        2_000,
        Op::ClaimResource {
            resource: res,
            units: 3,
            lease_ms: 60_000,
            seen_version: None,
        },
    );
    assert!(matches!(n.apply_req(&online), OpResult::Claimed(_)));

    // Offline client sends its speculative claim at the version it saw.
    let spec = req(
        rid(30, 1),
        1_500,
        Op::ClaimResource {
            resource: res,
            units: 2,
            lease_ms: 60_000,
            seen_version: Some(v_at_claim),
        },
    );
    let out = n.apply_req(&spec);
    match out {
        OpResult::Reconciling(l) => {
            assert_eq!(l.reconciling_with, Some(rid(20, 1)));
        }
        _ => panic!("expected Reconciling, got {out:?}"),
    }
}

// ---- both offline --------------------------------------------------------

#[test]
fn both_speculative_end_up_reconciling_each_other() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 2);
    let v = n.version_of(res);

    // First speculative: nothing to collide with yet, so it commits normally.
    let a = req(
        rid(30, 1),
        1_500,
        Op::ClaimResource {
            resource: res,
            units: 2,
            lease_ms: 60_000,
            seen_version: Some(v),
        },
    );
    assert!(matches!(n.apply_req(&a), OpResult::Claimed(_)));

    // Second speculative: overlaps with the first; both end up reconciling.
    let b = req(
        rid(31, 1),
        1_600,
        Op::ClaimResource {
            resource: res,
            units: 2,
            lease_ms: 60_000,
            seen_version: Some(v),
        },
    );
    let out = n.apply_req(&b);
    match out {
        OpResult::Reconciling(l) => assert_eq!(l.reconciling_with, Some(rid(30, 1))),
        _ => panic!("expected Reconciling"),
    }
}

// ---- resolve -------------------------------------------------------------

#[test]
fn owner_resolves_reconciling_pair() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 3);
    let v = n.version_of(res);

    let a_id = rid(30, 1);
    let b_id = rid(31, 1);

    // Make a reconciling pair as above.
    let a = req(
        a_id,
        1_500,
        Op::ClaimResource {
            resource: res,
            units: 3,
            lease_ms: 60_000,
            seen_version: Some(v),
        },
    );
    let b = req(
        b_id,
        1_600,
        Op::ClaimResource {
            resource: res,
            units: 3,
            lease_ms: 60_000,
            seen_version: Some(v),
        },
    );
    let _ = n.apply_req(&a);
    let _ = n.apply_req(&b);

    // The resource owner (rid(10,1).client) picks a and drops b.
    let owner = rid(10, 1).client;
    let resolve = Request {
        id: ReqId {
            client: owner,
            incarnation: 1,
            seq: 500,
        },
        sent_at_ms: 2_000,
        op: Op::ResolveReconciling {
            keep: a_id,
            drop: b_id,
        },
    };
    assert!(matches!(n.apply_req(&resolve), OpResult::Accepted));
    // b is gone, a is clean.
    let snap = n.state.snapshot();
    assert!(!snap.leases.contains_key(&b_id));
    assert_eq!(snap.leases.get(&a_id).unwrap().reconciling_with, None);
}

// ---- renew and release ---------------------------------------------------

#[test]
fn renew_extends_only_for_holder() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 3);

    let l_id = rid(30, 1);
    let claim = req(
        l_id,
        2_000,
        Op::ClaimResource {
            resource: res,
            units: 1,
            lease_ms: 60_000,
            seen_version: None,
        },
    );
    let OpResult::Claimed(before) = n.apply_req(&claim) else {
        panic!("claim failed")
    };

    // Stranger cannot renew.
    let stranger = Request {
        id: ReqId {
            client: ClientId {
                machine: 9,
                process: 9,
                user: 9,
            },
            incarnation: 1,
            seq: 1,
        },
        sent_at_ms: 2_500,
        op: Op::RenewLease {
            lease: l_id,
            extend_ms: 60_000,
        },
    };
    assert!(matches!(n.apply_req(&stranger), OpResult::Refused(_)));

    // Holder renews.
    let holder = req(
        l_id,
        2_500,
        Op::RenewLease {
            lease: l_id,
            extend_ms: 60_000,
        },
    );
    let OpResult::Claimed(after) = n.apply_req(&holder) else {
        panic!("renew by holder failed")
    };
    assert!(after.expires_at_ms > before.expires_at_ms);
}

#[test]
fn release_removes_lease() {
    let mut n = Node::new();
    let res = setup_single_resource(&mut n, 3);
    let l_id = rid(30, 1);
    let claim = req(
        l_id,
        2_000,
        Op::ClaimResource {
            resource: res,
            units: 1,
            lease_ms: 60_000,
            seen_version: None,
        },
    );
    let _ = n.apply_req(&claim);
    let rel = req(l_id, 2_100, Op::ReleaseLease { lease: l_id });
    assert!(matches!(n.apply_req(&rel), OpResult::Accepted));
    let snap = n.state.snapshot();
    assert!(!snap.leases.contains_key(&l_id));
}
