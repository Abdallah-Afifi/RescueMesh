//! Regression tests from the review of the directory (design log DL-085):
//! wrong client clocks over many refreshes, a late request from an old run,
//! and the move event after a lapse.

use directory::{Directory, Outcome};
use proto::{
    ClientId, Endpoint, PresenceFilter, PresenceInfo, PresenceOp, PresenceWrite, ResourceKind,
    Role, Seq, ZoneId,
};

const LEASE: u64 = 30_000;
const REFRESH: u64 = 10_000;
const T0: u64 = 1_700_000_000_000;

fn user(machine: u16, n: u32) -> ClientId {
    ClientId {
        machine,
        process: 0,
        user: n,
    }
}

fn op(zone: u16, register: bool) -> PresenceOp {
    let info = PresenceInfo {
        role: Role::Member,
        zone: ZoneId(zone),
        endpoint: Endpoint {
            addr: "client1.0:0".into(),
        },
        capabilities: vec![ResourceKind::Medic],
    };
    if register {
        PresenceOp::Register {
            info,
            lease_ms: LEASE,
        }
    } else {
        PresenceOp::Refresh {
            info,
            lease_ms: LEASE,
        }
    }
}

struct Node {
    dir: Directory,
    seq: u64,
}

impl Node {
    fn new() -> Node {
        Node {
            dir: Directory::new(),
            seq: 0,
        }
    }

    fn apply(&mut self, u: ClientId, inc: u32, req_seq: u64, sent: u64, op: PresenceOp) -> Outcome {
        self.seq += 1;
        let out = self.dir.apply(
            Seq(self.seq),
            &PresenceWrite {
                user: u,
                incarnation: inc,
                req_seq,
                sent_at_ms: sent,
                op,
            },
        );
        self.dir.on_entry(Seq(self.seq));
        out.outcome
    }

    /// Entries that are not presence writes (incident traffic).
    fn others(&mut self, n: u64) {
        for _ in 0..n {
            self.seq += 1;
            self.dir.on_entry(Seq(self.seq));
        }
    }

    fn online(&self, now: u64) -> Vec<ClientId> {
        let (r, _) = self.dir.find(&PresenceFilter::Online, 10_000, now);
        r.iter().map(|r| r.user).collect()
    }
}

/// `honest` users on machine 1 and `fast` users on machine 2, whose clock is
/// `lead_ms` ahead, all refreshing every 10 s for `minutes`, with incident
/// traffic between refresh rounds so that pruning runs. Returns the node,
/// the honest time at the end, and how many honest writes were ignored.
fn run(honest: u32, fast: u32, lead_ms: u64, minutes: u64) -> (Node, u64, usize) {
    let mut n = Node::new();
    let mut ignored = 0;
    let rounds = minutes * 60_000 / REFRESH;
    let mut now = T0;
    for round in 0..rounds {
        now = T0 + round * REFRESH;
        let k = round + 1;
        for u in 0..honest {
            let out = n.apply(user(1, u), 1, k, now + u64::from(u), op(1, round == 0));
            if !out.changed() {
                ignored += 1;
            }
        }
        for u in 0..fast {
            n.apply(user(2, u), 1, k, now + lead_ms, op(2, round == 0));
        }
        n.others(200);
    }
    (n, now, ignored)
}

#[test]
fn two_fast_users_on_one_machine_cannot_take_honest_users_offline() {
    // The review's case: two users 10 minutes ahead among 40 honest ones.
    let (n, now, ignored) = run(40, 2, 600_000, 10);
    assert_eq!(ignored, 0, "honest refreshes were ignored");
    let online = n.online(now + 1);
    let honest_online = online.iter().filter(|u| u.machine == 1).count();
    assert_eq!(honest_online, 40);
    // The committed clock follows the honest majority.
    let clock = n.dir.clock_ms();
    assert!(
        clock <= now + 5_000,
        "the committed clock ran {} s ahead",
        (clock - now) / 1_000
    );
}

#[test]
fn a_whole_fast_machine_short_of_half_the_writers_cannot_either() {
    // A third of the writers, one client machine out of three, an hour ahead.
    let (n, now, ignored) = run(40, 20, 3_600_000, 10);
    assert_eq!(ignored, 0);
    assert_eq!(
        n.online(now + 1).iter().filter(|u| u.machine == 1).count(),
        40
    );
    assert!(n.dir.clock_ms() <= now + 5_000);
}

#[test]
fn a_fast_client_stays_listed_at_most_its_lead_past_its_last_refresh() {
    let lead = 3_600_000;
    let (n, now, _) = run(20, 1, lead, 10);
    let fast = &n.dir.records()[&user(2, 0)];
    // Documented limit (DL-085): it can ratchet up to its own clock, no
    // further, and only its own record moves.
    assert!(fast.expires_at_ms <= now + lead + LEASE);
    assert!(
        n.dir
            .records()
            .values()
            .filter(|r| r.user.machine == 1)
            .all(|r| r.expires_at_ms <= now + 20 + LEASE)
    );
}

#[test]
fn a_late_request_from_an_old_run_cannot_bring_back_a_user_a_newer_run_removed() {
    let mut n = Node::new();
    let u = user(1, 5);
    // Background writers so the clock is defined.
    for k in 0..5 {
        n.apply(user(1, 100 + k), 3, 1, T0, op(1, true));
    }
    assert_eq!(n.apply(u, 7, 1, T0, op(1, true)), Outcome::Registered);
    // The client restarts (new incarnation), registers, then leaves.
    assert_eq!(
        n.apply(u, 42, 1, T0 + 2_000, op(1, true)),
        Outcome::Replaced
    );
    assert_eq!(
        n.apply(u, 42, 2, T0 + 3_000, PresenceOp::Deregister),
        Outcome::Deregistered
    );
    // The old run's refresh, sent before both, is committed late.
    assert_eq!(
        n.apply(u, 7, 2, T0 + 1_000, op(1, false)),
        Outcome::IgnoredOtherRun
    );
    assert!(!n.online(T0 + 3_500).contains(&u));
    // A newer run registering later is still accepted.
    assert_eq!(
        n.apply(u, 9, 1, T0 + 4_000, op(1, true)),
        Outcome::Registered
    );
}

#[test]
fn registering_in_another_zone_after_a_lapse_is_not_a_move() {
    let mut n = Node::new();
    let u = user(1, 1);
    n.apply(u, 1, 1, T0, op(1, true));
    // The lease ran out; the user comes back in zone 4.
    let mut d = n.dir.clone();
    let applied = d.apply(
        Seq(10),
        &PresenceWrite {
            user: u,
            incarnation: 1,
            req_seq: 2,
            sent_at_ms: T0 + LEASE + 1_000,
            op: op(4, false),
        },
    );
    assert_eq!(applied.outcome, Outcome::Reregistered);
    assert_eq!(applied.moved, None);
    // A real move, inside the lease, still says where from.
    let applied = n.dir.apply(
        Seq(11),
        &PresenceWrite {
            user: u,
            incarnation: 1,
            req_seq: 2,
            sent_at_ms: T0 + 1_000,
            op: PresenceOp::Move {
                info: PresenceInfo {
                    role: Role::Member,
                    zone: ZoneId(4),
                    endpoint: Endpoint {
                        addr: "client1.0:0".into(),
                    },
                    capabilities: vec![ResourceKind::Medic],
                },
                lease_ms: LEASE,
            },
        },
    );
    assert_eq!(applied.moved, Some((ZoneId(1), ZoneId(4))));
}

#[test]
fn a_majority_that_vanishes_without_leaving_is_still_pruned() {
    // 30 users on machine 2 crash at once without deregistering; 10 on
    // machine 1 keep refreshing. The dead must not hold the clock back, or
    // their records would never be pruned.
    let mut n = Node::new();
    for u in 0..30 {
        n.apply(user(2, u), 1, 1, T0, op(2, true));
    }
    let mut now = T0;
    for round in 0..60u64 {
        now = T0 + round * REFRESH;
        for u in 0..10 {
            n.apply(user(1, u), 1, round + 1, now, op(1, round == 0));
        }
        n.others(200);
    }
    let dead = n.dir.records().keys().filter(|u| u.machine == 2).count();
    assert_eq!(dead, 0, "{dead} dead records were never pruned");
    assert_eq!(n.dir.records().len(), 10);
    assert!(
        n.dir.clock_ms() + 15_000 >= now,
        "the clock follows the living"
    );
    n.dir.check_indexes().unwrap();
}
