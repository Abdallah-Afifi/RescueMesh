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
fn a_fast_client_moves_only_its_own_record() {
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

fn op_lease(zone: u16, register: bool, lease_ms: u64) -> PresenceOp {
    match op(zone, register) {
        PresenceOp::Register { info, .. } => PresenceOp::Register { info, lease_ms },
        PresenceOp::Refresh { info, .. } => PresenceOp::Refresh { info, lease_ms },
        other => other,
    }
}

#[test]
fn after_everyone_leaves_and_a_long_pause_a_new_user_is_online_at_once() {
    // Second review (DL-085): the window kept the leavers' times, capped
    // new writes into the past, and the lag fed on itself for minutes.
    let mut n = Node::new();
    for u in 0..40 {
        n.apply(user(1, u), 1, 1, T0, op(1, true));
    }
    for u in 0..40 {
        n.apply(user(1, u), 1, 2, T0 + 1_000, PresenceOp::Deregister);
    }
    let later = T0 + 600_000;
    assert_eq!(
        n.apply(user(2, 0), 1, 1, later, op(1, true)),
        Outcome::Registered
    );
    assert_eq!(n.online(later + 1), vec![user(2, 0)]);
}

/// The round from which ten users arriving `pause_ms` after 40 others
/// crashed (without leaving) are all online.
fn visible_after_crash(pause_ms: u64) -> Option<u64> {
    let mut n = Node::new();
    for u in 0..40 {
        n.apply(user(1, u), 1, 1, T0, op(1, true));
    }
    let start = T0 + pause_ms;
    for round in 0..12u64 {
        let now = start + round * REFRESH;
        for u in 0..10 {
            n.apply(user(2, u), 1, round + 1, now, op(2, round == 0));
        }
        n.others(100);
        if n.online(now + 1).iter().filter(|u| u.machine == 2).count() == 10 {
            return Some(round);
        }
    }
    None
}

#[test]
fn after_everyone_crashes_new_users_are_online_within_three_rounds_however_long_the_pause() {
    // Second review (DL-085): the crashed users' times held the clock back,
    // and catching up took about 0.4 x the pause (hours after a day). Now
    // the dead leave the sample after two rounds and the next refresh is
    // applied as sent, whatever the pause.
    for pause in [600_000, 86_400_000] {
        let r = visible_after_crash(pause);
        assert!(
            r.is_some_and(|r| r <= 3),
            "pause {pause} ms: visible from round {r:?}"
        );
    }
}

#[test]
fn a_fast_minority_that_writes_often_cannot_take_over_the_clock() {
    // Second review (DL-085): 20 users 10 minutes ahead, refreshing every
    // second on a 2 s lease (allowed), among 40 honest users. Counting every
    // write let them fill the window.
    let mut n = Node::new();
    let mut ignored = 0;
    for second in 0..600u64 {
        let now = T0 + second * 1_000;
        if second % 10 == 0 {
            let k = second / 10 + 1;
            for u in 0..40 {
                if !n
                    .apply(user(1, u), 1, k, now + u64::from(u), op(1, k == 1))
                    .changed()
                {
                    ignored += 1;
                }
            }
        }
        for u in 0..20 {
            n.apply(
                user(2, u),
                1,
                second + 1,
                now + 600_000,
                op_lease(2, second == 0, 2_000),
            );
        }
        n.others(20);
    }
    let now = T0 + 599_000;
    assert_eq!(ignored, 0, "honest refreshes were ignored");
    assert_eq!(
        n.online(now + 1).iter().filter(|u| u.machine == 1).count(),
        40
    );
    assert!(
        n.dir.clock_ms() <= now + 5_000,
        "clock {} s ahead",
        (n.dir.clock_ms() - now) / 1_000
    );
}

#[test]
fn a_client_whose_clock_was_set_back_can_register_again_once_its_record_lapsed() {
    // Second review (DL-085): run 7 ran an hour fast; the clock was fixed and
    // the client restarted. Its new run must not be locked out for an hour.
    let mut n = Node::new();
    for u in 0..5 {
        n.apply(user(1, 100 + u), 3, 1, T0, op(1, true));
    }
    let u = user(1, 5);
    n.apply(u, 7, 1, T0 + 3_600_000, op(1, true));
    let back = T0 + 120_000;
    for k in 0..5 {
        n.apply(user(1, 100 + k), 3, 2, back, op(1, false));
    }
    assert_ne!(
        n.apply(u, 9, 1, back, op(1, true)),
        Outcome::IgnoredOtherRun
    );
    assert!(n.online(back + 1).contains(&u));
}
