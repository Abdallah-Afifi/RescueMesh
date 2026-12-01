//! The six cases of spec p. 4, plus queries, determinism across nodes and
//! the node wiring. Every test drives the directory through committed
//! writes, as the log would.

use directory::{DirCfg, Directory, Outcome, PresenceState, WithPresence, plan_presence};
use proto::{
    ClientId, Endpoint, Entry, EntryKind, Epoch, NodeId, Op, OpResult, PlanOutput, Planner,
    PresenceAnswer, PresenceFilter, PresenceInfo, PresenceOp, PresenceQuery, PresenceWrite, Query,
    ReqId, Request, ResourceKind, Role, Seq, Snapshot, StateMachine, ZoneId,
};

const LEASE: u64 = 10_000;
const T0: u64 = 1_700_000_000_000;

fn user(n: u32) -> ClientId {
    ClientId {
        machine: 1,
        process: 1,
        user: n,
    }
}

fn info(zone: u16, caps: &[ResourceKind]) -> PresenceInfo {
    PresenceInfo {
        role: Role::Responder,
        zone: ZoneId(zone),
        endpoint: Endpoint {
            addr: "10.0.0.4:7100".into(),
        },
        capabilities: caps.to_vec(),
    }
}

fn register(zone: u16, caps: &[ResourceKind]) -> PresenceOp {
    PresenceOp::Register {
        info: info(zone, caps),
        lease_ms: LEASE,
    }
}

fn refresh(zone: u16, caps: &[ResourceKind]) -> PresenceOp {
    PresenceOp::Refresh {
        info: info(zone, caps),
        lease_ms: LEASE,
    }
}

fn move_to(zone: u16, caps: &[ResourceKind]) -> PresenceOp {
    PresenceOp::Move {
        info: info(zone, caps),
        lease_ms: LEASE,
    }
}

fn w(u: u32, incarnation: u32, req_seq: u64, sent_at_ms: u64, op: PresenceOp) -> PresenceWrite {
    PresenceWrite {
        user: user(u),
        incarnation,
        req_seq,
        sent_at_ms,
        op,
    }
}

/// A directory with a log position counter, as one node sees it.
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

    fn apply(&mut self, write: &PresenceWrite) -> Outcome {
        self.seq += 1;
        let a = self.dir.apply(Seq(self.seq), write);
        self.dir.on_entry(Seq(self.seq));
        if self.seq.is_multiple_of(512) || self.seq < 64 {
            self.dir.check_indexes().unwrap();
        }
        a.outcome
    }

    /// Entries that are not presence writes still advance the log.
    fn other_entries(&mut self, n: u64) {
        for _ in 0..n {
            self.seq += 1;
            self.dir.on_entry(Seq(self.seq));
        }
    }

    fn users(&self, filter: PresenceFilter, now: u64) -> Vec<u32> {
        let (records, _) = self.dir.find(&filter, 1_000, now);
        records.iter().map(|r| r.user.user).collect()
    }
}

use ResourceKind::{Medic, Technician, Vehicle};

#[test]
fn queries_by_zone_capability_and_both_use_the_indexes() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    n.apply(&w(2, 7, 1, T0, register(3, &[Technician, Medic])));
    n.apply(&w(3, 7, 1, T0, register(4, &[Medic])));
    n.apply(&w(4, 7, 1, T0, register(4, &[Vehicle])));
    let now = T0 + 1_000;
    assert_eq!(n.users(PresenceFilter::Online, now), [1, 2, 3, 4]);
    assert_eq!(n.users(PresenceFilter::InZone(ZoneId(3)), now), [1, 2]);
    assert_eq!(
        n.users(PresenceFilter::WithCapability(Medic), now),
        [1, 2, 3]
    );
    assert_eq!(
        n.users(PresenceFilter::InZoneWithCapability(ZoneId(4), Medic), now),
        [3]
    );
    assert_eq!(n.users(PresenceFilter::User(user(4)), now), [4]);
    assert!(n.users(PresenceFilter::InZone(ZoneId(9)), now).is_empty());
}

#[test]
fn answers_are_capped_but_report_how_many_matched() {
    let mut n = Node::new();
    for u in 0..50 {
        n.apply(&w(u, 1, 1, T0, register(2, &[Medic])));
    }
    let (records, matched) = n.dir.find(&PresenceFilter::InZone(ZoneId(2)), 10, T0 + 5);
    assert_eq!((records.len(), matched), (10, 50));
    let (records, matched) = n.dir.find(&PresenceFilter::Online, 7, T0 + 5);
    assert_eq!((records.len(), matched), (7, 50));
    // The first users in ClientId order, on every node.
    assert_eq!(records[0].user, user(0));
}

// Case 1: delayed heartbeats.

#[test]
fn a_refresh_is_applied_at_its_send_time_even_when_it_commits_late() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    // Sent at T0 + 9 s, inside the lease, but committed only after it ran out.
    assert_eq!(
        n.apply(&w(1, 7, 2, T0 + 9_000, refresh(3, &[Medic]))),
        Outcome::Refreshed
    );
    let r = &n.dir.records()[&user(1)];
    assert_eq!(r.expires_at_ms, T0 + 9_000 + LEASE);
    assert_eq!(
        r.registered_at_ms, T0,
        "a refresh keeps the registration time"
    );
    assert_eq!(n.users(PresenceFilter::Online, T0 + 12_000), [1]);
}

#[test]
fn a_refresh_sent_after_the_lease_ran_out_registers_the_user_again() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    assert!(n.users(PresenceFilter::Online, T0 + 10_500).is_empty());
    assert_eq!(
        n.apply(&w(1, 7, 2, T0 + 11_000, refresh(3, &[Medic]))),
        Outcome::Reregistered
    );
    let r = &n.dir.records()[&user(1)];
    assert_eq!(r.registered_at_ms, T0 + 11_000, "a new registration");
    assert_eq!(n.users(PresenceFilter::Online, T0 + 12_000), [1]);
}

// Case 2: expired registrations.

#[test]
fn an_expired_user_is_offline_at_once_and_pruned_at_a_fixed_log_position() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    n.apply(&w(2, 7, 1, T0, register(3, &[Medic])));
    n.apply(&w(3, 7, 1, T0, register(4, &[Medic])));
    // Users 2 and 3 keep refreshing; user 1 stops.
    let mut t = T0;
    let mut s = 1;
    while t < T0 + 120_000 {
        t += 3_000;
        s += 1;
        n.apply(&w(2, 7, s, t, refresh(3, &[Medic])));
        n.apply(&w(3, 7, s, t, refresh(4, &[Medic])));
    }
    // Offline from expiry on, on every node, judged at the query's time.
    assert_eq!(n.users(PresenceFilter::Online, T0 + LEASE - 1), [1, 2, 3]);
    assert_eq!(n.users(PresenceFilter::Online, T0 + LEASE), [2, 3]);
    assert_eq!(n.users(PresenceFilter::InZone(ZoneId(3)), t), [2]);
    // Still stored until a prune, which only happens at multiples of 1024.
    assert!(n.dir.records().contains_key(&user(1)));
    let to_prune = 1_024 - n.seq % 1_024;
    n.other_entries(to_prune);
    assert!(!n.dir.records().contains_key(&user(1)), "pruned");
    assert!(n.dir.records().contains_key(&user(2)));
}

#[test]
fn a_wrong_client_clock_cannot_keep_a_user_online() {
    let mut n = Node::new();
    // Most clients agree on the time.
    for u in 1..=20 {
        n.apply(&w(u, 1, 1, T0, register(1, &[Medic])));
    }
    // One client's clock is a day ahead.
    n.apply(&w(99, 1, 1, T0 + 86_400_000, register(1, &[Medic])));
    let r = &n.dir.records()[&user(99)];
    assert!(
        r.expires_at_ms <= T0 + 5_000 + LEASE,
        "kept near the committed clock: {}",
        r.expires_at_ms - T0
    );
}

// Case 3: duplicate registrations.

#[test]
fn a_late_retry_of_an_older_request_cannot_undo_a_newer_move() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    n.apply(&w(1, 7, 3, T0 + 2_000, move_to(8, &[Medic])));
    // Request 2, a refresh in zone 3, was retried and committed after 3.
    assert_eq!(
        n.apply(&w(1, 7, 2, T0 + 1_000, refresh(3, &[Medic]))),
        Outcome::IgnoredStale
    );
    assert_eq!(n.dir.records()[&user(1)].zone, ZoneId(8));
}

#[test]
fn a_newer_run_of_the_client_replaces_the_record() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 5, T0, register(3, &[Medic])));
    // The process restarted with a new incarnation and registers again.
    assert_eq!(
        n.apply(&w(1, 42, 1, T0 + 1_000, register(4, &[Vehicle]))),
        Outcome::Replaced
    );
    let r = &n.dir.records()[&user(1)];
    assert_eq!((r.incarnation, r.zone), (42, ZoneId(4)));
    assert_eq!(
        n.users(PresenceFilter::InZone(ZoneId(3)), T0 + 1_500),
        Vec::<u32>::new()
    );
    // The old run's late messages are ignored while the new record is live.
    assert_eq!(
        n.apply(&w(1, 7, 6, T0 + 1_200, refresh(3, &[Medic]))),
        Outcome::IgnoredOtherRun
    );
    assert_eq!(
        n.apply(&w(1, 7, 7, T0 + 500, register(3, &[Medic]))),
        Outcome::IgnoredOtherRun,
        "an older registration from another run is refused"
    );
    assert_eq!(
        n.apply(&w(1, 7, 8, T0 + 1_300, PresenceOp::Deregister)),
        Outcome::IgnoredOtherRun
    );
    assert_eq!(n.dir.records()[&user(1)].incarnation, 42);
}

#[test]
fn registering_twice_in_one_run_only_extends_the_lease() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    assert_eq!(
        n.apply(&w(1, 7, 2, T0 + 1_000, register(3, &[Medic, Medic]))),
        Outcome::Refreshed
    );
    assert_eq!(n.dir.records().len(), 1);
    assert_eq!(
        n.dir.records()[&user(1)].capabilities,
        [Medic],
        "deduplicated"
    );
}

#[test]
fn a_late_refresh_cannot_bring_back_a_user_who_left() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    assert_eq!(
        n.apply(&w(1, 7, 3, T0 + 2_000, PresenceOp::Deregister)),
        Outcome::Deregistered
    );
    assert_eq!(
        n.apply(&w(1, 7, 2, T0 + 1_000, refresh(3, &[Medic]))),
        Outcome::IgnoredStale
    );
    assert!(n.users(PresenceFilter::Online, T0 + 2_500).is_empty());
    // A new request from the same run registers again.
    assert_eq!(
        n.apply(&w(1, 7, 4, T0 + 3_000, register(3, &[Medic]))),
        Outcome::Registered
    );
}

// Case 6: moving between zones.

#[test]
fn a_move_updates_the_zone_index_in_the_same_step() {
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    let mut d = n.dir.clone();
    let a = d.apply(Seq(9), &w(1, 7, 2, T0 + 1_000, move_to(8, &[Medic])));
    assert_eq!(a.outcome, Outcome::Moved);
    assert_eq!(a.moved, Some((ZoneId(3), ZoneId(8))));
    n.apply(&w(1, 7, 2, T0 + 1_000, move_to(8, &[Medic])));
    let now = T0 + 1_500;
    assert!(n.users(PresenceFilter::InZone(ZoneId(3)), now).is_empty());
    assert_eq!(n.users(PresenceFilter::InZone(ZoneId(8)), now), [1]);
    assert_eq!(
        n.users(PresenceFilter::InZoneWithCapability(ZoneId(8), Medic), now),
        [1]
    );
    // A move after the lease ran out registers the user in the new zone.
    assert_eq!(
        n.apply(&w(1, 7, 3, T0 + 20_000, move_to(9, &[Medic]))),
        Outcome::Reregistered
    );
    assert_eq!(n.users(PresenceFilter::InZone(ZoneId(9)), T0 + 20_001), [1]);
}

// Cases 4 and 5: server failure and state reconstruction.

/// A seeded mix of presence writes from `users` users over time.
fn workload(users: u32, writes: usize, seed: u64) -> Vec<PresenceWrite> {
    let mut x = seed | 1;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let mut seqs = vec![0u64; users as usize];
    let mut out = Vec::with_capacity(writes);
    for i in 0..writes {
        let u = (next() % u64::from(users)) as u32;
        seqs[u as usize] += 1;
        // Occasionally an older request arrives late.
        let s = if next() % 20 == 0 && seqs[u as usize] > 1 {
            seqs[u as usize] - 1
        } else {
            seqs[u as usize]
        };
        let zone = (next() % 6) as u16;
        let caps = [[Medic].as_slice(), &[Technician], &[Medic, Vehicle]][(next() % 3) as usize];
        let t = T0 + i as u64 * 40 + next() % 500;
        let op = match next() % 10 {
            0 => PresenceOp::Deregister,
            1 | 2 => move_to(zone, caps),
            3 => register(zone, caps),
            _ => refresh(zone, caps),
        };
        // A few restarts with a new incarnation.
        let inc = if next() % 50 == 0 { 2 } else { 1 };
        out.push(w(u, inc, s, t, op));
    }
    out
}

#[test]
fn every_node_that_applies_the_same_entries_holds_the_same_directory() {
    let log = workload(400, 6_000, 7);
    let mut nodes = [Node::new(), Node::new(), Node::new()];
    for e in &log {
        for n in &mut nodes {
            n.apply(e);
        }
    }
    let now = T0 + 6_000 * 40;
    let d: Vec<_> = nodes.iter().map(|n| n.dir.digest(now)).collect();
    assert_eq!(d[0], d[1]);
    assert_eq!(d[1], d[2]);
    let q = PresenceFilter::InZoneWithCapability(ZoneId(2), Medic);
    assert_eq!(nodes[0].users(q.clone(), now), nodes[2].users(q, now));
}

#[test]
fn a_node_silenced_during_churn_converges_after_catching_up() {
    let log = workload(300, 5_000, 11);
    let mut live = Node::new();
    let mut silenced = Node::new();
    let (before, rest) = log.split_at(1_500);
    let (during, after) = rest.split_at(2_000);
    for e in before {
        live.apply(e);
        silenced.apply(e);
    }
    for e in during {
        live.apply(e);
    }
    // Silenced: the others' answers differ from its stale copy.
    let now = T0 + 3_500 * 40;
    assert_ne!(live.dir.digest(now), silenced.dir.digest(now));
    // Rejoin: it applies the entries it missed, then follows the log again.
    for e in during.iter().chain(after) {
        silenced.apply(e);
    }
    for e in after {
        live.apply(e);
    }
    let end = T0 + 5_000 * 40;
    assert_eq!(live.dir.digest(end), silenced.dir.digest(end));
    // A node rebuilt from the whole log matches too.
    let mut rebuilt = Node::new();
    for e in &log {
        rebuilt.apply(e);
    }
    assert_eq!(rebuilt.dir.digest(end), live.dir.digest(end));
}

#[test]
fn thousands_of_users_are_queried_with_the_same_answer_on_every_node() {
    let mut a = Node::new();
    let mut b = Node::new();
    for u in 0..5_000u32 {
        let caps: &[ResourceKind] = if u % 3 == 0 { &[Medic] } else { &[Technician] };
        let e = w(
            u,
            1,
            1,
            T0 + u64::from(u % 100),
            register((u % 30) as u16, caps),
        );
        a.apply(&e);
        b.apply(&e);
    }
    let now = T0 + 500;
    let q = PresenceFilter::InZoneWithCapability(ZoneId(6), Medic);
    let ra = a.dir.find(&q, 500, now);
    assert_eq!(ra, b.dir.find(&q, 500, now));
    // Users with u % 30 == 6, who all have u % 3 == 0, so all are medics.
    assert_eq!(ra.1, 167);
    a.dir.check_indexes().unwrap();
    assert_eq!(a.dir.online(now), 5_000);
}

// The node wiring.

fn req(u: u32, seq: u64, sent_at_ms: u64, op: Op) -> Request {
    Request {
        id: ReqId {
            client: user(u),
            incarnation: 7,
            seq,
        },
        sent_at_ms,
        op,
    }
}

fn entry(seq: u64, r: &Request, out: &PlanOutput) -> Entry {
    Entry {
        seq: Seq(seq),
        epoch: Epoch(1),
        kind: EntryKind::Result {
            req: r.id,
            executor: NodeId(1),
            writes: out.writes.clone(),
            result: out.result.clone(),
        },
    }
}

#[test]
fn the_planner_checks_presence_operations_before_they_reach_the_log() {
    let cfg = DirCfg::default();
    let cases = [
        (register(30, &[Medic]), "unknown zone"),
        (
            PresenceOp::Register {
                info: info(1, &[Medic]),
                lease_ms: 10,
            },
            "lease",
        ),
    ];
    for (op, why) in cases {
        let r = req(1, 1, T0, Op::Presence(op.clone()));
        let out = plan_presence(&cfg, &r, &op);
        assert!(out.writes.is_empty());
        assert!(
            matches!(&out.result, OpResult::Refused(s) if s.contains(why)),
            "{:?}",
            out.result
        );
    }
    let mut long = info(1, &[Medic]);
    long.endpoint.addr = "x".repeat(200);
    let op = PresenceOp::Register {
        info: long,
        lease_ms: LEASE,
    };
    let out = plan_presence(&cfg, &req(1, 1, T0, Op::Presence(op.clone())), &op);
    assert!(matches!(out.result, OpResult::Refused(_)));
    // A good one: one write that names the sender, no read set.
    let op = register(1, &[Vehicle, Medic, Vehicle]);
    let out = plan_presence(&cfg, &req(5, 9, T0, Op::Presence(op.clone())), &op);
    assert!(out.read_set.is_empty());
    let [proto::Write::Presence(p)] = out.writes.as_slice() else {
        panic!("{:?}", out.writes)
    };
    assert_eq!((p.user, p.incarnation, p.req_seq), (user(5), 7, 9));
    let PresenceOp::Register { info, .. } = &p.op else {
        panic!()
    };
    assert_eq!(info.capabilities, [Medic, Vehicle], "normalized");
}

struct Inner;
impl Planner for Inner {
    fn plan(&self, _: &Snapshot, _: &Request) -> PlanOutput {
        PlanOutput {
            read_set: Vec::new(),
            writes: Vec::new(),
            result: OpResult::Accepted,
        }
    }
}

#[test]
fn only_presence_operations_take_the_presence_branch() {
    let p = WithPresence::new(Inner, DirCfg::default());
    let snap = Snapshot::default();
    let r = req(1, 1, T0, Op::Presence(register(1, &[Medic])));
    assert!(matches!(
        p.plan(&snap, &r).result,
        OpResult::Presence(PresenceAnswer::Committed)
    ));
    let r = req(
        1,
        2,
        T0,
        Op::OfferResource {
            kind: Medic,
            capacity: 1,
            zone: ZoneId(1),
            lease_ms: 1,
        },
    );
    assert_eq!(p.plan(&snap, &r).result, OpResult::Accepted);
}

#[test]
fn the_node_state_applies_presence_beside_the_incidents_without_copying_the_snapshot() {
    let cfg = DirCfg::default();
    let planner = WithPresence::new(incident::IncidentPlanner::new(30, 4), cfg.clone());
    let mut state = PresenceState::new(incident::State::new(), &cfg);
    let held = state.snapshot();
    for (seq, u) in (1..=3u64).zip([1u32, 2, 3]) {
        let r = req(u, 1, T0, Op::Presence(register(5, &[Medic])));
        let out = planner.plan(&held, &r);
        state.apply(&entry(seq, &r, &out));
    }
    // Planning threads that hold the snapshot are not disturbed: presence is
    // not in it, so applying presence never copied it (decision 4).
    assert!(std::sync::Arc::ptr_eq(&held, &state.snapshot()));
    // Queries go to the directory, at the request's time.
    let q = req(
        9,
        1,
        T0 + 100,
        Op::Query(Query::Presence(PresenceQuery::Find {
            filter: PresenceFilter::InZone(ZoneId(5)),
            limit: 2,
        })),
    );
    let OpResult::Presence(PresenceAnswer::Users {
        records,
        matched,
        applied,
    }) = state.query(&q)
    else {
        panic!()
    };
    assert_eq!((records.len(), matched, applied), (2, 3, Seq(3)));
    let d = req(
        9,
        2,
        T0 + 100,
        Op::Query(Query::Presence(PresenceQuery::Digest)),
    );
    assert!(matches!(
        state.query(&d),
        OpResult::Presence(PresenceAnswer::Digest {
            records: 3,
            online: 3,
            ..
        })
    ));
    // Incident queries still reach the incident state.
    let i = req(9, 3, T0, Op::Query(Query::IncidentsInZone(ZoneId(5))));
    assert_eq!(state.query(&i), OpResult::Incidents(Vec::new()));
}

#[test]
fn changes_reach_the_event_sink() {
    use std::sync::{Arc, Mutex};
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = Arc::clone(&seen);
    let cfg = DirCfg::default();
    let mut state = PresenceState::new(incident::State::new(), &cfg)
        .with_sink(Box::new(move |c| s2.lock().unwrap().push(c)));
    let ops = [register(1, &[Medic]), move_to(2, &[Medic])];
    for (i, op) in ops.into_iter().enumerate() {
        let r = req(1, i as u64 + 1, T0 + i as u64, Op::Presence(op.clone()));
        let out = plan_presence(&cfg, &r, &op);
        state.apply(&entry(i as u64 + 1, &r, &out));
    }
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let directory::Change::Applied { op, applied, .. } = &seen[1] else {
        panic!()
    };
    assert_eq!(*op, "presence_move");
    assert_eq!(applied.moved, Some((ZoneId(1), ZoneId(2))));
}

#[test]
fn a_user_who_stops_refreshing_does_not_shorten_anyone_elses_lease() {
    // Two users; one goes silent without deregistering. The other must stay
    // online for as long as it keeps refreshing, however long that is.
    let mut n = Node::new();
    n.apply(&w(1, 7, 1, T0, register(3, &[Medic])));
    n.apply(&w(2, 7, 1, T0, register(3, &[Medic])));
    let mut t = T0;
    for s in 2..200 {
        t += 3_000;
        n.apply(&w(2, 7, s, t, refresh(3, &[Medic])));
    }
    assert_eq!(n.dir.records()[&user(2)].expires_at_ms, t + LEASE);
    assert_eq!(n.users(PresenceFilter::Online, t + 1), [2]);
}

#[test]
fn a_late_writer_cannot_be_applied_before_the_last_prune() {
    let mut n = Node::new();
    for u in 1..=3 {
        n.apply(&w(u, 7, 1, T0, register(3, &[Medic])));
    }
    let mut t = T0;
    for s in 2..60 {
        t += 3_000;
        for u in 1..=3 {
            n.apply(&w(u, 7, s, t, refresh(3, &[Medic])));
        }
    }
    n.other_entries(1_024 - n.seq % 1_024);
    // A request stamped long before the prune's cut, from a new user.
    assert_eq!(
        n.apply(&w(9, 1, 1, T0, register(3, &[Medic]))),
        Outcome::IgnoredPruned
    );
}
