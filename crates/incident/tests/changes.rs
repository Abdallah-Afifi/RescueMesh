//! The catch-up read, `Query::ChangesSince` (design log DL-082): what a
//! client that was offline asks for when it reconnects.

use incident::State;
use proto::{
    Assignment, Category, Changes, ChangesSince, ClientId, Entry, EntryKind, Epoch, Incident,
    IncidentId, IncidentStatus, MAX_CHANGE_ITEMS, NodeId, Op, OpResult, Query, ReqId, Request,
    ResourceId, ResourceKind, ResourceOffer, Seq, Severity, StateMachine, Write, ZoneId,
};
use std::collections::{BTreeMap, BTreeSet};

const T0: u64 = 1_700_000_000_000;

fn id(user: u32, seq: u64) -> ReqId {
    ReqId {
        client: ClientId {
            machine: 1,
            process: 0,
            user,
        },
        incarnation: 7,
        seq,
    }
}

fn incident(i: IncidentId, zone: u16, at: u64, status: IncidentStatus) -> Incident {
    Incident {
        id: i,
        owner: i.client,
        category: Category::Flooding,
        zone: ZoneId(zone),
        severity: Severity(3),
        reported_at_ms: at,
        status,
        ttl_ms: 120_000,
        attachment: None,
    }
}

fn resource(r: ResourceId, zone: u16, at: u64, available: u32) -> ResourceOffer {
    ResourceOffer {
        id: r,
        owner: r.client,
        kind: ResourceKind::Medic,
        capacity: 4,
        available,
        zone: ZoneId(zone),
        expires_at_ms: at + 300_000,
        holds: Vec::new(),
    }
}

fn assignment(i: IncidentId, r: ResourceId, at: u64) -> Assignment {
    Assignment {
        incident: i,
        resource: r,
        units: 1,
        created_at_ms: at,
        expires_at_ms: at + 60_000,
    }
}

struct Log {
    state: State,
    seq: u64,
}

impl Log {
    fn new() -> Log {
        Log {
            state: State::new(),
            seq: 0,
        }
    }

    fn put(&mut self, writes: Vec<Write>) -> Seq {
        self.seq += 1;
        self.state.apply(&Entry {
            seq: Seq(self.seq),
            epoch: Epoch(1),
            kind: EntryKind::Result {
                req: id(999, self.seq),
                executor: NodeId(1),
                writes,
                result: OpResult::Accepted,
            },
        });
        Seq(self.seq)
    }

    fn noop(&mut self) -> Seq {
        self.seq += 1;
        self.state.apply(&Entry {
            seq: Seq(self.seq),
            epoch: Epoch(1),
            kind: EntryKind::Noop,
        });
        Seq(self.seq)
    }

    fn since(&self, zones: &[u16], after: u64, limit: u32) -> Changes {
        let q = ChangesSince {
            zones: zones.iter().map(|&z| ZoneId(z)).collect(),
            after: Seq(after),
            limit,
        };
        self.state.changes_since(&q, T0)
    }
}

fn ids(c: &Changes) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    out.extend(c.incidents.iter().map(|(i, _)| format!("i{}", i.id)));
    out.extend(c.resources.iter().map(|(r, _)| format!("r{}", r.id)));
    out.extend(
        c.assignments
            .iter()
            .map(|(a, _)| format!("a{}-{}", a.incident, a.resource)),
    );
    out
}

#[test]
fn from_zero_everything_in_the_zones_and_nothing_else() {
    let mut log = Log::new();
    let (i1, i2, r1, r2) = (id(1, 1), id(2, 1), id(3, 1), id(4, 1));
    log.put(vec![Write::PutIncident(incident(
        i1,
        5,
        T0,
        IncidentStatus::Open,
    ))]);
    log.put(vec![Write::PutIncident(incident(
        i2,
        6,
        T0,
        IncidentStatus::Open,
    ))]);
    log.put(vec![Write::PutResource(resource(r1, 5, T0, 4))]);
    log.put(vec![Write::PutResource(resource(r2, 6, T0, 4))]);
    let c = log.since(&[5], 0, 100);
    assert_eq!(c.incidents.len(), 1);
    assert_eq!(c.incidents[0].0.id, i1);
    assert_eq!(c.resources.len(), 1);
    assert_eq!(c.resources[0].0.id, r1);
    assert!(c.complete);
    assert_eq!(c.upto, Seq(4));
    let both = log.since(&[5, 6, 5], 0, 100);
    assert_eq!(ids(&both).len(), 4);
}

#[test]
fn an_assignment_belongs_to_its_incidents_zone() {
    let mut log = Log::new();
    let (i, r) = (id(1, 1), id(2, 1));
    log.put(vec![Write::PutResource(resource(r, 9, T0, 4))]);
    // A plan writes the assignment before the incident it assigns.
    log.put(vec![
        Write::PutAssignment(assignment(i, r, T0)),
        Write::PutResource(resource(r, 9, T0, 3)),
        Write::PutIncident(incident(i, 2, T0, IncidentStatus::Assigned)),
    ]);
    let c = log.since(&[2], 0, 100);
    assert_eq!(c.assignments.len(), 1, "{c:?}");
    assert_eq!(c.incidents.len(), 1);
    assert!(c.resources.is_empty(), "the resource is in zone 9");
    assert_eq!(log.since(&[9], 0, 100).resources[0].0.available, 3);
}

#[test]
fn an_item_appears_once_at_its_last_write() {
    let mut log = Log::new();
    let r = id(1, 1);
    let first = log.put(vec![Write::PutResource(resource(r, 3, T0, 4))]);
    log.noop();
    let second = log.put(vec![Write::PutResource(resource(r, 3, T0, 2))]);
    let all = log.since(&[3], 0, 100);
    assert_eq!(all.resources.len(), 1);
    assert_eq!(all.resources[0].0.available, 2);
    // Its version is the log position of that last write.
    assert_eq!(all.resources[0].1, second);
    // Asked from between the two writes: the newer one.
    assert_eq!(log.since(&[3], first.0, 100).resources.len(), 1);
    // Asked from the last write on: nothing.
    let none = log.since(&[3], second.0, 100);
    assert!(ids(&none).is_empty());
    assert!(none.complete);
    assert_eq!(none.upto, second);
}

#[test]
fn a_complete_answer_is_current_to_the_last_applied_entry() {
    let mut log = Log::new();
    log.put(vec![Write::PutResource(resource(id(1, 1), 3, T0, 4))]);
    log.noop();
    let last = log.noop();
    let c = log.since(&[3], 0, 100);
    assert!(c.complete);
    assert_eq!(c.upto, last);
    // A client that saw a later position from another node is never sent back.
    let ahead = log.since(&[3], 50, 100);
    assert!(ahead.complete);
    assert_eq!(ahead.upto, Seq(50));
}

#[test]
fn pages_never_split_one_entry_and_add_up_to_the_whole() {
    let mut log = Log::new();
    for k in 0..20u64 {
        // Three writes per entry, all in zone 1.
        let (i, r) = (id(1, k + 1), id(2, k + 1));
        log.put(vec![
            Write::PutResource(resource(r, 1, T0, 3)),
            Write::PutIncident(incident(i, 1, T0, IncidentStatus::Assigned)),
            Write::PutAssignment(assignment(i, r, T0)),
        ]);
    }
    let whole = ids(&log.since(&[1], 0, 1_000));
    assert_eq!(whole.len(), 60);
    for limit in [1, 2, 3, 4, 7, 59] {
        let mut after = 0;
        let mut got = BTreeSet::new();
        for _ in 0..100 {
            let page = log.since(&[1], after, limit);
            let n = ids(&page).len();
            assert_eq!(n % 3, 0, "an entry was split at limit {limit}");
            assert!(n >= 3, "every page makes progress");
            for x in ids(&page) {
                assert!(got.insert(x), "returned twice at limit {limit}");
            }
            assert!(page.upto.0 > after);
            after = page.upto.0;
            if page.complete {
                break;
            }
        }
        assert_eq!(got, whole, "limit {limit}");
    }
}

#[test]
fn the_limit_is_capped() {
    let mut log = Log::new();
    let n = u64::from(MAX_CHANGE_ITEMS) + 10;
    for k in 0..n {
        log.put(vec![Write::PutResource(resource(id(1, k + 1), 0, T0, 1))]);
    }
    let c = log.since(&[0], 0, u32::MAX);
    assert_eq!(c.resources.len(), MAX_CHANGE_ITEMS as usize);
    assert!(!c.complete);
    let rest = log.since(&[0], c.upto.0, u32::MAX);
    assert_eq!(rest.resources.len(), 10);
    assert!(rest.complete);
}

#[test]
fn answered_through_the_state_machine_interface() {
    let mut log = Log::new();
    log.put(vec![Write::PutIncident(incident(
        id(1, 1),
        4,
        T0,
        IncidentStatus::Open,
    ))]);
    let req = Request {
        id: id(50, 1),
        sent_at_ms: T0,
        op: Op::Query(Query::ChangesSince(ChangesSince {
            zones: vec![ZoneId(4)],
            after: Seq(0),
            limit: 10,
        })),
    };
    let OpResult::Changes(c) = log.state.query(&req) else {
        panic!("not a Changes answer");
    };
    assert_eq!(c.incidents.len(), 1);
}

#[test]
fn an_incident_past_its_ttl_is_returned_as_expired() {
    let mut log = Log::new();
    let i = id(1, 1);
    log.put(vec![Write::PutIncident(incident(
        i,
        4,
        T0 - 200_000,
        IncidentStatus::Open,
    ))]);
    let c = log.since(&[4], 0, 10);
    assert_eq!(c.incidents[0].0.status, IncidentStatus::Expired);
}

/// Random writes, rewrites and pruning against a model that remembers each
/// item's last write: every answer, from every starting point, must match.
#[test]
fn matches_a_model_through_random_writes_and_pruning() {
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |n: u64| {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng % n
    };
    let mut log = Log::new();
    // item key -> (zone, last write seq); incident zone for assignments.
    let mut model: BTreeMap<String, (u16, u64)> = BTreeMap::new();
    let mut zone_of: BTreeMap<IncidentId, u16> = BTreeMap::new();
    let mut clock = T0;
    let mut pruned = 0;
    for step in 0..3_000u64 {
        clock += 100;
        let user = next(40) as u32;
        let key = id(user, next(5) + 1);
        let zone = (next(6)) as u16;
        let seq = log.seq + 1;
        match next(4) {
            0 => {
                let z = *zone_of.entry(key).or_insert(zone);
                log.put(vec![Write::PutIncident(incident(
                    key,
                    z,
                    clock,
                    IncidentStatus::Open,
                ))]);
                model.insert(format!("i{key}"), (z, seq));
            }
            1 => {
                // Resources keep their zone too.
                let z = (user % 6) as u16;
                let mut r = resource(key, z, clock, (next(4)) as u32);
                // Some leases are short, so pruning removes them.
                if next(3) == 0 {
                    r.expires_at_ms = clock + 1_000;
                }
                log.put(vec![Write::PutResource(r)]);
                model.insert(format!("r{key}"), (z, seq));
            }
            2 => {
                if let Some((&i, &z)) = zone_of
                    .iter()
                    .nth(next(zone_of.len().max(1) as u64) as usize)
                {
                    let r = id(user + 100, 1);
                    // An assignment to an incident already pruned has no
                    // zone, so no catch-up read can ask for it.
                    let known = log.state.incidents().contains_key(&i);
                    log.put(vec![Write::PutAssignment(assignment(i, r, clock))]);
                    if known {
                        model.insert(format!("a{i}-{r}"), (z, seq));
                    } else {
                        model.remove(&format!("a{i}-{r}"));
                    }
                } else {
                    log.noop();
                }
            }
            _ => {
                log.noop();
            }
        }
        if step % 500 == 499 {
            // Drop from the model what the state itself pruned (read from
            // its own maps, not from the answer under test).
            let st = &log.state;
            let before = model.len();
            model.retain(|k, _| {
                match k.as_bytes()[0] {
                    b'i' => st.incidents().keys().any(|i| format!("i{i}") == *k),
                    // Kept while the assignment lives, even after its incident.
                    b'a' => st
                        .assignments()
                        .keys()
                        .any(|(i, r)| format!("a{i}-{r}") == *k),
                    _ => {
                        let snap = st.snapshot();
                        snap.resources.keys().any(|r| format!("r{r}") == *k)
                    }
                }
            });
            pruned += before - model.len();
            // Pruned items are gone from the index too.
            assert_eq!(log.state.indexed_changes(), model.len());
            for after in (0..log.seq).step_by(97) {
                for zones in [&[0u16][..], &[1, 4][..], &[0, 1, 2, 3, 4, 5][..]] {
                    let mut got = BTreeSet::new();
                    let mut from = after;
                    loop {
                        let page = log.since(zones, from, 50);
                        got.extend(ids(&page));
                        from = page.upto.0;
                        if page.complete {
                            break;
                        }
                    }
                    let want: BTreeSet<String> = model
                        .iter()
                        .filter(|(_, (z, s))| zones.contains(z) && *s > after)
                        .map(|(k, _)| k.clone())
                        .collect();
                    assert_eq!(got, want, "after {after}, zones {zones:?}");
                }
            }
        }
    }
    assert!(pruned > 100, "pruning must have run: {pruned} items pruned");
}

#[test]
fn more_zones_than_allowed_are_refused_not_cut() {
    let log = Log::new();
    let req = Request {
        id: id(50, 1),
        sent_at_ms: T0,
        op: Op::Query(Query::ChangesSince(ChangesSince {
            zones: (0..65).map(ZoneId).collect(),
            after: Seq(0),
            limit: 10,
        })),
    };
    assert!(matches!(log.state.query(&req), OpResult::Refused(_)));
    // Duplicates do not count.
    let req = Request {
        op: Op::Query(Query::ChangesSince(ChangesSince {
            zones: (0..200).map(|z| ZoneId(z % 64)).collect(),
            after: Seq(0),
            limit: 10,
        })),
        ..req
    };
    assert!(matches!(log.state.query(&req), OpResult::Changes(_)));
}
