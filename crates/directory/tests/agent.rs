//! The client's side: when to register, refresh, register again, move and
//! leave, and the discovery cache.

use directory::{Agent, DiscoveryCache};
use proto::{
    ClientId, Endpoint, PresenceFilter, PresenceInfo, PresenceOp, PresenceRecord, ResourceKind,
    Role, Version, ZoneId,
};

const LEASE: u64 = 10_000;
const REFRESH: u64 = 3_000;

fn agent() -> Agent {
    Agent::new(
        PresenceInfo {
            role: Role::Member,
            zone: ZoneId(2),
            endpoint: Endpoint {
                addr: "10.0.0.5:7100".into(),
            },
            capabilities: vec![ResourceKind::Volunteer],
        },
        LEASE,
        REFRESH,
    )
}

#[test]
fn registers_first_then_refreshes_inside_the_lease() {
    let mut a = agent();
    let op = a.due(1_000).unwrap();
    assert!(matches!(op, PresenceOp::Register { .. }));
    // Nothing more until the registration commits or a refresh interval passes.
    assert_eq!(a.due(1_500), None);
    a.committed(&op, 1_000);
    assert!(a.is_online(2_000));
    assert_eq!(a.due(3_999), None);
    assert!(matches!(a.due(4_000), Some(PresenceOp::Refresh { .. })));
    assert_eq!(a.due(4_100), None);
}

#[test]
fn registers_again_once_every_refresh_has_failed_for_a_whole_lease() {
    let mut a = agent();
    let op = a.due(0).unwrap();
    a.committed(&op, 1);
    // Refreshes at 3 s, 6 s and 9 s all fail.
    for t in [3_001, 6_001, 9_001] {
        assert!(matches!(a.due(t), Some(PresenceOp::Refresh { .. })));
    }
    assert!(!a.is_online(10_001));
    assert!(matches!(a.due(12_001), Some(PresenceOp::Register { .. })));
}

#[test]
fn a_move_carries_the_new_zone_and_leaving_stops_everything() {
    let mut a = agent();
    let op = a.due(0).unwrap();
    a.committed(&op, 0);
    let PresenceOp::Move { info, .. } = a.move_to(ZoneId(7), 1_000).unwrap() else {
        panic!()
    };
    assert_eq!(info.zone, ZoneId(7));
    assert_eq!(a.move_to(ZoneId(7), 1_100), None, "already there");
    // Later refreshes carry the new zone too.
    let Some(PresenceOp::Refresh { info, .. }) = a.due(4_000) else {
        panic!()
    };
    assert_eq!(info.zone, ZoneId(7));
    assert_eq!(a.leave(), PresenceOp::Deregister);
    assert_eq!(a.due(100_000), None);
    assert!(!a.is_online(4_500));
}

fn record(u: u32, expires_at_ms: u64) -> PresenceRecord {
    PresenceRecord {
        user: ClientId {
            machine: 1,
            process: 1,
            user: u,
        },
        incarnation: 1,
        role: Role::Responder,
        zone: ZoneId(2),
        endpoint: Endpoint { addr: "a:1".into() },
        capabilities: vec![],
        registered_at_ms: 0,
        refreshed_at_ms: 0,
        expires_at_ms,
        version: Version(1),
    }
}

#[test]
fn the_cache_answers_until_its_ttl_and_drops_expired_users() {
    let mut c = DiscoveryCache::new(1_000, 8);
    let q = PresenceFilter::InZone(ZoneId(2));
    assert_eq!(c.get(&q, 50, 0), None);
    c.put(q.clone(), vec![record(1, 500), record(2, 5_000)], 2, 0);
    let (r, matched) = c.get(&q, 50, 600).unwrap();
    assert_eq!((r.len(), matched), (1, 1), "user 1's lease ran out at 500");
    assert_eq!(c.get(&q, 50, 1_000), None, "too old");
    assert_eq!((c.hits, c.misses), (1, 2));
}

#[test]
fn the_cache_keeps_a_bounded_number_of_answers() {
    let mut c = DiscoveryCache::new(10_000, 2);
    for z in 0..5u16 {
        c.put(PresenceFilter::InZone(ZoneId(z)), vec![], 0, u64::from(z));
    }
    assert_eq!(c.len(), 2);
    assert!(c.get(&PresenceFilter::InZone(ZoneId(4)), 50, 10).is_some());
    assert!(c.get(&PresenceFilter::InZone(ZoneId(0)), 50, 10).is_none());
}

#[test]
fn a_cut_answer_does_not_answer_a_larger_query() {
    // Review finding (DL-085): asked for 1 of 3 users, then for 50.
    let mut c = DiscoveryCache::new(10_000, 8);
    let q = PresenceFilter::InZone(ZoneId(2));
    c.put(q.clone(), vec![record(1, 9_000)], 3, 0);
    assert_eq!(c.get(&q, 50, 10), None, "the cached answer was cut at 1");
    assert_eq!(c.get(&q, 1, 10).map(|(r, m)| (r.len(), m)), Some((1, 3)));
    // A complete answer serves any limit, cut to it.
    c.put(q.clone(), vec![record(1, 9_000), record(2, 9_000)], 2, 0);
    assert_eq!(c.get(&q, 50, 10).map(|(r, _)| r.len()), Some(2));
    assert_eq!(c.get(&q, 1, 10).map(|(r, m)| (r.len(), m)), Some((1, 2)));
}
