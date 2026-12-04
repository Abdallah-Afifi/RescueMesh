//! Pending updates for offline peers (workstream B). Required cases 11–14:
//! holding, delivery after reconnection, obsolete and expired updates, and
//! the retention limit `R`. The first tests drive the store directly; the
//! rest run real processes and use the offline switch.

mod common;

use common::*;
use peer::PeerStatus;
use peer::pending::{DropReason, PendingStore};
use proto::ZoneId;
use proto::config::{Dissemination, P2pCfg};
use proto::peer::{ItemVersion, Payload, Update, UpdateId};
use std::time::Duration;

fn update(seq: u64, payload: Payload, version: ItemVersion, expires: u64) -> Update {
    Update {
        id: UpdateId {
            origin: user(0, 1),
            seq,
        },
        zone: ZoneId(1),
        hop: 1,
        hop_limit: 1,
        sent_at_ms: 0,
        expires_at_ms: expires,
        version,
        speculative: false,
        payload,
    }
}

#[test]
fn the_store_keeps_only_the_newest_version_of_an_item() {
    let mut s = PendingStore::new(10, 10, 60_000);
    let to = user(1, 1);
    assert!(
        s.hold(to, update(1, offer(5, 3), at(10), u64::MAX), 0, 0)
            .held
    );
    // A newer version replaces the held one.
    let o = s.hold(to, update(2, offer(5, 2), at(11), u64::MAX), 0, 1);
    assert!(o.held);
    assert_eq!(
        o.dropped,
        [(update(1, ack(0), at(0), 0).id, DropReason::Obsolete)]
    );
    // An older version arriving late is not held.
    let o = s.hold(to, update(3, offer(5, 9), at(9), u64::MAX), 0, 2);
    assert!(!o.held);
    assert_eq!(o.dropped[0].1, DropReason::Obsolete);
    // Concurrent offline versions (same log position, unordered vectors) are
    // both kept, so the receiver sees the conflict.
    let mut va = at(11);
    va.vv.insert("client1.0".into(), 1);
    let mut vb = at(11);
    vb.vv.insert("client1.7".into(), 1);
    assert!(s.hold(to, update(4, offer(5, 1), va, u64::MAX), 0, 3).held);
    assert!(s.hold(to, update(5, offer(5, 0), vb, u64::MAX), 0, 4).held);
    // The same update offered again (held by two senders) is not a drop.
    let again = s.hold(to, update(5, offer(5, 0), at(11), u64::MAX), 0, 5);
    assert_eq!(again, Default::default());
    let t = s.take(to, 0, 5);
    let seqs: Vec<u64> = t.updates.iter().map(|u| u.id.seq).collect();
    assert_eq!(seqs, [4, 5], "update 2 is older than both concurrent ones");
    assert_eq!(s.counts().dropped_obsolete, 3);
}

#[test]
fn the_store_drops_expired_updates_and_enforces_r_and_the_destination_cap() {
    let mut s = PendingStore::new(3, 2, 1_000);
    let to = user(1, 1);
    // Already expired: never held.
    assert!(!s.hold(to, update(1, ack(1), at(1), 50), 100, 0).held);
    for i in 2..=6 {
        s.hold(to, update(i, ack(i), at(1), 10_000), 100, i);
    }
    assert_eq!(s.held_for(to), 3, "R = 3");
    assert_eq!(s.counts().dropped_retention, 2);
    let kept: Vec<u64> = s
        .take(to, 100, 7)
        .updates
        .iter()
        .map(|u| u.id.seq)
        .collect();
    assert_eq!(kept, [4, 5, 6], "the oldest go first");
    // The item's expiry and the age limit both apply while held.
    s.hold(to, update(7, ack(7), at(1), 500), 100, 0);
    s.hold(to, update(8, ack(8), at(1), 10_000), 100, 0);
    let dropped = s.prune(600, 10);
    assert_eq!(dropped.len(), 1, "item 7 expired at 500");
    let dropped = s.prune(600, 1_000);
    assert_eq!(dropped.len(), 1, "item 8 held for the whole 1 s age limit");
    // At most two destinations.
    s.hold(user(1, 1), update(9, ack(9), at(1), 10_000), 100, 0);
    s.hold(user(1, 2), update(10, ack(10), at(1), 10_000), 100, 0);
    let o = s.hold(user(1, 3), update(11, ack(11), at(1), 10_000), 100, 0);
    assert_eq!(o.dropped, [(o.dropped[0].0, DropReason::Destinations)]);
    assert_eq!(s.counts().dropped_expired, 3);
}

async fn offline_peer(cfg: P2pCfg) -> Net {
    let net = Net::start(2, cfg).await;
    net.mesh(|_| ZoneId(1));
    wait_until("connected", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Up
            && net.nodes[1].peer_status(proc(0)) == PeerStatus::Up
    })
    .await;
    net.nodes[1].set_offline(true);
    net
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updates_for_an_offline_peer_are_held_and_delivered_when_it_says_hello() {
    let mut net = offline_peer(cfg(Dissemination::Direct, 3, 3)).await;
    let mut sent = Vec::new();
    for i in 0..5 {
        sent.push(
            net.nodes[0]
                .publish(user(0, 1), ZoneId(1), ack(i), at(1), false)
                .unwrap()
                .id,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_until("held for the offline user", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Down
            && net.nodes[0].held_for(user(1, 1)) == 5
    })
    .await;
    assert!(net.drain(Duration::from_millis(50)).await[1].is_empty());
    // An offline process may not publish either.
    assert_eq!(
        net.nodes[1].publish(user(1, 1), ZoneId(1), ack(99), at(1), false),
        Err(peer::PublishError::Offline)
    );

    net.nodes[1].set_offline(false);
    let got = net.drain(Duration::from_millis(1_000)).await;
    assert_eq!(ids(&got[1]), sent, "all five, in order, once");
    assert!(got[1].iter().all(|d| d.pending));
    assert_eq!(net.nodes[0].held(), 0);
    wait_until("delivery acknowledged", Duration::from_secs(2), || {
        net.nodes[0].stats().pending_delivered == 5
    })
    .await;
    let s = net.nodes[0].stats();
    assert_eq!((s.pending_held, s.pending_dropped()), (5, 0), "{s:?}");
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn obsolete_and_expired_updates_are_dropped_not_delivered() {
    let mut net = offline_peer(cfg(Dissemination::Direct, 3, 3)).await;
    let a = &net.nodes[0];
    a.publish(user(0, 1), ZoneId(1), offer(5, 3), at(10), false)
        .unwrap();
    wait_until("peer down", Duration::from_secs(3), || {
        a.peer_status(proc(1)) == PeerStatus::Down
    })
    .await;
    // A newer version of the same resource makes the held one obsolete.
    let newer = a
        .publish(user(0, 1), ZoneId(1), offer(5, 1), at(12), false)
        .unwrap();
    // An update whose time runs out while it is held.
    let wall = client::now_ms();
    a.publish_until(
        user(0, 1),
        ZoneId(1),
        ack(1),
        at(1),
        false,
        Some(wall + 300),
    )
    .unwrap();
    assert_eq!(a.held_for(user(1, 1)), 2);
    tokio::time::sleep(Duration::from_millis(1_400)).await; // a prune runs
    assert_eq!(a.held_for(user(1, 1)), 1);
    let s = a.stats();
    assert_eq!(
        (s.pending_dropped_obsolete, s.pending_dropped_expired),
        (1, 1),
        "{s:?}"
    );

    net.nodes[1].set_offline(false);
    let got = net.drain(Duration::from_millis(1_000)).await;
    assert_eq!(
        ids(&got[1]),
        [newer.id],
        "only the newest, unexpired version"
    );
    match &got[1][0].update.payload {
        Payload::ResourceOffer(r) => assert_eq!(r.available, 1),
        p => panic!("{p:?}"),
    }
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_most_r_updates_are_held_per_offline_user() {
    let mut c = cfg(Dissemination::Direct, 3, 3);
    c.retention = 4;
    let mut net = offline_peer(c).await;
    let a = &net.nodes[0];
    a.publish(user(0, 1), ZoneId(1), ack(0), at(1), false)
        .unwrap();
    wait_until("peer down", Duration::from_secs(3), || {
        a.peer_status(proc(1)) == PeerStatus::Down
    })
    .await;
    let mut ids_sent = Vec::new();
    for i in 1..=10 {
        ids_sent.push(
            a.publish(user(0, 1), ZoneId(1), ack(i), at(1), false)
                .unwrap()
                .id,
        );
    }
    assert_eq!(a.held_for(user(1, 1)), 4);
    let s = a.stats();
    assert_eq!(
        (s.pending_held, s.pending_dropped_retention),
        (11, 7),
        "{s:?}"
    );
    net.nodes[1].set_offline(false);
    let got = net.drain(Duration::from_millis(1_000)).await;
    assert_eq!(ids(&got[1]), ids_sent[6..], "the four newest");
    net.shutdown();
}
