//! Peer transport over real sockets (workstream B): connection, direct
//! exchange, acknowledgment, retransmission, failure detection and
//! recovery. Required cases 1–5 of the workstream B test plan.

mod common;

use common::*;
use peer::PeerStatus;
use proto::ZoneId;
use proto::config::Dissemination;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_peers_connect_and_exchange_hellos() {
    let net = Net::start(2, cfg(Dissemination::Direct, 3, 3)).await;
    net.mesh(|_| ZoneId(1));
    // Nothing is sent until there is something to say; a subscription is.
    net.nodes[0].subscribe(user(0, 1), &[ZoneId(1)]);
    wait_until("both peers up", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Up
            && net.nodes[1].peer_status(proc(0)) == PeerStatus::Up
    })
    .await;
    let (a, b) = (net.nodes[0].stats(), net.nodes[1].stats());
    assert!(a.connects >= 1 && b.connects >= 1, "{a:?} {b:?}");
    assert!(a.msgs_received >= 1, "B's hello reached A");
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_direct_message_is_delivered_once_and_acknowledged() {
    let mut net = Net::start(2, cfg(Dissemination::Direct, 3, 3)).await;
    net.mesh(|_| ZoneId(1));
    let r = net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(1), at(1), false)
        .unwrap();
    assert_eq!(r.targets, 1);
    let got = net.drain(Duration::from_millis(400)).await;
    assert_eq!(got[1].len(), 1, "B got it once");
    let d = &got[1][0];
    assert_eq!(d.users, [user(1, 1)]);
    assert_eq!(d.update.id, r.id);
    assert_eq!(d.update.hop, 1);
    assert!(!d.pending);
    assert!(
        d.latency_ms >= 0 && d.latency_ms < 1_000,
        "{}",
        d.latency_ms
    );
    // Acknowledged: nothing is retransmitted, nothing is held.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let a = net.nodes[0].stats();
    assert_eq!(a.retransmits, 0, "{a:?}");
    assert_eq!(net.nodes[0].held(), 0);
    assert_eq!(net.nodes[0].peer_status(proc(1)), PeerStatus::Up);
    assert!(net.nodes[1].stats().bare_acks + net.nodes[1].stats().msgs_sent >= 1);
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_acknowledgment_causes_retransmission_and_exactly_once_delivery() {
    let mut net = Net::start(2, cfg(Dissemination::Direct, 3, 3)).await;
    net.mesh(|_| ZoneId(1));
    net.nodes[0].subscribe(user(0, 1), &[ZoneId(1)]);
    wait_until("connected", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Up
    })
    .await;
    // B drops everything for 300 ms: shorter than the peer timeout.
    net.nodes[1].set_offline(true);
    net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(7), at(1), false)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(net.nodes[1].stats().dropped_offline >= 1);
    net.nodes[1].set_offline(false);
    let got = net.drain(Duration::from_millis(600)).await;
    assert_eq!(got[1].len(), 1, "delivered once, after a resend");
    let a = net.nodes[0].stats();
    assert!(a.retransmits >= 1, "{a:?}");
    assert_eq!(a.peers_down, 0, "never declared unreachable");
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_peer_is_detected_by_timeout_and_recovers() {
    let net = Net::start(2, cfg(Dissemination::Direct, 3, 3)).await;
    net.mesh(|_| ZoneId(1));
    net.nodes[0].subscribe(user(0, 1), &[ZoneId(1)]);
    wait_until("connected", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Up
    })
    .await;
    net.nodes[1].set_offline(true);
    net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(1), at(1), false)
        .unwrap();
    let detected = wait_until("B declared unreachable", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Down
    })
    .await;
    // peer_timeout_ms is 600: detection is close to it, never much before.
    assert!(
        detected >= Duration::from_millis(500) && detected < Duration::from_millis(1_500),
        "{detected:?}"
    );
    assert_eq!(net.nodes[0].stats().peers_down, 1);
    // The unacknowledged update was not lost: it is held for B's user.
    assert_eq!(net.nodes[0].held_for(user(1, 1)), 1);
    net.nodes[1].set_offline(false);
    wait_until("B back up", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(1)) == PeerStatus::Up
    })
    .await;
    assert_eq!(net.nodes[0].stats().peers_up, 1);
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_process_that_died_is_unreachable_and_its_updates_are_held() {
    let net = Net::start(3, cfg(Dissemination::Direct, 3, 3)).await;
    net.mesh(|_| ZoneId(1));
    net.nodes[0].subscribe(user(0, 1), &[ZoneId(1)]);
    wait_until("connected", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(2)) == PeerStatus::Up
    })
    .await;
    net.nodes[2].shutdown(); // listener and connections gone
    tokio::time::sleep(Duration::from_millis(50)).await;
    for i in 0..3 {
        net.nodes[0]
            .publish(user(0, 1), ZoneId(1), ack(i), at(1), false)
            .unwrap();
    }
    wait_until("dead peer unreachable", Duration::from_secs(3), || {
        net.nodes[0].peer_status(proc(2)) == PeerStatus::Down
    })
    .await;
    assert_eq!(net.nodes[0].peer_status(proc(1)), PeerStatus::Up);
    assert_eq!(net.nodes[0].held_for(user(2, 1)), 3);
    assert_eq!(net.nodes[0].held_for(user(1, 1)), 0);
    // Once Down, new updates for it are held at once, not sent.
    let r = net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(9), at(1), false)
        .unwrap();
    assert_eq!((r.targets, r.held), (1, 1));
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_back_from_a_short_silence_is_resent_to_at_once_not_marked_down() {
    // B goes offline for 1.5 s, shorter than the 3 s timeout. A's backed-off
    // retransmissions fall at 0.2, 0.6, 1.4 and 3.0 s; B's hello on return
    // must make A resend at once, so B gets the update well before 3 s and
    // A never marks it Down (DL-091).
    // The default timings: a 3 s timeout, retransmissions from 200 ms.
    let defaults = proto::config::P2pCfg {
        strategy: Dissemination::Direct,
        ..proto::config::P2pCfg::default()
    };
    let mut net = Net::start(2, defaults).await;
    net.mesh(|_| ZoneId(1));
    net.drain(Duration::from_millis(300)).await;
    net.nodes[1].set_offline(true);
    let r = net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(1), at(1), false)
        .unwrap();
    assert_eq!(r.targets, 1);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    net.nodes[1].set_offline(false);
    let got = net.drain(Duration::from_millis(1_000)).await;
    assert_eq!(got[1].len(), 1, "B got it once, within 1 s of returning");
    assert_eq!(net.nodes[0].stats().peers_down, 0, "never marked Down");
    net.shutdown();
}
