//! Zone subscriptions and bounded dissemination over real sockets
//! (workstream B). Required cases 6–10 and 15 of the test plan.

mod common;

use common::*;
use proto::ZoneId;
use proto::config::Dissemination;
use proto::peer::UpdateId;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updates_reach_the_subscribers_of_their_zone_only() {
    let mut net = Net::start(8, cfg(Dissemination::Direct, 3, 3)).await;
    // Even processes follow zone 1, odd ones zone 2.
    net.mesh(|p| ZoneId(1 + p % 2));
    // Process 1 also follows zone 1 explicitly, through a subscription.
    net.nodes[1].subscribe(user(1, 1), &[ZoneId(1), ZoneId(2)]);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let r = net.nodes[0]
        .publish(user(0, 1), ZoneId(1), ack(1), at(1), false)
        .unwrap();
    let got = net.drain(Duration::from_millis(500)).await;
    for (p, ds) in got.iter().enumerate() {
        let expect = p != 0 && (p % 2 == 0 || p == 1);
        assert_eq!(ds.len(), usize::from(expect), "process {p}: {:?}", ids(ds));
        if expect {
            assert_eq!(ds[0].update.id, r.id);
        }
    }
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicates_are_suppressed_so_every_process_delivers_once() {
    // Large fan-out over a small group: many copies arrive twice or more.
    let mut net = Net::start(6, cfg(Dissemination::Gossip, 5, 4)).await;
    net.mesh(|_| ZoneId(3));
    let mut sent = Vec::new();
    for i in 0..10u16 {
        let p = i % 6;
        sent.push(
            net.nodes[usize::from(p)]
                .publish(user(p, 1), ZoneId(3), ack(u64::from(i)), at(1), false)
                .unwrap()
                .id,
        );
    }
    let got = net.drain(Duration::from_millis(800)).await;
    for (p, ds) in got.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for d in ds {
            assert!(
                seen.insert(d.update.id),
                "process {p} got {} twice",
                d.update.id
            );
        }
        let own = sent
            .iter()
            .filter(|id| id.origin.process == p as u16)
            .count();
        assert_eq!(seen.len(), 10 - own, "process {p}");
    }
    let dups: u64 = net.nodes.iter().map(|n| n.stats().duplicates).sum();
    assert!(dups > 0, "the test must actually produce duplicates");
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_hop_limit_bounds_how_far_an_update_travels() {
    // A line: each process knows only the next one, fan-out 1, h = 3.
    let mut net = Net::start(6, cfg(Dissemination::Gossip, 1, 3)).await;
    for p in 0..6u16 {
        net.nodes[usize::from(p)].subscribe(user(p, 1), &[ZoneId(4)]);
        if p < 5 {
            let next = &net.nodes[usize::from(p) + 1];
            net.nodes[usize::from(p)].learn_zone(
                ZoneId(4),
                &[(user(p + 1, 1), next.listen_addr().to_owned())],
            );
        }
    }
    net.nodes[0]
        .publish(user(0, 1), ZoneId(4), ack(1), at(1), false)
        .unwrap();
    let got = net.drain(Duration::from_millis(800)).await;
    let reached: Vec<usize> = got.iter().map(Vec::len).collect();
    assert_eq!(reached, [0, 1, 1, 1, 0, 0], "hops 1, 2, 3 and no further");
    assert_eq!(got[3][0].update.hop, 3);
    assert_eq!(net.nodes[3].stats().forwarded, 0, "hop limit reached at 3");
    assert_eq!(net.nodes[2].stats().forwarded, 1);
    net.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fan_out_limits_every_sender_to_f_endpoints() {
    let (n, f, h) = (12u16, 2u32, 3u8);
    let mut net = Net::start(n, cfg(Dissemination::Gossip, f, h)).await;
    net.mesh(|_| ZoneId(5));
    let r = net.nodes[0]
        .publish(user(0, 1), ZoneId(5), ack(1), at(1), false)
        .unwrap();
    assert_eq!(r.targets, f as usize, "origin sends to exactly f");
    let got = net.drain(Duration::from_millis(800)).await;
    let mut hops = BTreeSet::new();
    for (p, node) in net.nodes.iter().enumerate() {
        let s = node.stats();
        assert!(
            s.forwarded <= u64::from(f),
            "process {p} forwarded {}",
            s.forwarded
        );
        for d in &got[p] {
            hops.insert(d.update.hop);
        }
    }
    assert!(hops.iter().all(|&x| x <= h), "{hops:?}");
    let sends: u64 = net.nodes.iter().map(|x| x.stats().update_sends).sum();
    let bound = (0..u32::from(h))
        .map(|k| u64::from(f).pow(k + 1))
        .sum::<u64>();
    assert!(sends <= bound, "{sends} copies, bound {bound}");
    net.shutdown();
}

/// The same world under both strategies: what each costs and delivers.
async fn run(strategy: Dissemination, n: u16, updates: u16) -> (u64, u64, u64, usize, usize) {
    let mut net = Net::start(n, cfg(strategy, 3, 3)).await;
    net.mesh(|_| ZoneId(6));
    for i in 0..updates {
        let p = i % n;
        net.nodes[usize::from(p)]
            .publish(user(p, 1), ZoneId(6), ack(u64::from(i)), at(1), false)
            .unwrap();
    }
    let got = net.drain(Duration::from_millis(1_000)).await;
    let s: Vec<_> = net.nodes.iter().map(|x| x.stats()).collect();
    let sends = s.iter().map(|x| x.update_sends).sum();
    let fwd = s.iter().map(|x| x.forwarded).sum();
    let dups = s.iter().map(|x| x.duplicates).sum();
    let delivered = got.iter().map(Vec::len).sum();
    let expected = usize::from(updates) * usize::from(n - 1);
    net.shutdown();
    (sends, fwd, dups, delivered, expected)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn direct_fan_out_and_gossip_behave_as_designed() {
    let (n, updates) = (10u16, 20u16);
    let (d_sends, d_fwd, d_dups, d_deliv, expected) = run(Dissemination::Direct, n, updates).await;
    assert_eq!(d_sends, u64::from(updates) * u64::from(n - 1));
    assert_eq!((d_fwd, d_dups), (0, 0), "direct never forwards");
    assert_eq!(d_deliv, expected, "direct reaches every subscriber");

    let (g_sends, g_fwd, g_dups, g_deliv, _) = run(Dissemination::Gossip, n, updates).await;
    assert!(g_fwd > 0, "gossip forwards");
    // f = 3, h = 3: at most 3 + 9 + 27 copies per update.
    assert!(g_sends <= u64::from(updates) * 39, "{g_sends}");
    assert!(g_deliv <= expected);
    assert!(
        g_deliv * 100 >= expected * 80,
        "gossip reached {g_deliv} of {expected}"
    );
    eprintln!(
        "direct: {d_sends} sends, {d_deliv}/{expected} delivered; \
         gossip: {g_sends} sends ({g_fwd} forwards, {g_dups} duplicates), {g_deliv}/{expected}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_peers_exchanging_updates_never_storm() {
    let (n, f, h) = (16u16, 3u32, 3u8);
    let mut net = Net::start(n, cfg(Dissemination::Gossip, f, h)).await;
    net.mesh(|p| ZoneId(10 + p % 2));
    let mut origins: BTreeMap<UpdateId, ZoneId> = BTreeMap::new();
    for i in 0..120u16 {
        let p = i % n;
        let z = ZoneId(10 + (i / n) % 2);
        let r = net.nodes[usize::from(p)]
            .publish(user(p, 1), z, ack(u64::from(i)), at(1), false)
            .unwrap();
        origins.insert(r.id, z);
        if i % 16 == 15 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let got = net.drain(Duration::from_millis(1_500)).await;
    let mut per_update: BTreeMap<UpdateId, usize> = BTreeMap::new();
    for (p, ds) in got.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for d in ds {
            assert!(
                seen.insert(d.update.id),
                "process {p}: {} twice",
                d.update.id
            );
            assert_eq!(d.update.zone, ZoneId(10 + p as u16 % 2), "wrong zone");
            *per_update.entry(d.update.id).or_default() += 1;
        }
    }
    let s: Vec<_> = net.nodes.iter().map(|x| x.stats()).collect();
    let sends: u64 = s.iter().map(|x| x.update_sends).sum();
    let bound = origins.len() as u64 * (u64::from(f) + 9 + 27);
    assert!(
        sends <= bound,
        "{sends} copies for {} updates",
        origins.len()
    );
    for x in &s {
        assert!(x.hop_max <= u64::from(h));
    }
    let delivered: usize = per_update.values().sum();
    // Each zone has 8 processes: 7 receivers per update.
    let expected = origins.len() * 7;
    eprintln!(
        "{} updates: {sends} copies sent ({:.2} per update), {delivered}/{expected} deliveries",
        origins.len(),
        sends as f64 / origins.len() as f64
    );
    assert!(delivered * 100 >= expected * 80, "{delivered}/{expected}");
    net.shutdown();
}
