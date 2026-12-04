#![recursion_limit = "256"]
//! `rm-peer-bench`: measures the peer layer alone (workstream B's sweep:
//! delivery latency and ratio, duplicate rate, forwarding overhead, gossip
//! against direct fan-out, pending updates for offline peers).
//!
//! N client processes run in this one OS process, each a real `PeerNode`
//! with its own listener and TCP connections on the loopback interface.
//! Process `p` hosts one user that follows zone `p mod Z`; every process
//! learns every zone's users as a discovery answer would give them (the
//! cloud path of discovery is exercised by `crates/peer/tests/cloud.rs`, so
//! this tool isolates the peer protocol). Updates are published at a fixed
//! rate by random processes into their own zone. Latency is measured with
//! one monotonic clock, from publish to delivery, in microseconds.
//!
//! ```sh
//! rm-peer-bench run --procs 24 --zones 3 --strategy gossip --fanout 3 --hops 3
//! rm-peer-bench sweep --out results/summary/p2p
//! ```

use clap::{Parser, Subcommand, ValueEnum};
use client::rng::Rng;
use peer::{PeerNode, PeerOpts};
use proto::config::{Dissemination, P2pCfg};
use proto::peer::{ItemVersion, Payload, ProcId, UpdateId};
use proto::{ClientId, IncidentId, ZoneId};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(about = "Measure peer-to-peer dissemination on one machine")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// One configuration, one seed; prints one JSON line.
    Run(RunArgs),
    /// The workstream B sweep; writes runs.jsonl and summary.md to --out.
    Sweep {
        #[arg(long, default_value = "results/summary/p2p")]
        out: PathBuf,
        #[arg(long, default_value_t = 3)]
        seeds: u64,
        /// Updates per run.
        #[arg(long, default_value_t = 600)]
        updates: u32,
    },
}

#[derive(Clone, Copy, ValueEnum, Debug)]
enum Strategy {
    Gossip,
    Direct,
}

#[derive(Parser, Clone, Debug)]
struct RunArgs {
    #[arg(long, default_value_t = 24)]
    procs: u16,
    #[arg(long, default_value_t = 3)]
    zones: u16,
    #[arg(long, value_enum, default_value = "gossip")]
    strategy: Strategy,
    #[arg(long, default_value_t = 3)]
    fanout: u32,
    #[arg(long, default_value_t = 3)]
    hops: u8,
    #[arg(long, default_value_t = 600)]
    updates: u32,
    /// Updates per second, over all processes.
    #[arg(long, default_value_t = 300.0)]
    rate: f64,
    /// Share of processes switched offline during the middle third.
    #[arg(long, default_value_t = 0.0)]
    offline: f64,
    #[arg(long, default_value_t = 1)]
    seed: u64,
}

/// One delivery: receiving process, update, latency in µs, from pending.
type Received = (u16, UpdateId, u64, bool);

fn proc(p: u16) -> ProcId {
    ProcId {
        machine: 1,
        process: p,
    }
}

fn user(p: u16) -> ClientId {
    ClientId {
        machine: 1,
        process: p,
        user: 1,
    }
}

fn percentile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[i]
}

async fn run(a: &RunArgs) -> serde_json::Value {
    let cfg = P2pCfg {
        strategy: match a.strategy {
            Strategy::Gossip => Dissemination::Gossip,
            Strategy::Direct => Dissemination::Direct,
        },
        fanout: a.fanout,
        hops: a.hops,
        peer_timeout_ms: 1_000,
        reconnect_min_ms: 200,
        reconnect_max_ms: 1_000,
        ..P2pCfg::default()
    };
    let zone_of = |p: u16| ZoneId(p % a.zones);
    let mut nodes = Vec::new();
    let mut rxs = Vec::new();
    for p in 0..a.procs {
        let mut o = PeerOpts::new(proc(p), "127.0.0.1:0", cfg.clone());
        o.seed = a.seed * 1_000 + u64::from(p);
        o.log_receipts = false;
        let (n, rx) = PeerNode::start(o).await.expect("listener");
        nodes.push(n);
        rxs.push(rx);
    }
    let mut by_zone: BTreeMap<ZoneId, Vec<(ClientId, String)>> = BTreeMap::new();
    for (p, n) in nodes.iter().enumerate() {
        let p = p as u16;
        by_zone
            .entry(zone_of(p))
            .or_default()
            .push((user(p), n.listen_addr().to_owned()));
    }
    for n in &nodes {
        for (z, us) in &by_zone {
            n.learn_zone(*z, us);
        }
    }
    for (p, n) in nodes.iter().enumerate() {
        n.subscribe(user(p as u16), &[zone_of(p as u16)]);
    }
    tokio::time::sleep(Duration::from_millis(500)).await; // connections up

    // Deliveries: (receiver, id) -> latency in µs.
    let published: Arc<Mutex<HashMap<UpdateId, Instant>>> = Arc::default();
    let got: Arc<Mutex<Vec<Received>>> = Arc::default();
    let mut readers = Vec::new();
    for (p, mut rx) in rxs.into_iter().enumerate() {
        let (published, got) = (published.clone(), got.clone());
        readers.push(tokio::spawn(async move {
            while let Some(d) = rx.recv().await {
                let us = published
                    .lock()
                    .unwrap()
                    .get(&d.update.id)
                    .map_or(0, |t| t.elapsed().as_micros() as u64);
                got.lock()
                    .unwrap()
                    .push((p as u16, d.update.id, us, d.pending));
            }
        }));
    }
    let base: Vec<_> = nodes.iter().map(|n| n.stats()).collect();

    let mut rng = Rng::new(a.seed);
    let n_off = ((f64::from(a.procs) * a.offline).round() as u16).min(a.procs - 1);
    let offline: Vec<u16> = {
        let mut all: Vec<u16> = (0..a.procs).collect();
        for i in 0..all.len() {
            let j = i + rng.below((all.len() - i) as u64) as usize;
            all.swap(i, j);
        }
        all.truncate(usize::from(n_off));
        all
    };
    let (third, two_thirds) = (a.updates / 3, 2 * a.updates / 3);
    let gap = Duration::from_secs_f64(1.0 / a.rate);
    let start = Instant::now();
    let mut expected = 0u64;
    let mut ids = Vec::new();
    let mut next_seq: HashMap<u16, u64> = HashMap::new();
    for i in 0..a.updates {
        if i == third {
            for &p in &offline {
                nodes[usize::from(p)].set_offline(true);
            }
        }
        if i == two_thirds {
            for &p in &offline {
                nodes[usize::from(p)].set_offline(false);
            }
        }
        let off_now = i >= third && i < two_thirds;
        let p = loop {
            let p = rng.below(u64::from(a.procs)) as u16;
            if !(off_now && offline.contains(&p)) {
                break p;
            }
        };
        let z = zone_of(p);
        let at = start + gap * i;
        tokio::time::sleep_until(at.into()).await;
        let payload = Payload::Acknowledgment {
            incident: IncidentId {
                client: user(p),
                incarnation: 1,
                seq: u64::from(i),
            },
            by: user(p),
            note: "x".repeat(64),
        };
        // Ids are the origin's own counter from 1, so the publish time is
        // recorded before the first copy can possibly arrive.
        let seq = next_seq.entry(p).or_insert(0u64);
        *seq += 1;
        let id = UpdateId {
            origin: user(p),
            seq: *seq,
        };
        published.lock().unwrap().insert(id, Instant::now());
        let r = nodes[usize::from(p)]
            .publish(user(p), z, payload, ItemVersion::default(), false)
            .expect("online");
        assert_eq!(r.id, id);
        ids.push(r.id);
        expected += by_zone[&z].len() as u64 - 1;
    }
    // Long enough for detection, probes and pending delivery after the
    // offline window, and for the last retransmissions.
    let drain = if n_off > 0 { 4_000 } else { 1_500 };
    tokio::time::sleep(Duration::from_millis(drain)).await;
    let elapsed = start.elapsed().as_secs_f64();
    let stats: Vec<_> = nodes
        .iter()
        .zip(&base)
        .map(|(n, b)| {
            let s = n.stats();
            let mut d = s;
            d.update_sends = s.update_sends - b.update_sends;
            d.forwarded = s.forwarded - b.forwarded;
            d.updates_received = s.updates_received - b.updates_received;
            d.duplicates = s.duplicates - b.duplicates;
            d.bytes_tx = s.bytes_tx - b.bytes_tx;
            d.retransmits = s.retransmits - b.retransmits;
            d.hop_sum = s.hop_sum - b.hop_sum;
            d.delivered_updates = s.delivered_updates - b.delivered_updates;
            d.pending_held = s.pending_held - b.pending_held;
            d.pending_delivered = s.pending_delivered - b.pending_delivered;
            d.pending_dropped_obsolete = s.pending_dropped_obsolete - b.pending_dropped_obsolete;
            d.pending_dropped_retention = s.pending_dropped_retention - b.pending_dropped_retention;
            d.pending_dropped_expired = s.pending_dropped_expired - b.pending_dropped_expired;
            d.pending_dropped_destinations =
                s.pending_dropped_destinations - b.pending_dropped_destinations;
            d.peers_down = s.peers_down - b.peers_down;
            d
        })
        .collect();
    let held_left: usize = nodes.iter().map(PeerNode::held).sum();
    for n in &nodes {
        n.shutdown();
    }
    for r in readers {
        r.abort();
    }

    let got = got.lock().unwrap().clone();
    let mut uniq = HashSet::new();
    let mut app_dups = 0u64;
    let mut lat: Vec<u64> = Vec::new();
    let mut lat_pending: Vec<u64> = Vec::new();
    let mut per_update: HashMap<UpdateId, u64> = HashMap::new();
    for (p, id, us, pending) in &got {
        if !uniq.insert((*p, *id)) {
            app_dups += 1;
            continue;
        }
        *per_update.entry(*id).or_default() += 1;
        if *pending {
            lat_pending.push(*us);
        } else {
            lat.push(*us);
        }
    }
    lat.sort_unstable();
    lat_pending.sort_unstable();
    let delivered = uniq.len() as u64;
    let sum = |f: fn(&peer::StatsSnapshot) -> u64| stats.iter().map(f).sum::<u64>();
    let sends = sum(|s| s.update_sends);
    let received = sum(|s| s.updates_received);
    let dups = sum(|s| s.duplicates);
    let hops = sum(|s| s.hop_sum);
    let fresh = sum(|s| s.delivered_updates).max(1);
    let max_sends = stats.iter().map(|s| s.update_sends).max().unwrap_or(0);
    let full = ids
        .iter()
        .filter(|id| {
            let z = zone_of(id.origin.process);
            per_update.get(id).copied().unwrap_or(0) == by_zone[&z].len() as u64 - 1
        })
        .count();
    json!({
        "strategy": format!("{:?}", a.strategy).to_lowercase(),
        "procs": a.procs, "zones": a.zones, "fanout": a.fanout, "hops": a.hops,
        "updates": a.updates, "rate": a.rate, "offline_procs": n_off, "seed": a.seed,
        "expected": expected, "delivered": delivered,
        "delivery_ratio": delivered as f64 / expected.max(1) as f64,
        "updates_fully_delivered": full as f64 / f64::from(a.updates),
        "app_duplicates": app_dups,
        "latency_us_p50": percentile(&lat, 0.5), "latency_us_p95": percentile(&lat, 0.95),
        "latency_us_p99": percentile(&lat, 0.99), "latency_us_max": lat.last().copied().unwrap_or(0),
        "pending_latency_ms_p50": percentile(&lat_pending, 0.5) / 1_000,
        "update_sends": sends,
        "sends_per_update": sends as f64 / f64::from(a.updates),
        "sends_per_delivery": sends as f64 / delivered.max(1) as f64,
        "max_sends_one_process": max_sends,
        "origin_sends_per_update": (sends - sum(|s| s.forwarded)) as f64 / f64::from(a.updates),
        "copies_received": received, "duplicates": dups,
        "duplicate_rate": dups as f64 / received.max(1) as f64,
        "mean_hops": hops as f64 / fresh as f64,
        "hop_max": stats.iter().map(|s| s.hop_max).max().unwrap_or(0),
        "forwarded": sum(|s| s.forwarded),
        "retransmits": sum(|s| s.retransmits),
        "peer_bytes_tx": sum(|s| s.bytes_tx),
        "peer_bytes_per_delivery": sum(|s| s.bytes_tx) as f64 / delivered.max(1) as f64,
        "pending_held": sum(|s| s.pending_held),
        "pending_delivered": sum(|s| s.pending_delivered),
        "pending_dropped": sum(|s| s.pending_dropped()),
        "pending_dropped_retention": sum(|s| s.pending_dropped_retention),
        "pending_dropped_obsolete": sum(|s| s.pending_dropped_obsolete),
        "pending_dropped_expired": sum(|s| s.pending_dropped_expired),
        "pending_held_left": held_left,
        "peers_down": sum(|s| s.peers_down),
        "elapsed_s": elapsed,
    })
}

fn configs(updates: u32) -> Vec<(String, RunArgs)> {
    let base = RunArgs {
        procs: 24,
        zones: 3,
        strategy: Strategy::Gossip,
        fanout: 3,
        hops: 3,
        updates,
        rate: 300.0,
        offline: 0.0,
        seed: 1,
    };
    let mut v = Vec::new();
    for procs in [24u16, 48] {
        v.push((
            format!("n{procs}-direct"),
            RunArgs {
                procs,
                strategy: Strategy::Direct,
                ..base.clone()
            },
        ));
        for (f, h) in [(1, 3), (2, 2), (2, 3), (3, 2), (3, 3), (4, 3)] {
            v.push((
                format!("n{procs}-gossip-f{f}-h{h}"),
                RunArgs {
                    procs,
                    fanout: f,
                    hops: h,
                    ..base.clone()
                },
            ));
        }
    }
    // One large zone: 63 subscribers per update, where the origin's cost
    // under direct fan-out grows with the zone and under gossip does not.
    for (name, s, f, h) in [
        ("direct", Strategy::Direct, 3, 3),
        ("gossip-f3-h3", Strategy::Gossip, 3, 3),
        ("gossip-f4-h3", Strategy::Gossip, 4, 3),
        ("gossip-f8-h2", Strategy::Gossip, 8, 2),
    ] {
        v.push((
            format!("n64-z1-{name}"),
            RunArgs {
                procs: 64,
                zones: 1,
                strategy: s,
                fanout: f,
                hops: h,
                ..base.clone()
            },
        ));
    }
    for (name, s) in [
        ("direct", Strategy::Direct),
        ("gossip-f3-h3", Strategy::Gossip),
    ] {
        v.push((
            format!("n24-{name}-offline25"),
            RunArgs {
                strategy: s,
                offline: 0.25,
                ..base.clone()
            },
        ));
    }
    v
}

fn mean(xs: &[f64]) -> f64 {
    xs.iter().sum::<f64>() / xs.len().max(1) as f64
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run(a) => println!("{}", run(&a).await),
        Cmd::Sweep {
            out,
            seeds,
            updates,
        } => {
            std::fs::create_dir_all(&out).expect("output directory");
            let mut runs = std::fs::File::create(out.join("runs.jsonl")).expect("runs.jsonl");
            let mut rows: Vec<(String, Vec<serde_json::Value>)> = Vec::new();
            for (name, args) in configs(updates) {
                let mut results = Vec::new();
                for seed in 1..=seeds {
                    let a = RunArgs {
                        seed,
                        ..args.clone()
                    };
                    let mut r = run(&a).await;
                    r["config"] = json!(name);
                    eprintln!("{name} seed {seed}: {r}");
                    writeln!(runs, "{r}").expect("write");
                    results.push(r);
                }
                rows.push((name, results));
            }
            let mut md = String::new();
            md.push_str(&format!(
                "# Peer dissemination sweep (`rm-peer-bench sweep`)\n\n\
                 Loopback, one machine; {updates} updates per run at 300/s; \
                 {seeds} seeds per configuration; means over seeds.\n\n\
                 | Configuration | Delivery ratio | Fully delivered | Latency p50 / p99 (ms) | \
                 Copies per update | Origin copies per update | Copies per delivery | \
                 Duplicate rate | Mean hops | Peer bytes per delivery | Pending held / delivered |\n\
                 |---|---|---|---|---|---|---|---|---|---|---|\n"
            ));
            for (name, rs) in &rows {
                let g = |k: &str| {
                    mean(
                        &rs.iter()
                            .map(|r| r[k].as_f64().unwrap_or(0.0))
                            .collect::<Vec<_>>(),
                    )
                };
                md.push_str(&format!(
                    "| {name} | {:.4} | {:.3} | {:.2} / {:.2} | {:.2} | {:.2} | {:.3} | {:.3} | {:.2} | {:.0} | {:.0} / {:.0} |\n",
                    g("delivery_ratio"),
                    g("updates_fully_delivered"),
                    g("latency_us_p50") / 1_000.0,
                    g("latency_us_p99") / 1_000.0,
                    g("sends_per_update"),
                    g("origin_sends_per_update"),
                    g("sends_per_delivery"),
                    g("duplicate_rate"),
                    g("mean_hops"),
                    g("peer_bytes_per_delivery"),
                    g("pending_held"),
                    g("pending_delivered"),
                ));
            }
            std::fs::write(out.join("summary.md"), &md).expect("summary.md");
            print!("{md}");
        }
    }
}
