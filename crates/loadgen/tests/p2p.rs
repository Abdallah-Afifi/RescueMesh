//! `rm-loadgen --p2p` end to end (design log DL-091): two worker processes
//! against three real cloud nodes register in the directory with their peer
//! listeners, publish committed reports and offers to each other's zones
//! directly, and acknowledge summaries; the nodes never receive the peer
//! payload.

use client::EventLog;
use directory::{DirCfg, PresenceState, WithPresence};
use incident::{IncidentPlanner, State};
use loadgen::params::{LoadParams, Mode};
use loadgen::worker::{self, WorkerArgs};
use node::runtime::{self, Node, NodeOpts, PlanSink, PoolFactory};
use node::{PlanPool, WorkerPool};
use proto::config::{
    ClusterCfg, Config, Dissemination, NodeAddr, P2pCfg, PlannerCfg, PresenceCfg, RunCfg,
};
use proto::{NodeId, Planner};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn config(log_dir: &Path) -> Config {
    // Below the ephemeral range, away from the other localhost tests.
    let base = 21_000 + (std::process::id() % 150) as u16 * 16;
    Config {
        run: RunCfg {
            run_id: "loadgen-p2p".into(),
            log_dir: log_dir.to_path_buf(),
            ..RunCfg::default()
        },
        cluster: ClusterCfg {
            nodes: (1..=3u8)
                .map(|i| NodeAddr {
                    id: NodeId(i),
                    host: "127.0.0.1".into(),
                    port: base + u16::from(i),
                    heartbeat_port: base + 4 + u16::from(i),
                })
                .collect(),
        },
        timeouts: Default::default(),
        score: Default::default(),
        policy: Default::default(),
        // Few zones, so both processes follow most of them.
        planner: PlannerCfg {
            zones: 4,
            ..PlannerCfg::default()
        },
        inject: Default::default(),
        client: Default::default(),
        presence: PresenceCfg {
            lease_ms: 6_000,
            refresh_ms: 2_000,
            ..PresenceCfg::default()
        },
        p2p: P2pCfg {
            strategy: Dissemination::Direct,
            ..P2pCfg::default()
        },
    }
}

fn start(cfg: &Config) -> Vec<Node> {
    cfg.validate().expect("valid test config");
    NodeId::ALL
        .iter()
        .map(|&id| {
            let planner: Arc<dyn Planner> = Arc::new(WithPresence::new(
                IncidentPlanner::from_config(cfg),
                DirCfg::from_config(cfg),
            ));
            let (capacity, replans) = (cfg.planner.queue_capacity, cfg.timeouts.max_replans);
            let factory: PoolFactory = Box::new(move |sink: PlanSink| {
                let on_planned = Arc::new(move |req, plan, us| sink.done(req, plan, us));
                Box::new(WorkerPool::with_parts(
                    2, capacity, replans, planner, on_planned,
                )) as Box<dyn PlanPool>
            });
            let state = PresenceState::new(State::new(), &DirCfg::from_config(cfg));
            let log = EventLog::create(
                &cfg.run.log_dir,
                &cfg.run.run_id,
                &format!("cloud{}", id.0),
                "node",
                Some(id),
            )
            .expect("node log");
            let opts = NodeOpts::new(id, cfg.clone(), 0x7000 + u32::from(id.0), Some(log));
            runtime::start(opts, Box::new(state), factory).expect("node starts")
        })
        .collect()
}

fn params() -> LoadParams {
    LoadParams {
        processes: 2,
        users: 8,
        mode: Mode::Open,
        rate: 40.0,
        think_ms: 0,
        duration_secs: 6,
        warmup_secs: 3,
        drain_secs: 3,
        seed: 5,
        mix: "report=60,offer=40".into(),
        max_inflight: 1000,
        presence: true,
        move_every_secs: 0.0,
        discover_every_secs: 0.0,
        offline_secs: 0.0,
        offline_every_secs: 0.0,
        offline_first_secs: None,
        cache_sync_secs: 2.0,
        offline_processes: None,
        claim_targets: 8,
        claim_lease_secs: 10.0,
        resolve_every_secs: 2.0,
        p2p: true,
        p2p_ack_permille: 500,
    }
}

fn events(path: &Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_workers_exchange_updates_directly_and_the_nodes_carry_none() {
    let dir = std::env::temp_dir().join(format!("rm-loadgen-p2p-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let cfg = config(&dir);
    let nodes = start(&cfg);
    let t = Instant::now();
    while !nodes.iter().all(|n| n.status().contains("\"Active\"")) {
        assert!(t.elapsed() < Duration::from_secs(10), "nodes not active");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let start_at_ms = client::now_ms() + 1_000;
    let run = |process| {
        worker::run(WorkerArgs {
            cfg: cfg.clone(),
            machine: 1,
            process,
            params: params(),
            start_at_ms,
        })
    };
    let (a, b) = tokio::join!(run(0), run(1));
    let (a, b) = (a.expect("worker 0"), b.expect("worker 1"));

    // Both published and received, directly, and sent bytes to each other.
    let logs = dir.join("loadgen-p2p");
    let mut kinds: BTreeMap<(u16, String), usize> = BTreeMap::new();
    let mut payloads: BTreeMap<String, usize> = BTreeMap::new();
    for p in 0..2u16 {
        for e in events(&logs.join(format!("client1-{p}.jsonl"))) {
            let k = e["kind"].as_str().unwrap_or("").to_owned();
            if k == "p2p_send" {
                *payloads
                    .entry(e["payload"].as_str().unwrap_or("").to_owned())
                    .or_default() += 1;
            }
            if k == "p2p_recv" {
                assert_ne!(e["outcome"], "duplicate", "direct fan-out sends one copy");
            }
            *kinds.entry((p, k)).or_default() += 1;
        }
    }
    for p in 0..2u16 {
        assert!(
            kinds.get(&(p, "p2p_send".into())).copied().unwrap_or(0) > 5,
            "{kinds:?}"
        );
        assert!(
            kinds.get(&(p, "p2p_recv".into())).copied().unwrap_or(0) > 5,
            "{kinds:?}"
        );
        assert!(
            kinds.get(&(p, "p2p_zones".into())).copied().unwrap_or(0) >= 1,
            "{kinds:?}"
        );
    }
    for p in ["incident_summary", "resource_offer", "acknowledgment"] {
        assert!(
            payloads.get(p).copied().unwrap_or(0) > 0,
            "no {p}: {payloads:?}"
        );
    }
    for s in [&a, &b] {
        assert!(
            s.peer["bytes_tx"] > 0 && s.peer["delivered_updates"] > 0,
            "{:?}",
            s.peer
        );
        assert!(s.cloud_tx_bytes > 0);
    }

    // The nodes handled no peer traffic: none logged a peer event. (The
    // lab sweep compares the nodes' bytes per client request with and
    // without the peer layer.)
    let peer_bytes = a.peer["bytes_tx"] + b.peer["bytes_tx"];
    let cloud_bytes = a.cloud_tx_bytes + b.cloud_tx_bytes;
    for i in 1..=3 {
        for e in events(&logs.join(format!("cloud{i}-node.jsonl"))) {
            let k = e["kind"].as_str().unwrap_or("");
            assert!(!k.starts_with("p2p_"), "a node logged {k}");
        }
    }
    assert!(
        peer_bytes > 0 && cloud_bytes > 0,
        "{peer_bytes} {cloud_bytes}"
    );
    drop(nodes);
    let _ = std::fs::remove_dir_all(&dir);
}
