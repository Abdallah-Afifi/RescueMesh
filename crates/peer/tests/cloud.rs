//! The peer layer with the real cloud (workstream B with A, C and E): three
//! nodes built exactly as `rm-node` builds them, over real sockets; client
//! processes that register their peer listener as their presence endpoint,
//! discover each other through the replicated directory, and then exchange
//! updates directly.
//!
//! Checks the plan's "done when" for workstream B on one machine: the
//! nodes' own byte and request counters show that no peer payload passed
//! through the cloud; and the offline switch of workstream E silences the
//! peer layer too, with held updates delivered after reconnection.

use client::offline::OfflineManager;
use client::{EventLog, Middleware, Presence};
use directory::{DirCfg, PresenceState, WithPresence};
use incident::{IncidentPlanner, State};
use node::runtime::{self, Node, NodeOpts, PlanSink, PoolFactory};
use node::{PlanPool, WorkerPool};
use peer::discovery::{discover_zone, endpoint};
use peer::{PeerNode, PeerOpts, PeerStatus};
use proto::config::{ClusterCfg, Config, Dissemination, NodeAddr, P2pCfg, PresenceCfg, RunCfg};
use proto::peer::{ItemVersion, Payload, ProcId};
use proto::{
    Category, ClientId, Incident, IncidentStatus, NodeId, Planner, PresenceInfo, ReqId, Role,
    Severity, ZoneId,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn config(test_no: u16, log_dir: &Path) -> Config {
    // Below Linux's ephemeral range (32768 and up), so no client socket or
    // peer listener of this test can take a node's port first.
    let base = 24_000 + (std::process::id() % 200) as u16 * 40 + test_no * 8;
    Config {
        run: RunCfg {
            run_id: format!("peer-cloud-{test_no}"),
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
        planner: Default::default(),
        inject: Default::default(),
        client: Default::default(),
        presence: PresenceCfg {
            lease_ms: 6_000,
            refresh_ms: 2_000,
            // Short, so a retried discovery asks a node again.
            cache_ms: 50,
            ..PresenceCfg::default()
        },
        p2p: P2pCfg {
            strategy: Dissemination::Direct,
            retransmit_ms: 50,
            ack_delay_ms: 10,
            peer_timeout_ms: 600,
            reconnect_min_ms: 100,
            reconnect_max_ms: 400,
            ..P2pCfg::default()
        },
    }
}

/// Three nodes wired as `crates/node/src/main.rs` wires them, each with
/// its event log, so their `resource_sample` counters can be read.
fn start(cfg: &Config) -> Vec<(Node, Arc<EventLog>)> {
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
            let opts = NodeOpts::new(id, cfg.clone(), 0x5000 + u32::from(id.0), Some(log.clone()));
            (
                runtime::start(opts, Box::new(state), factory).expect("node starts"),
                log,
            )
        })
        .collect()
}

fn field(status: &str, key: &str) -> String {
    let v: serde_json::Value = serde_json::from_str(status).unwrap_or_default();
    match v.get(key) {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(x) => x.to_string(),
        None => String::new(),
    }
}

fn settled(nodes: &[(Node, Arc<EventLog>)]) -> bool {
    let s: Vec<String> = nodes.iter().map(|(n, _)| n.status()).collect();
    let coord = field(&s[0], "coordinator");
    coord != "null"
        && s.iter().all(|x| {
            field(x, "coordinator") == coord
                && field(x, "status") == "Active"
                && field(x, "active") == "[1,2,3]"
        })
}

async fn wait_until(what: &str, max: Duration, mut cond: impl FnMut() -> bool) {
    let t = Instant::now();
    while t.elapsed() < max {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out after {max:?} waiting for: {what}");
}

/// The node's latest `resource_sample`: (TCP bytes received, client
/// requests received), from its event log.
#[derive(Debug, Clone, Copy)]
struct NodeCounters {
    tcp_rx: u64,
    tcp_tx: u64,
    client_reqs: u64,
}

fn node_counters(log: &EventLog) -> NodeCounters {
    let text = std::fs::read_to_string(log.path()).unwrap_or_default();
    let last = text
        .lines()
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .rfind(|v| v["kind"] == "resource_sample" && v["scope"] == "node")
        .expect("a node resource sample");
    let g = |k: &str| last[k].as_u64().unwrap_or(0);
    NodeCounters {
        tcp_rx: g("net_rx_bytes") - g("udp_rx_bytes"),
        tcp_tx: g("net_tx_bytes") - g("udp_tx_bytes"),
        client_reqs: g("client_reqs"),
    }
}

fn user(machine: u16, u: u32) -> ClientId {
    ClientId {
        machine,
        process: 0,
        user: u,
    }
}

/// One client process: its middleware, its peer listener, and one user
/// registered in `zone` with the listener as its endpoint.
struct Proc {
    mw: Middleware,
    peer: PeerNode,
    rx: tokio::sync::mpsc::UnboundedReceiver<peer::Delivery>,
    presence: Arc<Presence>,
}

async fn client_process(cfg: &Config, machine: u16, zone: ZoneId) -> Proc {
    let mw = Middleware::start(cfg, None, 0x900 + u32::from(machine));
    assert!(mw.wait_connected(Duration::from_secs(5)).await);
    let mut o = PeerOpts::new(
        ProcId {
            machine,
            process: 0,
        },
        "127.0.0.1:0",
        cfg.p2p.clone(),
    );
    o.seed = u64::from(machine);
    let (peer, rx) = PeerNode::start(o).await.unwrap();
    let u = user(machine, 1);
    peer.subscribe(u, &[zone]);
    let presence = Arc::new(Presence::new(
        Arc::new(mw.client(u)),
        PresenceInfo {
            role: Role::Responder,
            zone,
            endpoint: endpoint(&peer),
            capabilities: vec![],
        },
        &cfg.presence,
        None,
    ));
    presence.register().await.expect("registered");
    Proc {
        mw,
        peer,
        rx,
        presence,
    }
}

/// Discovery until `n` users are listed in `zone`. A read is answered from
/// the first node's applied state, which may trail the last commit by one
/// replication round (DL-019), so a registration just committed can be
/// missing from the first answer.
async fn discover_all(p: &Proc, zone: ZoneId, n: usize) {
    let t = Instant::now();
    loop {
        let got = discover_zone(&p.peer, &p.presence, zone, 100)
            .await
            .unwrap();
        if got == n {
            return;
        }
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "{got} of {n} users listed in {zone:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn summary(machine: u16, n: u64) -> Payload {
    Payload::IncidentSummary(Incident {
        id: ReqId {
            client: user(machine, 1),
            incarnation: 1,
            seq: n,
        },
        owner: user(machine, 1),
        category: Category::MedicalAssistance,
        zone: ZoneId(3),
        severity: Severity(4),
        reported_at_ms: client::now_ms(),
        status: IncidentStatus::Open,
        ttl_ms: 600_000,
        // About 2 KB of test attachment metadata per update, so the payload
        // would stand out in the nodes' byte counters if it passed there.
        attachment: Some("x".repeat(2_000)),
    })
}

fn tmp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("rm-peer-{name}-{}", std::process::id()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_found_through_the_directory_exchange_updates_without_the_cloud() {
    let dir = tmp("cloud");
    let cfg = config(0, &dir);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        let t = Instant::now();
        while !settled(&nodes) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "nodes did not settle"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    let mut a = client_process(&cfg, 1, ZoneId(3)).await;
    let mut b = client_process(&cfg, 2, ZoneId(3)).await;
    let mut c = client_process(&cfg, 3, ZoneId(3)).await;

    // Discovery goes through the cloud: who is in zone 3, and where.
    for p in [&a, &b, &c] {
        discover_all(p, ZoneId(3), 3).await;
    }

    // From here on, the cloud must see none of the peer traffic.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let before: Vec<NodeCounters> = nodes.iter().map(|(_, l)| node_counters(l)).collect();
    let cloud_tx_before: Vec<u64> = [&a, &b, &c]
        .iter()
        .map(|p| {
            p.mw.net()
                .stats()
                .tx_bytes
                .load(std::sync::atomic::Ordering::Relaxed)
        })
        .collect();

    const UPDATES: u64 = 200;
    for i in 0..UPDATES {
        let r = a
            .peer
            .publish(
                user(1, 1),
                ZoneId(3),
                summary(1, i),
                ItemVersion::default(),
                false,
            )
            .unwrap();
        assert_eq!(r.targets, 2, "direct fan-out to b and c");
    }
    let mut got = (0, 0);
    let t = Instant::now();
    while (got.0 < UPDATES || got.1 < UPDATES) && t.elapsed() < Duration::from_secs(10) {
        while b.rx.try_recv().is_ok() {
            got.0 += 1;
        }
        while c.rx.try_recv().is_ok() {
            got.1 += 1;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(got, (UPDATES, UPDATES), "every update reached both peers");
    while a.rx.try_recv().is_ok() {}

    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let after: Vec<NodeCounters> = nodes.iter().map(|(_, l)| node_counters(l)).collect();
    let cloud_tx_after: Vec<u64> = [&a, &b, &c]
        .iter()
        .map(|p| {
            p.mw.net()
                .stats()
                .tx_bytes
                .load(std::sync::atomic::Ordering::Relaxed)
        })
        .collect();
    let peer_tx = a.peer.stats().bytes_tx;
    let peer_rx = b.peer.stats().bytes_rx + c.peer.stats().bytes_rx;
    eprintln!("peer bytes: sent by A {peer_tx}, received by B and C {peer_rx}");
    for (i, (x, y)) in before.iter().zip(&after).enumerate() {
        eprintln!(
            "node {}: TCP rx +{} B, TCP tx +{} B, client requests +{}",
            i + 1,
            y.tcp_rx - x.tcp_rx,
            y.tcp_tx - x.tcp_tx,
            y.client_reqs - x.client_reqs
        );
        assert_eq!(
            y.client_reqs,
            x.client_reqs,
            "no request reached node {}",
            i + 1
        );
        // Node-to-node bookkeeping goes on; the payload (> 800 KB) does not.
        assert!(
            (y.tcp_rx - x.tcp_rx) * 50 < peer_tx,
            "node {} received {} B of TCP while peers sent {peer_tx} B",
            i + 1,
            y.tcp_rx - x.tcp_rx
        );
    }
    let cloud_delta: Vec<u64> = cloud_tx_before
        .iter()
        .zip(&cloud_tx_after)
        .map(|(x, y)| y - x)
        .collect();
    eprintln!("client-to-cloud bytes during the exchange: {cloud_delta:?}");
    assert_eq!(cloud_delta, [0, 0, 0]);
    assert!(peer_tx > UPDATES * 2 * 2_000, "{peer_tx}");

    for p in [&a, &b, &c] {
        p.peer.shutdown();
        p.mw.shutdown();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_offline_switch_of_the_middleware_also_silences_the_peer_layer() {
    let dir = tmp("offline");
    let cfg = config(1, &dir);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        let t = Instant::now();
        while !settled(&nodes) {
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "nodes did not settle"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    let a = client_process(&cfg, 1, ZoneId(4)).await;
    let mut b = client_process(&cfg, 2, ZoneId(4)).await;
    // B's process obeys workstream E's switch, for the cloud and for peers.
    let m = Arc::new(OfflineManager::new("client2.0", [ZoneId(4)], None, None));
    b.mw.attach_offline_manager(m.clone());
    b.peer.attach_offline_gate(m.clone());
    for p in [&a, &b] {
        discover_all(p, ZoneId(4), 2).await;
    }
    a.peer.subscribe(user(1, 1), &[ZoneId(4)]);
    wait_until("peers up", Duration::from_secs(3), || {
        a.peer.peer_status(ProcId {
            machine: 2,
            process: 0,
        }) == PeerStatus::Up
    })
    .await;

    b.mw.go_offline();
    assert!(b.peer.is_offline());
    let mut sent = Vec::new();
    for i in 0..3 {
        sent.push(
            a.peer
                .publish(
                    user(1, 1),
                    ZoneId(4),
                    summary(1, i),
                    ItemVersion::default(),
                    false,
                )
                .unwrap()
                .id,
        );
    }
    wait_until("held for the offline user", Duration::from_secs(3), || {
        a.peer.held_for(user(2, 1)) == 3
    })
    .await;
    assert!(
        b.rx.try_recv().is_err(),
        "nothing reached the offline process"
    );

    // Reconnect as workstream E does: catch up with the cloud, replay, go
    // online. The peer layer resumes as soon as the link leaves Offline.
    let reader = b.mw.client(user(2, 2));
    b.mw.reconnect(&reader).await.expect("reconnected");
    let mut got = Vec::new();
    let t = Instant::now();
    while got.len() < 3 && t.elapsed() < Duration::from_secs(5) {
        while let Ok(d) = b.rx.try_recv() {
            assert!(d.pending);
            got.push(d.update.id);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(got, sent, "held updates delivered after reconnection");
    assert_eq!(a.peer.held(), 0);

    for p in [&a, &b] {
        p.peer.shutdown();
        p.mw.shutdown();
    }
    let _ = std::fs::remove_dir_all(&dir);
}
