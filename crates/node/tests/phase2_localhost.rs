//! Phase 2 end to end on one machine (workstream A; design log DL-086):
//! three nodes built exactly as `rm-node` builds them (the incident planner
//! with the directory's branch, the incident state with the directory beside
//! it, the planning pool), over real TCP and UDP sockets, driven by the real
//! client middleware and `client::Presence`. The operator channel is used
//! exactly as `rm-ctl directory` uses it.
//!
//! Checks the plan's "done when" for workstream A: the three nodes report
//! the same directory at the same log position during churn and after a
//! node is silenced and rejoins; and the catch-up read a reconnecting client
//! uses.

use client::{Middleware, Presence};
use directory::{DirCfg, PresenceState, WithPresence};
use incident::{IncidentPlanner, State};
use node::runtime::{self, Node, NodeOpts, PlanSink, PoolFactory};
use node::{PlanPool, WorkerPool};
use proto::config::{ClusterCfg, Config, NodeAddr, PresenceCfg, RunCfg};
use proto::{
    Category, Changes, ChangesSince, ClientId, Endpoint, NodeId, Op, OpResult, Planner,
    PresenceFilter, PresenceInfo, ResourceKind, Role, Seq, Severity, ZoneId,
};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn config(test_no: u16) -> Config {
    // Distinct ports per test and process, below runtime_localhost's and
    // below Linux's ephemeral range (32768 and up), where a client's
    // outgoing connection in a parallel test could take a node's port.
    let base = 9_000 + (std::process::id() % 290) as u16 * 40 + test_no * 8;
    Config {
        run: RunCfg {
            run_id: format!("p2-{test_no}"),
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
            // Short, so a test sees refreshes; still within the rules.
            lease_ms: 6_000,
            refresh_ms: 2_000,
            ..PresenceCfg::default()
        },
        p2p: Default::default(),
    }
}

/// Three nodes wired as `crates/node/src/main.rs` wires them.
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
            let opts = NodeOpts::new(id, cfg.clone(), 0x2000 + u32::from(id.0), None);
            runtime::start(opts, Box::new(state), factory).expect("node starts")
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

fn wait_until(what: &str, max: Duration, mut cond: impl FnMut() -> bool) -> Duration {
    let t = Instant::now();
    while t.elapsed() < max {
        if cond() {
            return t.elapsed();
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out after {max:?} waiting for: {what}");
}

fn settled(nodes: &[Node]) -> bool {
    let s: Vec<String> = nodes.iter().map(Node::status).collect();
    let coord = field(&s[0], "coordinator");
    coord != "null"
        && s.iter().all(|x| {
            field(x, "coordinator") == coord
                && field(x, "view") != "0"
                && field(x, "status") == "Active"
                && field(x, "active") == "[1,2,3]"
        })
}

/// `rm-ctl`'s operator channel.
fn operator(cfg: &Config, node: NodeId, line: &str) -> String {
    let n = cfg.node(node).unwrap();
    let mut s = TcpStream::connect((n.host.as_str(), n.port)).unwrap();
    s.write_all(b"RMO1").unwrap();
    writeln!(s, "{line}").unwrap();
    let mut out = String::new();
    BufReader::new(s).read_line(&mut out).unwrap();
    out.trim().to_owned()
}

#[derive(Debug, Clone, PartialEq)]
struct Digest {
    applied: u64,
    online: u64,
    hash: String,
    checkpoints: Vec<(u64, String)>,
}

fn digest(cfg: &Config, node: NodeId) -> Digest {
    let line = operator(cfg, node, "directory");
    let v: serde_json::Value =
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("{node}: {line}"));
    Digest {
        applied: v["applied"].as_u64().unwrap(),
        online: v["online"].as_u64().unwrap(),
        hash: v["hash"].as_str().unwrap().to_owned(),
        checkpoints: v["checkpoints"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| (c[0].as_u64().unwrap(), c[1].as_str().unwrap().to_owned()))
            .collect(),
    }
}

/// Waits until the three nodes are at one applied position, then returns
/// their digests (equal or not).
fn digests_at_rest(cfg: &Config) -> Vec<Digest> {
    let mut out = Vec::new();
    wait_until("all three at one position", Duration::from_secs(10), || {
        out = NodeId::ALL.iter().map(|&n| digest(cfg, n)).collect();
        out.iter().all(|d| d.applied == out[0].applied)
    });
    out
}

fn info(zone: u16, caps: Vec<ResourceKind>) -> PresenceInfo {
    PresenceInfo {
        role: Role::Responder,
        zone: ZoneId(zone),
        endpoint: Endpoint {
            addr: "client1.0:0".into(),
        },
        capabilities: caps,
    }
}

fn presences(mw: &Middleware, cfg: &Config, n: u32) -> Vec<Arc<Presence>> {
    (0..n)
        .map(|u| {
            let id = ClientId {
                machine: 1,
                process: 0,
                user: u,
            };
            let caps = if u % 4 == 0 {
                vec![ResourceKind::Medic]
            } else {
                vec![]
            };
            Arc::new(Presence::new(
                Arc::new(mw.client(id)),
                info((u % 10) as u16, caps),
                &cfg.presence,
                None,
            ))
        })
        .collect()
}

async fn register_all(ps: &[Arc<Presence>]) {
    let mut tasks = Vec::new();
    for p in ps {
        let p = p.clone();
        tasks.push(tokio::spawn(async move { p.register().await }));
    }
    for t in tasks {
        t.await.unwrap().expect("registered");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_register_through_the_log_and_every_node_holds_the_same_directory() {
    let cfg = config(0);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        wait_until("settled", Duration::from_secs(10), || settled(&nodes))
    });
    let mw = Middleware::start(&cfg, None, 0xA1);
    assert!(mw.wait_connected(Duration::from_secs(5)).await);
    let ps = presences(&mw, &cfg, 200);
    register_all(&ps).await;
    // Reads come from whichever node answers first, from its applied state,
    // so they can trail the last commit by one replication round (DL-019).
    // Compare once all three have applied everything.
    let ds = tokio::task::block_in_place(|| digests_at_rest(&cfg));
    assert!(ds.iter().all(|d| d.hash == ds[0].hash), "{ds:?}");
    assert!(ds.iter().all(|d| d.online == 200), "{ds:?}");

    // Discovery from any node, through the real middleware.
    let zone3 = ps[0]
        .discover(PresenceFilter::InZone(ZoneId(3)), 500)
        .await
        .unwrap();
    assert_eq!(zone3.len(), 20, "users 3, 13, ..., 193");
    let medics = ps[1]
        .discover(
            PresenceFilter::InZoneWithCapability(ZoneId(0), ResourceKind::Medic),
            500,
        )
        .await
        .unwrap();
    assert_eq!(medics.len(), 10, "users 0, 20, ..., 180");
    // The operator's view (`rm-ctl find`): the same answer from every node.
    for n in NodeId::ALL {
        let a = operator(&cfg, n, "find zone 0 cap medic");
        let v: serde_json::Value = serde_json::from_str(&a).unwrap_or_else(|_| panic!("{a}"));
        assert_eq!(v["matched"], 10, "{n}: {a}");
        assert_eq!(v["users"].as_array().unwrap().len(), 10);
    }
    assert!(operator(&cfg, NodeId(1), "find zone x").starts_with("error"));
    // Whatever a client puts in its endpoint cannot break the operator's
    // one-line JSON (second review, DL-085).
    let odd = Presence::new(
        Arc::new(mw.client(ClientId {
            machine: 1,
            process: 0,
            user: 999,
        })),
        PresenceInfo {
            endpoint: Endpoint {
                addr: "x\"y\\z\nw:1".into(),
            },
            ..info(7, vec![ResourceKind::Generator])
        },
        &cfg.presence,
        None,
    );
    odd.register().await.unwrap();
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    let now = client::now_ms();
    for n in NodeId::ALL {
        let a = operator(&cfg, n, &format!("find zone 7 cap generator at {now}"));
        let v: serde_json::Value = serde_json::from_str(&a).unwrap_or_else(|_| panic!("{a}"));
        assert_eq!(v["users"][0]["endpoint"], "x\"y\\z\nw:1", "{a}");
    }
    // Judged at a time after every lease ran out: nobody.
    let late = operator(
        &cfg,
        NodeId(1),
        &format!("find online at {}", now + 3_600_000),
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&late).unwrap()["matched"],
        0
    );
    mw.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_silenced_during_presence_churn_rejoins_with_the_same_directory() {
    let cfg = config(1);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        wait_until("settled", Duration::from_secs(10), || settled(&nodes))
    });
    let mw = Middleware::start(&cfg, None, 0xA2);
    assert!(mw.wait_connected(Duration::from_secs(5)).await);
    let ps = presences(&mw, &cfg, 150);
    register_all(&ps).await;

    // Churn: every user keeps moving between zones, as fast as the cloud
    // commits, so checkpoints (every 1,024 entries) keep being recorded.
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let stop = Arc::new(AtomicBool::new(false));
    let moved = Arc::new(AtomicU64::new(0));
    let mut churn = Vec::new();
    for (i, p) in ps.iter().enumerate() {
        let (p, stop, moved) = (p.clone(), stop.clone(), moved.clone());
        churn.push(tokio::spawn(async move {
            let mut z = (i % 10) as u16;
            while !stop.load(Ordering::Relaxed) {
                z = (z + 1) % 10;
                if p.move_to(ZoneId(z)).await.is_ok() {
                    moved.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Silence node 2 for 3 s, as `rm-ctl silence 2 3000` does.
    let answer = operator(&cfg, NodeId(1), "silence 2 3000");
    assert!(answer.starts_with("ok"), "{answer}");
    tokio::task::block_in_place(|| {
        wait_until("node 2 silenced", Duration::from_secs(2), || {
            field(&nodes[1].status(), "silenced") == "true"
        })
    });
    // Service continues while it is silent: moves keep being committed.
    let before = moved.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let during = moved.load(Ordering::Relaxed) - before;
    assert!(
        during > 100,
        "only {during} moves committed while node 2 was silent"
    );
    tokio::task::block_in_place(|| {
        wait_until("node 2 back and ACTIVE", Duration::from_secs(15), || {
            settled(&nodes) && field(&nodes[1].status(), "silenced") == "false"
        })
    });
    let woke_at: u64 = field(&nodes[1].status(), "applied").parse().unwrap();

    // Still under churn: the nodes are rarely at one position at once, so
    // compare them, as rm-ctl does, at the latest checkpoint all three
    // recorded, and require it to be one taken after node 2 rejoined.
    let mut live: Vec<Digest> = Vec::new();
    let mut common = None;
    tokio::task::block_in_place(|| {
        wait_until(
            "a common checkpoint after the rejoin",
            Duration::from_secs(15),
            || {
                live = NodeId::ALL.iter().map(|&n| digest(&cfg, n)).collect();
                common = live[0]
                    .checkpoints
                    .iter()
                    .rev()
                    .find(|c| c.0 > woke_at && live.iter().all(|d| d.checkpoints.contains(c)))
                    .cloned();
                common.is_some()
            },
        )
    });
    // And every checkpoint the three share agrees, before the silence too.
    for c in &live[0].checkpoints {
        for d in &live[1..] {
            if let Some(other) = d.checkpoints.iter().find(|o| o.0 == c.0) {
                assert_eq!(other.1, c.1, "checkpoint {} differs: {live:?}", c.0);
            }
        }
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for t in churn {
        let _ = t.await;
    }
    let ds = tokio::task::block_in_place(|| digests_at_rest(&cfg));
    assert!(ds.iter().all(|d| d.hash == ds[0].hash), "{ds:?}");
    assert!(ds.iter().all(|d| d.online == 150), "{ds:?}");
    mw.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reconnecting_client_catches_up_with_changes_since() {
    let cfg = config(2);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        wait_until("settled", Duration::from_secs(10), || settled(&nodes))
    });
    let mw = Middleware::start(&cfg, None, 0xA3);
    assert!(mw.wait_connected(Duration::from_secs(5)).await);
    let reporter = mw.client(ClientId {
        machine: 1,
        process: 0,
        user: 1,
    });
    let offline = mw.client(ClientId {
        machine: 2,
        process: 0,
        user: 1,
    });
    let report = |zone: u16| Op::ReportIncident {
        category: Category::PowerOutage,
        zone: ZoneId(zone),
        severity: Severity(3),
        ttl_ms: 120_000,
        attachment: None,
    };
    let since = |after: Seq| {
        Op::Query(proto::Query::ChangesSince(ChangesSince {
            zones: vec![ZoneId(4)],
            after,
            limit: 1_000,
        }))
    };
    let changes = |r: OpResult| match r {
        OpResult::Changes(c) => c,
        other => panic!("not a Changes answer: {other:?}"),
    };

    for _ in 0..3 {
        reporter.submit(report(4)).await.unwrap();
    }
    // A read is answered by the first node to reply, which may trail the
    // last commit by one replication round (DL-019): read once all agree.
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    let before: Changes = changes(offline.submit(since(Seq(0))).await.unwrap().result);
    assert_eq!(before.incidents.len(), 3);
    assert!(before.complete);

    // The client is away; others report, in its zone and elsewhere.
    let mut new_ids = BTreeSet::new();
    for k in 0..5 {
        let done = reporter.submit(report(4)).await.unwrap();
        new_ids.insert(done.req);
        reporter.submit(report(5 + k)).await.unwrap();
    }
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    // Back: only what changed in zone 4 since its last answer.
    let after: Changes = changes(offline.submit(since(before.upto)).await.unwrap().result);
    let got: BTreeSet<_> = after.incidents.iter().map(|(i, _)| i.id).collect();
    assert_eq!(got, new_ids);
    assert!(after.complete && after.upto > before.upto);
    // Asked again from there: nothing new.
    let again: Changes = changes(offline.submit(since(after.upto)).await.unwrap().result);
    assert!(again.incidents.is_empty() && again.resources.is_empty());
    mw.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict() {
    // Workstream E's offline path against real nodes (DL-087).
    use client::SubmitError;
    use client::offline::{Link, OfflineManager};
    let cfg = config(3);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        wait_until("settled", Duration::from_secs(10), || settled(&nodes))
    });
    let mw_a = Middleware::start(&cfg, None, 0xA4);
    let mw_b = Middleware::start(&cfg, None, 0xB4);
    assert!(mw_a.wait_connected(Duration::from_secs(5)).await);
    assert!(mw_b.wait_connected(Duration::from_secs(5)).await);
    let m = Arc::new(OfflineManager::new(
        "client1.0",
        [ZoneId(2), ZoneId(3)],
        None,
        None,
    ));
    mw_a.attach_offline_manager(m.clone());
    let a = mw_a.client(ClientId {
        machine: 1,
        process: 0,
        user: 1,
    });
    let reader = mw_a.client(ClientId {
        machine: 1,
        process: 0,
        user: u32::MAX,
    });
    let b = mw_b.client(ClientId {
        machine: 2,
        process: 0,
        user: 1,
    });

    // A offers a technician in zone 2 and reports an incident there.
    let offer = a
        .submit(Op::OfferResource {
            kind: ResourceKind::Technician,
            capacity: 4,
            zone: ZoneId(2),
            lease_ms: 300_000,
        })
        .await
        .unwrap();
    let rid = offer.req;
    a.submit(Op::ReportIncident {
        category: Category::Flooding,
        zone: ZoneId(2),
        severity: Severity(1),
        ttl_ms: 120_000,
        attachment: None,
    })
    .await
    .unwrap();
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    mw_a.sync_cache(&reader).await.unwrap();
    assert!(m.cache_len() >= 2);

    // The link goes down. A changes its offer and reports in zone 3.
    mw_a.go_offline();
    let update = a
        .submit(Op::UpdateResource {
            resource: rid,
            available: 1,
            extend_lease_ms: None,
        })
        .await;
    assert!(
        matches!(update, Err(SubmitError::QueuedOffline { .. })),
        "{update:?}"
    );
    let report = a
        .submit(Op::ReportIncident {
            category: Category::PowerOutage,
            zone: ZoneId(3),
            severity: Severity(2),
            ttl_ms: 120_000,
            attachment: None,
        })
        .await;
    let Err(SubmitError::QueuedOffline { req: queued_report }) = report else {
        panic!("{report:?}")
    };
    // Reads come from the cache.
    match a
        .submit(Op::Query(proto::Query::IncidentsInZone(ZoneId(2))))
        .await
    {
        Err(SubmitError::OfflineRead { cached: Some(r) }) => {
            assert!(
                matches!(*r, OpResult::Incidents(ref v) if v.len() == 1),
                "{r:?}"
            )
        }
        other => panic!("{other:?}"),
    }

    // Meanwhile B reports a network outage in zone 2: the planner gives it
    // A's technician, which changes the resource A is updating offline.
    let plan = b
        .submit(Op::ReportIncident {
            category: Category::NetworkOutage,
            zone: ZoneId(2),
            severity: Severity(1),
            ttl_ms: 120_000,
            attachment: None,
        })
        .await
        .unwrap();
    let OpResult::Planned(p) = &plan.result else {
        panic!("{:?}", plan.result)
    };
    assert!(p.assignments.iter().any(|x| x.resource == rid), "{p:?}");
    tokio::task::block_in_place(|| digests_at_rest(&cfg));

    // Back: catch up, find the conflict, replay both writes under their
    // original ids, catch up again.
    let st = mw_a.reconnect(&reader).await.unwrap();
    assert_eq!(m.link(), Link::Online);
    assert_eq!(st.replayed, 2);
    assert_eq!(st.concurrent_updates, 1, "{st:?}");
    assert_eq!(st.refused_on_replay, 0);
    assert!(
        st.fetched >= 3,
        "B's incident and A's changed resource, then A's own writes: {st:?}"
    );
    // Offer, report, and the two queued writes; the offline read took no number.
    assert_eq!(
        a.acked_up_to(),
        4,
        "every request, replays included, completed"
    );
    // The owner's change went in, and the unit given to B stays held.
    let r = a
        .submit(Op::Query(proto::Query::Resource(rid)))
        .await
        .unwrap();
    let OpResult::Resource(Some(r)) = r.result else {
        panic!()
    };
    // B's unit is still held (and A's own flooding report may hold one too):
    // the owner asked for 1, so the offer shrinks to what is held.
    assert!(r.holds.iter().any(|h| h.incident == plan.req), "{r:?}");
    let held: u32 = r.holds.iter().map(|h| h.units).sum();
    assert_eq!((r.capacity, r.available), (held.max(1), held.max(1) - held));
    // A's offline report was committed under its original id (asked of the
    // cloud, now that A is online). Reads come from a node's applied state
    // (DL-019): wait until every node has applied the replay.
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    let cached = a
        .submit(Op::Query(proto::Query::Incident(queued_report)))
        .await
        .unwrap();
    assert!(matches!(cached.result, OpResult::Incident(Some(_))));
    mw_a.shutdown();
    mw_b.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicting_claim_made_offline_ends_in_reconciling_and_its_owner_resolves_it() {
    // Workstream D's demo scenario against real nodes (DL-090): two clients
    // claim the same generator, one of them while offline.
    use client::SubmitError;
    use client::offline::{Link, OfflineManager};
    use proto::{ClaimItem, Query};
    let cfg = config(4);
    let nodes = start(&cfg);
    tokio::task::block_in_place(|| {
        wait_until("settled", Duration::from_secs(10), || settled(&nodes))
    });
    let mw_a = Middleware::start(&cfg, None, 0xA5);
    let mw_b = Middleware::start(&cfg, None, 0xB5);
    assert!(mw_a.wait_connected(Duration::from_secs(5)).await);
    assert!(mw_b.wait_connected(Duration::from_secs(5)).await);
    let m = Arc::new(OfflineManager::new("client1.0", [ZoneId(2)], None, None));
    mw_a.attach_offline_manager(m.clone());
    let id = |machine, user| ClientId {
        machine,
        process: 0,
        user,
    };
    let a = mw_a.client(id(1, 1));
    let reader = mw_a.client(id(1, u32::MAX));
    let (owner, b) = (mw_b.client(id(2, 1)), mw_b.client(id(2, 2)));

    // The owner offers one generator; A's cache sees it.
    let generator = owner
        .submit(Op::OfferResource {
            kind: ResourceKind::Generator,
            capacity: 1,
            zone: ZoneId(2),
            lease_ms: 300_000,
        })
        .await
        .unwrap()
        .req;
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    mw_a.sync_cache(&reader).await.unwrap();

    // A, offline, claims it: queued, speculative.
    mw_a.go_offline();
    let claim = |seen| Op::ClaimResource {
        resource: generator,
        units: 1,
        lease_ms: 60_000,
        seen_version: seen,
    };
    let queued = a.submit(claim(None)).await;
    let Err(SubmitError::QueuedOffline { req: a_lease }) = queued else {
        panic!("{queued:?}")
    };
    // B, online, claims it first.
    let got = b.submit(claim(None)).await.unwrap();
    let OpResult::Claimed(b_lease) = &got.result else {
        panic!("{:?}", got.result)
    };
    assert!(!b_lease.speculative());
    // A third client online now is refused: the first committed claim won.
    let late = owner.submit(claim(None)).await.unwrap();
    assert!(matches!(late.result, OpResult::Refused(_)), "{late:?}");
    tokio::task::block_in_place(|| digests_at_rest(&cfg));

    // A reconnects: its speculative claim moves the generator into
    // Reconciling with B's lease.
    let st = mw_a.reconnect(&reader).await.unwrap();
    assert_eq!(m.link(), Link::Online);
    assert_eq!((st.replayed, st.claims_reconciling), (1, 1), "{st:?}");
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    let leases = |r: OpResult| match r {
        OpResult::Leases(v) => v,
        other => panic!("{other:?}"),
    };
    let both = leases(
        a.submit(Op::Query(Query::Claims(ClaimItem::Resource(generator))))
            .await
            .unwrap()
            .result,
    );
    assert_eq!(both.len(), 2, "{both:?}");
    let mine = both.iter().find(|l| l.id == a_lease).unwrap();
    assert!(mine.speculative());
    assert_eq!(mine.reconciling_with, Some(b_lease.id));
    // One unit, held once.
    let r = a
        .submit(Op::Query(Query::Resource(generator)))
        .await
        .unwrap()
        .result;
    let OpResult::Resource(Some(r)) = r else {
        panic!("{r:?}")
    };
    assert_eq!((r.capacity, r.available), (1, 0));
    assert_eq!(r.holds.iter().map(|h| h.units).sum::<u32>(), 1);

    // Only the owner decides; it keeps the earlier, online claim.
    let not_owner = b
        .submit(Op::ResolveReconciling {
            keep: b_lease.id,
            drop: a_lease,
        })
        .await
        .unwrap();
    assert!(matches!(not_owner.result, OpResult::Refused(_)));
    let resolved = owner
        .submit(Op::ResolveReconciling {
            keep: b_lease.id,
            drop: a_lease,
        })
        .await
        .unwrap();
    assert!(
        matches!(&resolved.result, OpResult::Claimed(l) if l.id == b_lease.id && l.reconciling_with.is_none()),
        "{resolved:?}"
    );
    tokio::task::block_in_place(|| digests_at_rest(&cfg));
    let left = leases(
        a.submit(Op::Query(Query::Claims(ClaimItem::Resource(generator))))
            .await
            .unwrap()
            .result,
    );
    assert_eq!(
        left.iter().map(|l| l.id).collect::<Vec<_>>(),
        vec![b_lease.id]
    );
    mw_a.shutdown();
    mw_b.shutdown();
}
