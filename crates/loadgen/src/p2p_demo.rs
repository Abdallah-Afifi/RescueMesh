//! `rm-loadgen p2p-demo`: demo step 7, "Direct P2P exchange" (spec p. 6;
//! design log DL-088, DL-091). A scripted, narrated exchange between two
//! client processes' peer layers, against the live cluster:
//!
//! 1. A and B register in the directory, their peer listeners as endpoints;
//! 2. A asks the directory who is in the zone (the only cloud traffic of the
//!    exchange) and learns B's endpoint;
//! 3. A publishes incident summaries, B receives them directly and
//!    acknowledges one, A receives the acknowledgment;
//! 4. B goes offline; A's next update is held for it and delivered when B
//!    comes back;
//! 5. the bytes: what went between the peers, and what went to the cloud.

use crate::ui_event;
use client::{Middleware, Presence, fresh_incarnation, now_ms};
use peer::{Delivery, PeerNode, PeerOpts};
use proto::config::Config;
use proto::peer::{ItemVersion, Payload, ProcId};
use proto::{
    Category, ClientId, Endpoint, Incident, IncidentStatus, PresenceFilter, PresenceInfo, ReqId,
    Role, Severity, ZoneId,
};
use serde_json::json;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

pub struct P2pDemoArgs {
    pub cfg: Config,
    pub machine: u16,
    pub zone: u16,
}

fn say(t0: u64, what: &str) {
    println!("[{:5.1} s] {what}", (now_ms() - t0) as f64 / 1000.0);
}

async fn next(rx: &mut mpsc::UnboundedReceiver<Delivery>, secs: u64) -> Option<Delivery> {
    timeout(Duration::from_secs(secs), rx.recv())
        .await
        .ok()
        .flatten()
}

fn incident(by: ClientId, seq: u64, zone: ZoneId, photo: usize) -> Incident {
    Incident {
        id: ReqId {
            client: by,
            incarnation: 1,
            seq,
        },
        owner: by,
        category: Category::Flooding,
        zone,
        severity: Severity(4),
        reported_at_ms: now_ms(),
        status: IncidentStatus::Open,
        ttl_ms: 600_000,
        // A synthetic photo, so the payload is visibly larger than a request.
        attachment: Some("x".repeat(photo)),
    }
}

pub async fn run(args: P2pDemoArgs) -> Result<(), String> {
    let P2pDemoArgs { cfg, machine, zone } = args;
    let zone = ZoneId(zone);
    let host = crate::p2p::reachable_host(&cfg).unwrap_or_else(|| "127.0.0.1".into());
    let start = |process: u16| {
        let mut o = PeerOpts::new(ProcId { machine, process }, "0.0.0.0:0", cfg.p2p.clone());
        o.advertise_host = Some(host.clone());
        PeerNode::start(o)
    };
    let (pa, mut rxa) = start(920).await.map_err(|e| e.to_string())?;
    let (pb, mut rxb) = start(921).await.map_err(|e| e.to_string())?;
    let mw = Middleware::start(
        &cfg,
        None,
        fresh_incarnation(u64::from(machine) << 16 | 0x920),
    );
    if !mw.wait_connected(Duration::from_secs(10)).await {
        return Err("the nodes are not reachable".into());
    }
    let user = |process, node: &PeerNode| {
        let id = ClientId {
            machine,
            process,
            user: 1,
        };
        let info = PresenceInfo {
            role: Role::Responder,
            zone,
            endpoint: Endpoint {
                addr: node.listen_addr().to_owned(),
            },
            capabilities: vec![proto::ResourceKind::Medic],
        };
        (
            id,
            Presence::new(Arc::new(mw.client(id)), info, &cfg.presence, None),
        )
    };
    let (a, presence_a) = user(920, &pa);
    let (b, presence_b) = user(921, &pb);
    let t0 = now_ms();
    let cloud = || mw.net().stats().tx_bytes.load(Ordering::Relaxed);

    // 1. Both register.
    presence_a.register().await.map_err(|e| e.to_string())?;
    presence_b.register().await.map_err(|e| e.to_string())?;
    pa.subscribe(a, &[zone]);
    pb.subscribe(b, &[zone]);
    say(
        t0,
        &format!(
            "A {a} and B {b} register in the directory, zone {}; endpoints {} and {}",
            zone.0,
            pa.listen_addr(),
            pb.listen_addr()
        ),
    );
    ui_event(
        json!({"ev": "register", "a": a.to_string(), "b": b.to_string(), "zone": zone.0,
        "a_addr": pa.listen_addr(), "b_addr": pb.listen_addr()}),
    );

    // 2. Discovery through the cloud (a read can trail a registration by a
    // replication round, DL-019: ask again until B is listed).
    let mut found = None;
    for _ in 0..20 {
        if let Ok(records) = presence_a.discover(PresenceFilter::InZone(zone), 50).await
            && records.iter().any(|r| r.user == b)
        {
            let users: Vec<(ClientId, String)> = records
                .iter()
                .map(|r| (r.user, r.endpoint.addr.clone()))
                .collect();
            pa.learn_zone(zone, &users);
            found = Some(records.len());
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let Some(found) = found else {
        return Err("B is not in the directory's answer".into());
    };
    say(
        t0,
        &format!(
            "A asks the directory who is in zone {}: {found} users, B among them, at {}",
            zone.0,
            pb.listen_addr()
        ),
    );
    ui_event(json!({"ev": "discover", "users": found}));
    let cloud_before = cloud();
    let peer_before = pa.stats().bytes_tx + pb.stats().bytes_tx;
    let bytes = || {
        ui_event(json!({"ev": "bytes",
            "peer": pa.stats().bytes_tx + pb.stats().bytes_tx - peer_before,
            "cloud": cloud() - cloud_before}));
    };

    // 3. Updates, directly.
    let n = 20u64;
    ui_event(json!({"ev": "publish", "n": n, "photo_bytes": 2_000}));
    for k in 1..=n {
        pa.publish(
            a,
            zone,
            Payload::IncidentSummary(incident(a, k, zone, 2_000)),
            ItemVersion::default(),
            false,
        )
        .map_err(|e| e.to_string())?;
    }
    let mut got = 0;
    let mut lat = Vec::new();
    while got < n {
        match next(&mut rxb, 5).await {
            Some(d) if matches!(d.update.payload, Payload::IncidentSummary(_)) => {
                got += 1;
                lat.push(d.latency_ms);
                ui_event(json!({"ev": "deliver", "k": got, "of": n, "latency_ms": d.latency_ms}));
            }
            Some(_) => {}
            None => break,
        }
    }
    lat.sort_unstable();
    say(
        t0,
        &format!(
            "A publishes {n} incident summaries with a 2 KB photo each; B receives {got} directly from A's process, median {} ms after they were sent",
            lat.get(lat.len() / 2).copied().unwrap_or(-1)
        ),
    );
    if got < n {
        return Err(format!("B received {got} of {n} incident summaries"));
    }
    bytes();
    // A resource update too (spec p. 6: "incident/resource updates").
    let offer = proto::ResourceOffer {
        id: ReqId {
            client: a,
            incarnation: 1,
            seq: 1_000,
        },
        owner: a,
        kind: proto::ResourceKind::Medic,
        capacity: 2,
        available: 2,
        zone,
        expires_at_ms: now_ms() + 600_000,
        holds: Vec::new(),
    };
    ui_event(json!({"ev": "offer", "units": offer.capacity}));
    pa.publish(
        a,
        zone,
        Payload::ResourceOffer(offer),
        ItemVersion::default(),
        false,
    )
    .map_err(|e| e.to_string())?;
    loop {
        match next(&mut rxb, 5).await {
            Some(d) => {
                if let Payload::ResourceOffer(r) = &d.update.payload {
                    say(
                        t0,
                        &format!(
                            "A offers a medic ({} units); B receives the resource offer directly",
                            r.capacity
                        ),
                    );
                    ui_event(json!({"ev": "offer_recv"}));
                    break;
                }
            }
            None => return Err("B did not receive the resource offer within 5 s".into()),
        }
    }
    ui_event(json!({"ev": "ack"}));
    pb.publish(
        b,
        zone,
        Payload::Acknowledgment {
            incident: incident(a, 1, zone, 0).id,
            by: b,
            note: "on my way".into(),
        },
        ItemVersion::default(),
        false,
    )
    .map_err(|e| e.to_string())?;
    loop {
        match next(&mut rxa, 5).await {
            Some(d) => {
                if let Payload::Acknowledgment { by, note, .. } = &d.update.payload {
                    say(
                        t0,
                        &format!("B acknowledges the first one; A receives \"{note}\" from {by}"),
                    );
                    ui_event(json!({"ev": "ack_recv", "note": note}));
                    bytes();
                    break;
                }
            }
            None => return Err("A did not receive the acknowledgment within 5 s".into()),
        }
    }

    // 4. B offline: A holds the update, delivers it when B is back.
    pb.set_offline(true);
    say(
        t0,
        "B's process goes OFFLINE: it sends nothing and drops what arrives",
    );
    ui_event(json!({"ev": "offline", "who": "B"}));
    pa.publish(
        a,
        zone,
        Payload::IncidentSummary(incident(a, n + 1, zone, 200)),
        ItemVersion::default(),
        false,
    )
    .map_err(|e| e.to_string())?;
    // A notices B is unreachable (no acknowledgment), then holds the update.
    let mut held = 0;
    for _ in 0..80 {
        held = pa.held_for(b);
        if held > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    say(
        t0,
        &format!(
            "A publishes another; B does not acknowledge, so A holds {held} update(s) for B (at most R = {})",
            cfg.p2p.retention
        ),
    );
    ui_event(json!({"ev": "held", "held": held, "retention": cfg.p2p.retention}));
    tokio::time::sleep(Duration::from_secs(2)).await;
    pb.set_offline(false);
    say(t0, "B comes back ONLINE and says hello to its peers");
    ui_event(json!({"ev": "online", "who": "B"}));
    loop {
        match next(&mut rxb, 10).await {
            Some(d) if d.pending => {
                say(
                    t0,
                    &format!(
                        "B receives the held update {} from A, {} ms after it was published",
                        d.update.id, d.latency_ms
                    ),
                );
                ui_event(json!({"ev": "held_delivered", "latency_ms": d.latency_ms}));
                break;
            }
            Some(_) => {}
            None => return Err("the held update did not arrive within 10 s".into()),
        }
    }

    // 5. Bytes.
    let peer_bytes = pa.stats().bytes_tx + pb.stats().bytes_tx - peer_before;
    say(
        t0,
        &format!(
            "bytes since discovery: {peer_bytes} between the peers; {} from these clients to the cloud, presence refreshes only, none of the updates",
            cloud() - cloud_before
        ),
    );
    bytes();
    ui_event(json!({"ev": "done"}));
    let _ = presence_a.leave().await;
    let _ = presence_b.leave().await;
    pa.shutdown();
    pb.shutdown();
    mw.shutdown();
    Ok(())
}
