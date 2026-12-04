//! One client process: M simulated users as tasks, one shared middleware,
//! one event log (design log DL-018).
//!
//! Timeline, identical in every process of every machine because the
//! frontend hands out one wall-clock `start_at_ms`:
//!
//! ```text
//! start_at          +warmup                +duration              +drain
//!   |  warm-up phase   |   measure phase     |  cooldown: no new   |
//!   |  (discarded)     |   (analysed)        |  requests, drain    |
//! ```
//!
//! Requests are classified by the phase in which they *start*.

use crate::params::{LoadParams, Mode};
use crate::sampler::ProcSampler;
use crate::summary::{Counts, WorkerSummary};
use crate::workload::{Kind, Mix, Targets, UserGen};
use client::hist::LatencyHist;
use client::offline::OfflineManager;
use client::rng::{Rng, seed_from};
use client::{Client, EventLog, Middleware, Phase, SubmitError, fresh_incarnation, now_ms};
use proto::config::Config;
use proto::event::EventKind;
use proto::{ClaimItem, ClientId, IncidentStatus, Op, OpResult, ZoneId};
use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::time::{self, Instant};

pub struct WorkerArgs {
    pub cfg: Config,
    pub machine: u16,
    pub process: u16,
    pub params: LoadParams,
    pub start_at_ms: u64,
}

#[derive(Clone, Copy)]
enum Field {
    Started,
    Ok,
    GaveUp,
    Refused,
    Retries,
    Dropped,
    Offline,
}

#[derive(Default)]
struct AtomicCounts([AtomicU64; 7]);

impl AtomicCounts {
    fn bump(&self, f: Field, by: u64) {
        self.0[f as usize].fetch_add(by, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Counts {
        let g = |f: Field| self.0[f as usize].load(Ordering::Relaxed);
        Counts {
            started: g(Field::Started),
            ok: g(Field::Ok),
            gave_up: g(Field::GaveUp),
            refused: g(Field::Refused),
            retries: g(Field::Retries),
            dropped_client: g(Field::Dropped),
            offline: g(Field::Offline),
        }
    }
}

struct Run {
    end_gen: AtomicBool,
    inflight: AtomicUsize,
    total: AtomicCounts,
    measure: AtomicCounts,
    hist: Mutex<LatencyHist>,
    /// What claims aim at, refreshed from the cache (DL-090).
    targets: RwLock<Targets>,
    /// The peer layer, with `--p2p` (DL-091).
    p2p: std::sync::OnceLock<Arc<crate::p2p::P2p>>,
}

impl Run {
    fn bump(&self, measuring: bool, f: Field, by: u64) {
        self.total.bump(f, by);
        if measuring {
            self.measure.bump(f, by);
        }
    }
}

struct User {
    /// Shared with the user's presence, so both draw request numbers from
    /// one sequence.
    client: Arc<Client>,
    ops: Mutex<UserGen>,
}

impl User {
    fn next(&self, run: &Run) -> (Op, Kind) {
        let targets = run.targets.read().unwrap_or_else(|e| e.into_inner());
        self.ops
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_op(&targets, now_ms())
    }
}

/// Sends one operation and records the outcome.
/// Issues one request. `scheduled` is its planned arrival in open-loop mode,
/// so latency includes any delay before the client got to it.
async fn issue(
    run: &Run,
    mw: &Middleware,
    user: &User,
    op: Op,
    kind: Kind,
    scheduled: Option<Instant>,
) {
    let measuring = mw.phase() == Phase::Measure;
    run.bump(measuring, Field::Started, 1);
    // A committed report is also published to the zone's peers (DL-091).
    let report = match (&op, run.p2p.get()) {
        (
            Op::ReportIncident {
                category,
                zone,
                severity,
                ttl_ms,
                attachment,
            },
            Some(p2p),
        ) => Some((
            p2p.clone(),
            *category,
            *zone,
            *severity,
            *ttl_ms,
            attachment.clone(),
            now_ms(),
        )),
        _ => None,
    };
    let result = match scheduled {
        Some(at) => user.client.submit_at(op, at).await,
        None => user.client.submit(op).await,
    };
    match result {
        Ok(done) => {
            run.bump(measuring, Field::Ok, 1);
            if let (
                Some((p2p, category, zone, severity, ttl_ms, attachment, at)),
                OpResult::Planned(plan),
            ) = (report, &done.result)
            {
                let incident = proto::Incident {
                    id: done.req,
                    owner: done.req.client,
                    category,
                    zone,
                    severity,
                    reported_at_ms: at,
                    status: if plan.assignments.is_empty() {
                        proto::IncidentStatus::Open
                    } else {
                        proto::IncidentStatus::Assigned
                    },
                    ttl_ms,
                    attachment,
                };
                let user = done.req.client;
                tokio::spawn(async move { p2p.publish_incident(user, incident).await });
            }
            run.bump(measuring, Field::Retries, u64::from(done.attempts - 1));
            if matches!(done.result, OpResult::Refused(_)) {
                run.bump(measuring, Field::Refused, 1);
            } else {
                user.ops.lock().unwrap_or_else(|e| e.into_inner()).note(
                    kind,
                    done.req,
                    &done.result,
                );
            }
            if measuring {
                run.hist
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record(done.latency.as_micros() as u64);
            }
        }
        Err(SubmitError::GaveUp { attempts, .. }) => {
            run.bump(measuring, Field::GaveUp, 1);
            run.bump(measuring, Field::Retries, u64::from(attempts - 1));
        }
        Err(SubmitError::Encode(e)) => {
            eprintln!("cannot encode request: {e}");
            run.bump(measuring, Field::GaveUp, 1);
        }
        // Made while the link was down (DL-087): a write queued for replay,
        // a read from the cache, a presence operation not sent. Not a
        // success or a failure of the cloud; counted apart, and kept out of
        // the latency histogram.
        Err(
            SubmitError::QueuedOffline { .. }
            | SubmitError::OfflineRead { .. }
            | SubmitError::Offline
            | SubmitError::WentOffline { .. },
        ) => run.bump(measuring, Field::Offline, 1),
    }
}

async fn closed_user(run: Arc<Run>, mw: Middleware, user: Arc<User>, think_ms: u64, mut rng: Rng) {
    // Spread the users' first requests over a second instead of one burst.
    time::sleep(Duration::from_millis(rng.below(1000))).await;
    while !run.end_gen.load(Ordering::Relaxed) {
        let (op, kind) = user.next(&run);
        run.inflight.fetch_add(1, Ordering::Relaxed);
        issue(&run, &mw, &user, op, kind, None).await;
        run.inflight.fetch_sub(1, Ordering::Relaxed);
        if mw.is_offline() {
            // Offline, a request returns at once (queued, or from the
            // cache): without a pause a user with no think time would never
            // yield, and the process would never reconnect.
            time::sleep(Duration::from_millis(10)).await;
        }
        if think_ms > 0 {
            time::sleep(Duration::from_secs_f64(rng.exp(think_ms as f64 / 1000.0))).await;
        }
    }
}

/// Poisson arrivals at `rate` per second, spread over the users in turn.
/// Arrival times follow a schedule that does not drift when the process is
/// briefly late: missed arrivals are issued at once, in a burst.
async fn open_loop(
    run: Arc<Run>,
    mw: Middleware,
    users: Vec<Arc<User>>,
    rate: f64,
    max_inflight: usize,
    mut rng: Rng,
) {
    let mean_gap = 1.0 / rate;
    let mut next = Instant::now();
    let mut turn = 0usize;
    while !run.end_gen.load(Ordering::Relaxed) {
        let now = Instant::now();
        while next <= now {
            let measuring = mw.phase() == Phase::Measure;
            if run.inflight.load(Ordering::Relaxed) >= max_inflight {
                run.bump(measuring, Field::Dropped, 1);
            } else {
                let user = users[turn % users.len()].clone();
                let (op, kind) = user.next(&run);
                run.inflight.fetch_add(1, Ordering::Relaxed);
                let (run, mw) = (run.clone(), mw.clone());
                let scheduled = next;
                tokio::spawn(async move {
                    issue(&run, &mw, &user, op, kind, Some(scheduled)).await;
                    run.inflight.fetch_sub(1, Ordering::Relaxed);
                });
            }
            turn += 1;
            next += Duration::from_secs_f64(rng.exp(mean_gap));
        }
        // Wake at the next arrival, but at least every 100 ms to notice the end.
        time::sleep_until(next.min(now + Duration::from_millis(100))).await;
    }
}

/// The claim targets (DL-090) in a cache: the `k` resources with free units
/// and open incidents with no live lease that come first in an order every
/// process shares (a hash of the id, so their owners are spread over the
/// processes), and that will not expire within `margin_ms`. Users claim what
/// looks free to them; conflicts come from what changed since they looked.
fn refresh_targets(m: &OfflineManager, k: usize, margin_ms: u64) -> Targets {
    let now = now_ms();
    let until = now.saturating_add(margin_ms);
    let key = |id: &proto::ReqId| {
        seed_from(&[
            u64::from(id.client.machine),
            u64::from(id.client.process),
            u64::from(id.client.user),
            u64::from(id.incarnation),
            id.seq,
        ])
    };
    let first = |mut ids: Vec<proto::ReqId>| {
        ids.sort_by_key(|id| (key(id), *id));
        ids.truncate(k);
        ids
    };
    m.with_cache(|c| {
        let free = |r: &proto::ResourceOffer| {
            let back: u32 = r
                .holds
                .iter()
                .filter(|h| h.expires_at_ms <= now)
                .map(|h| h.units)
                .sum();
            r.available + back > 0
        };
        Targets {
            resources: first(
                c.resources
                    .values()
                    .filter(|(r, _)| r.expires_at_ms > until && free(r))
                    .map(|(r, _)| r.id)
                    .collect(),
            ),
            tasks: first(
                c.incidents
                    .values()
                    .filter(|(i, _)| {
                        i.status == IncidentStatus::Open
                            && i.reported_at_ms.saturating_add(i.ttl_ms) > until
                            && c.claims(ClaimItem::Task(i.id), now).is_empty()
                    })
                    .map(|(i, _)| i.id)
                    .collect(),
            ),
        }
    })
}

/// This process's offline episodes (DL-087): while online, keep the cache
/// current; at each episode take the link down for `offline_secs`, then
/// reconnect, retrying once a second until the cloud answers. At the end of
/// the load, a process still offline reconnects so its outbox is replayed.
/// A process that does not go offline (`goes_offline` false) only keeps its
/// cache, and with it the claim targets, current.
async fn offline_loop(
    mw: Middleware,
    reader: Arc<Client>,
    run: Arc<Run>,
    params: crate::params::LoadParams,
    goes_offline: bool,
    mut rng: Rng,
) {
    let refresh = |mw: &Middleware, run: &Run| {
        if let Some(m) = mw.offline_manager() {
            let t = refresh_targets(
                &m,
                params.claim_targets,
                (params.claim_lease_secs * 1_000.0) as u64,
            );
            *run.targets.write().unwrap_or_else(|e| e.into_inner()) = t;
        }
    };
    refresh(&mw, &run);
    let every = params.offline_every_secs;
    let gap = |rng: &mut Rng| {
        (every > 0.0).then(|| Instant::now() + Duration::from_secs_f64(rng.exp(every)))
    };
    let first = params
        .offline_first_secs
        .unwrap_or_else(|| if every > 0.0 { rng.exp(every) } else { 0.0 });
    let mut next_off = goes_offline.then(|| Instant::now() + Duration::from_secs_f64(first));
    let sync = Duration::from_secs_f64(params.cache_sync_secs);
    let mut next_sync = Instant::now() + sync;
    let reconnect = |mw: Middleware, reader: Arc<Client>| async move {
        for _ in 0..30 {
            if mw.reconnect(&reader).await.is_ok() {
                return;
            }
            time::sleep(Duration::from_secs(1)).await;
        }
    };
    while !run.end_gen.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now >= next_sync {
            if mw.sync_cache(&reader).await.is_ok() {
                refresh(&mw, &run);
            }
            next_sync = Instant::now() + sync;
        }
        if next_off.is_some_and(|t| now >= t) {
            mw.go_offline();
            time::sleep(Duration::from_secs_f64(params.offline_secs)).await;
            reconnect(mw.clone(), reader.clone()).await;
            refresh(&mw, &run);
            next_off = gap(&mut rng);
            next_sync = Instant::now() + sync;
        }
        let wake = next_off
            .unwrap_or(next_sync)
            .min(next_sync)
            .min(now + Duration::from_millis(100));
        time::sleep_until(wake).await;
    }
    if mw.is_offline() {
        reconnect(mw, reader).await;
    }
}

/// The owners' side of `Reconciling` (DL-090): every `every`, find in the
/// process's cache (brought up to date every `--cache-sync-secs`, leases
/// included) the pairs on items that users of this process own, and resolve
/// each for the earlier claim, which acted on the state as it was; the
/// later one, made offline, did not. Logs a `lease_resolved` event. Skipped
/// while the process is offline: the pair waits, or expires. A pair that
/// ended meanwhile is refused, harmlessly.
async fn resolve_loop(
    mw: Middleware,
    owners: BTreeMap<ClientId, Arc<User>>,
    run: Arc<Run>,
    log: Arc<EventLog>,
    every: Duration,
) {
    // Pairs already answered (resolved, or refused because they had ended),
    // until they expire; one that could not be sent is tried again.
    let mut done: BTreeMap<(proto::LeaseId, proto::LeaseId), u64> = BTreeMap::new();
    while !run.end_gen.load(Ordering::Relaxed) {
        time::sleep(every).await;
        let Some(m) = mw.offline_manager() else {
            return;
        };
        if mw.is_offline() {
            continue;
        }
        let now = now_ms();
        done.retain(|_, until| *until > now);
        let pairs: Vec<(proto::Lease, proto::Lease)> = m.with_cache(|c| {
            c.leases
                .values()
                .filter(|(a, _)| owners.contains_key(&a.owner) && a.expires_at_ms > now)
                .filter_map(|(a, _)| {
                    let (b, _) = c.leases.get(&a.reconciling_with?)?;
                    (a.id < b.id && b.reconciling_with == Some(a.id) && b.expires_at_ms > now)
                        .then(|| (a.clone(), b.clone()))
                })
                .collect()
        });
        for (a, b) in pairs {
            if done.contains_key(&(a.id, b.id)) {
                continue;
            }
            let Some(owner) = owners.get(&a.owner) else {
                continue;
            };
            let (keep, drop) = if (a.claimed_at_ms, a.id) <= (b.claimed_at_ms, b.id) {
                (&a, &b)
            } else {
                (&b, &a)
            };
            let op = Op::ResolveReconciling {
                keep: keep.id,
                drop: drop.id,
            };
            let Ok(r) = owner.client.submit_as(op, "background").await else {
                continue;
            };
            done.insert((a.id, b.id), a.expires_at_ms.max(b.expires_at_ms));
            if let OpResult::Claimed(_) = r.result {
                log.emit(
                    log.event(EventKind::LeaseResolved)
                        .field("item", client::item_name(a.item))
                        .field("keep", keep.id.to_string())
                        .field("drop", drop.id.to_string())
                        .field("kept_speculative", keep.speculative()),
                );
            }
        }
    }
}

async fn sample_loop(log: Arc<EventLog>, mw: Middleware, run: Arc<Run>) {
    let mut sampler = ProcSampler::new();
    let mut tick = time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
    tick.tick().await;
    loop {
        tick.tick().await;
        let p = sampler.sample();
        let s = mw.stats();
        let net = mw.net().stats();
        let c = run.total.snapshot();
        log.emit(
            log.event(EventKind::ResourceSample)
                .field("cpu_permille", p.cpu_permille)
                .field("cpu_core_permille", p.cpu_core_permille)
                .field("rss_bytes", p.rss_bytes)
                .field("net_rx_bytes", net.rx_bytes.load(Ordering::Relaxed))
                .field("net_tx_bytes", net.tx_bytes.load(Ordering::Relaxed))
                .field("queue_len", run.inflight.load(Ordering::Relaxed) as u64)
                .field("submitted", s.submitted)
                .field("completed", s.completed)
                .field("gave_up", s.gave_up)
                .field("dropped_client", c.dropped_client)
                .field("phase", mw.phase().as_str()),
        );
    }
}

/// Wall-clock end of the warm-up and of the measure phase.
fn phase_bounds(start_at_ms: u64, warmup_secs: u64, duration_secs: u64) -> (u64, u64) {
    let warm_end = start_at_ms + warmup_secs * 1000;
    (warm_end, warm_end + duration_secs * 1000)
}

async fn sleep_until_ms(at_ms: u64) {
    let now = now_ms();
    if at_ms > now {
        time::sleep(Duration::from_millis(at_ms - now)).await;
    }
}

/// Runs one worker to completion and returns (and writes) its summary.
pub async fn run(args: WorkerArgs) -> io::Result<WorkerSummary> {
    let WorkerArgs {
        cfg,
        machine,
        process,
        params,
        start_at_ms,
    } = args;
    let mix =
        Mix::parse(&params.mix).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let machine_name = format!("client{machine}");
    let log = EventLog::create(
        &cfg.run.log_dir,
        &cfg.run.run_id,
        &machine_name,
        &process.to_string(),
        None,
    )?;
    let incarnation = fresh_incarnation((u64::from(machine) << 16) | u64::from(process));
    let mw = Middleware::start(&cfg, Some(log.clone()), incarnation);
    let connected = mw.wait_connected(Duration::from_secs(10)).await;
    if !connected {
        eprintln!(
            "worker {machine}.{process}: not all nodes reachable yet; requests will be retried"
        );
    }

    let run = Arc::new(Run {
        end_gen: AtomicBool::new(false),
        inflight: AtomicUsize::new(0),
        total: AtomicCounts::default(),
        measure: AtomicCounts::default(),
        hist: Mutex::new(LatencyHist::new()),
        targets: RwLock::new(Targets::default()),
        p2p: std::sync::OnceLock::new(),
    });
    let users: Vec<Arc<User>> = (0..params.users)
        .map(|u| {
            let id = ClientId {
                machine,
                process,
                user: u,
            };
            Arc::new(User {
                client: Arc::new(mw.client(id)),
                ops: Mutex::new(
                    UserGen::new(params.seed, id, cfg.planner.zones, mix)
                        .with_claim_lease((params.claim_lease_secs * 1_000.0) as u64),
                ),
            })
        })
        .collect();
    // Phase 2: each user's registration in the directory (DL-084).
    // Phase 2 peer layer (workstream B, DL-091): one listener per process,
    // whose address is the endpoint every user of the process registers.
    let peer = if params.p2p {
        let seed = seed_from(&[params.seed, u64::from(machine), u64::from(process), 0x9EE2]);
        Some(crate::p2p::P2p::start(&cfg, machine, process, seed, log.clone()).await?)
    } else {
        None
    };
    let presences: Vec<_> = if params.presence {
        let endpoint = match &peer {
            Some((node, _)) => node.listen_addr().to_owned(),
            None => crate::presence::endpoint_for(machine, process),
        };
        users
            .iter()
            .map(|u| {
                let info = crate::presence::info_for(
                    params.seed,
                    u.client.id(),
                    cfg.planner.zones,
                    &endpoint,
                );
                crate::presence::presence(u.client.clone(), info, &cfg.presence, log.clone())
            })
            .collect()
    } else {
        Vec::new()
    };

    // Phase 2 offline episodes (DL-087): this process's offline state, and a
    // client used only to bring its cache up to date.
    // Claims (DL-090) need the cache too, for their targets and for the
    // version a claim made offline carries.
    let offline = (params.offline_secs > 0.0 || mix.claims()).then(|| {
        let zones = (0..cfg.planner.zones.min(proto::MAX_CHANGE_ZONES as u16)).map(ZoneId);
        let path = log
            .path()
            .with_file_name(format!("{machine_name}-{process}.outbox.jsonl"));
        let m = Arc::new(OfflineManager::new(
            format!("client{machine}.{process}"),
            zones,
            Some(path),
            Some(log.clone()),
        ));
        mw.attach_offline_manager(m);
        Arc::new(mw.client(ClientId {
            machine,
            process,
            user: u32::MAX,
        }))
    });
    let peer_tasks: Vec<tokio::task::JoinHandle<()>> = match peer {
        Some((node, deliveries)) => {
            if let Some(m) = mw.offline_manager() {
                // Peer traffic obeys the same offline switch (decision 11).
                node.attach_offline_gate(m);
            }
            let by_user = users
                .iter()
                .zip(&presences)
                .map(|(u, p)| (u.client.id(), p.clone()))
                .collect();
            let p2p = Arc::new(crate::p2p::P2p::new(
                node.clone(),
                &cfg,
                by_user,
                log.clone(),
            ));
            let _ = run.p2p.set(p2p.clone());
            let rng = Mutex::new(Rng::new(seed_from(&[
                params.seed,
                u64::from(machine),
                u64::from(process),
                0xACC,
            ])));
            let stop = Arc::new(AtomicBool::new(false));
            vec![
                tokio::spawn(crate::p2p::acknowledge(
                    node,
                    deliveries,
                    params.p2p_ack_permille,
                    rng,
                )),
                tokio::spawn(crate::p2p::zones_loop(p2p, Duration::from_secs(5), stop)),
            ]
        }
        None => Vec::new(),
    };
    if let Some(reader) = &offline {
        // Start from the cloud's current state, so the first catch-up after
        // an episode fetches only what that episode missed.
        let _ = mw.sync_cache(reader).await;
    }

    let sampler = tokio::spawn(sample_loop(log.clone(), mw.clone(), run.clone()));
    {
        let run = run.clone();
        tokio::spawn(async move {
            crate::stop_signal().await;
            run.end_gen.store(true, Ordering::Relaxed);
        });
    }

    // Phase boundaries are wall-clock times derived from the shared
    // `start_at_ms`, so a worker that starts late (a slow connect, a busy
    // machine) still measures exactly the same window as every other worker.
    let (warm_end, measure_end) =
        phase_bounds(start_at_ms, params.warmup_secs, params.duration_secs);
    sleep_until_ms(start_at_ms).await;
    mw.set_phase(Phase::Warmup);
    let phases = {
        let (run, mw) = (run.clone(), mw.clone());
        let duration = params.duration_secs;
        tokio::spawn(async move {
            sleep_until_ms(warm_end).await;
            mw.set_phase(Phase::Measure);
            if duration > 0 {
                sleep_until_ms(measure_end).await;
                mw.set_phase(Phase::Cooldown);
                run.end_gen.store(true, Ordering::Relaxed);
            }
        })
    };

    let presence_tasks: Vec<_> = {
        let stop = Arc::new(AtomicBool::new(false));
        {
            let (run, stop) = (run.clone(), stop.clone());
            tokio::spawn(async move {
                while !run.end_gen.load(Ordering::Relaxed) {
                    time::sleep(Duration::from_millis(50)).await;
                }
                stop.store(true, Ordering::Relaxed);
            });
        }
        let load = crate::presence::PresenceLoad {
            move_every_secs: params.move_every_secs,
            discover_every_secs: params.discover_every_secs,
            // Spread registrations over the warm-up (at most one refresh
            // interval), so they are done before the measured window.
            spread_ms: (params.warmup_secs * 1_000).min(cfg.presence.refresh_ms),
            zones: cfg.planner.zones,
        };
        presences
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let rng = Rng::new(seed_from(&[
                    params.seed,
                    u64::from(machine),
                    u64::from(process),
                    i as u64,
                    0x9E5E17,
                ]));
                tokio::spawn(crate::presence::run_user(
                    p.clone(),
                    load,
                    stop.clone(),
                    rng,
                    run.p2p.get().cloned(),
                ))
            })
            .collect()
    };

    let offline_task = offline.clone().map(|reader| {
        let rng = Rng::new(seed_from(&[
            params.seed,
            u64::from(machine),
            u64::from(process),
            0x0FF1,
        ]));
        let goes_offline =
            params.offline_secs > 0.0 && params.offline_processes.is_none_or(|n| process < n);
        tokio::spawn(offline_loop(
            mw.clone(),
            reader,
            run.clone(),
            params.clone(),
            goes_offline,
            rng,
        ))
    });
    let resolve_task = match (&offline, mix.claims()) {
        (Some(_), true) => {
            let owners = users.iter().map(|u| (u.client.id(), u.clone())).collect();
            Some(tokio::spawn(resolve_loop(
                mw.clone(),
                owners,
                run.clone(),
                log.clone(),
                Duration::from_secs_f64(params.resolve_every_secs),
            )))
        }
        _ => None,
    };

    let drain = Duration::from_secs(params.drain_secs);
    match params.mode {
        Mode::Closed => {
            let mut tasks = Vec::new();
            for (i, u) in users.iter().enumerate() {
                let rng = Rng::new(seed_from(&[
                    params.seed,
                    u64::from(machine),
                    u64::from(process),
                    i as u64,
                    0xC105ED,
                ]));
                tasks.push(tokio::spawn(closed_user(
                    run.clone(),
                    mw.clone(),
                    u.clone(),
                    params.think_ms,
                    rng,
                )));
            }
            let all = async {
                for t in tasks {
                    let _ = t.await;
                }
            };
            // Users stop after their current request, so most of the drain is
            // spent waiting for the last replies or retry timeouts.
            let end = async {
                while !run.end_gen.load(Ordering::Relaxed) {
                    time::sleep(Duration::from_millis(50)).await;
                }
                time::sleep(drain).await;
            };
            tokio::select! {
                () = all => {}
                () = end => eprintln!("worker {machine}.{process}: drain period expired with requests outstanding"),
            }
        }
        Mode::Open => {
            let rate = params.rate / f64::from(params.processes);
            let rng = Rng::new(seed_from(&[
                params.seed,
                u64::from(machine),
                u64::from(process),
                0x0FE17,
            ]));
            open_loop(
                run.clone(),
                mw.clone(),
                users,
                rate,
                params.max_inflight,
                rng,
            )
            .await;
            let deadline = Instant::now() + drain;
            while run.inflight.load(Ordering::Relaxed) > 0 && Instant::now() < deadline {
                time::sleep(Duration::from_millis(50)).await;
            }
            if run.inflight.load(Ordering::Relaxed) > 0 {
                eprintln!(
                    "worker {machine}.{process}: drain period expired with requests outstanding"
                );
            }
        }
    }

    // The users leave the directory, and a process still offline reconnects
    // and replays its outbox; wait for both within the drain period.
    let leave_by = Instant::now() + drain;
    if let Some(mut t) = offline_task
        && time::timeout_at(leave_by, &mut t).await.is_err()
    {
        t.abort();
    }
    for mut t in presence_tasks {
        if time::timeout_at(leave_by, &mut t).await.is_err() {
            // Still leaving at the end of the drain: stop it, and with it
            // its refresher (which holds only a weak reference).
            t.abort();
        }
    }
    if let Some(t) = resolve_task {
        t.abort();
    }
    phases.abort();
    sampler.abort();
    // The peer layer's counters, then it stops (its tasks with it).
    let peer_counts: BTreeMap<String, u64> = match run.p2p.get() {
        Some(p2p) => {
            let c = p2p
                .node
                .stats()
                .fields()
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect();
            p2p.node.shutdown();
            c
        }
        None => BTreeMap::new(),
    };
    for t in peer_tasks {
        t.abort();
    }
    let net = mw.net().stats();
    let summary = WorkerSummary {
        machine,
        process,
        users: params.users,
        mode: params.mode.as_str().to_owned(),
        incarnation,
        connected_at_start: connected,
        total: run.total.snapshot(),
        measure: run.measure.snapshot(),
        hist: run
            .hist
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot(),
        events_dropped: 0,
        send_dropped: net.send_dropped.load(Ordering::Relaxed),
        reconnects: net.reconnects.load(Ordering::Relaxed),
        cloud_tx_bytes: net.tx_bytes.load(Ordering::Relaxed),
        cloud_rx_bytes: net.rx_bytes.load(Ordering::Relaxed),
        peer: peer_counts,
    };
    mw.shutdown();
    log.finish();
    let summary = WorkerSummary {
        events_dropped: log.dropped(),
        ..summary
    };
    let path = log
        .path()
        .with_file_name(format!("{machine_name}-{process}.summary.json"));
    std::fs::write(&path, serde_json::to_vec_pretty(&summary)?)?;
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase_bounds_depend_only_on_the_shared_start() {
        // Every worker computes the same boundaries, however late it started.
        assert_eq!(phase_bounds(1_000_000, 10, 60), (1_010_000, 1_070_000));
        assert_eq!(phase_bounds(1_000_000, 0, 0), (1_000_000, 1_000_000));
    }
}
