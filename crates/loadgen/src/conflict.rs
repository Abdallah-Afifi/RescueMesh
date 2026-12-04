//! `rm-loadgen conflict`: demo step 9, "Conflicting claim" (spec p. 6;
//! design log DL-089). A scripted, narrated run of the conflict policy
//! against the live cluster, logged like any client's run:
//!
//! 1. an owner offers a generator; client A's cache sees it;
//! 2. A's link goes down and A claims the generator: queued, speculative,
//!    against the version in its cache;
//! 3. B, online, claims every free unit: granted; C, online, is refused (the
//!    first committed claim wins, no conflict state);
//! 4. A comes back: catch-up, then its claim is replayed and the generator
//!    moves into `Reconciling` with both claimants recorded, visible to any
//!    client's query;
//! 5. the owner resolves for the earlier claim, and the generator leaves
//!    `Reconciling`.

use client::offline::OfflineManager;
use client::{Client, EventLog, Middleware, SubmitError, fresh_incarnation, item_name, now_ms};
use proto::config::Config;
use proto::event::EventKind;
use proto::{ClaimItem, ClientId, Lease, Op, OpResult, Query, ResourceKind, ZoneId};
use std::sync::Arc;
use std::time::Duration;

pub struct ConflictArgs {
    pub cfg: Config,
    pub machine: u16,
    pub zone: u16,
    pub offline_secs: f64,
}

fn say(t0: u64, what: &str) {
    println!("[{:5.1} s] {what}", (now_ms() - t0) as f64 / 1000.0);
}

fn show(l: &Lease) -> String {
    format!(
        "lease {} by {}{}{}",
        l.id,
        l.client,
        if l.speculative() {
            " (speculative)"
        } else {
            ""
        },
        match l.reconciling_with {
            Some(o) => format!(", RECONCILING with {o}"),
            None => String::new(),
        }
    )
}

async fn claims(c: &Client, item: ClaimItem) -> Vec<Lease> {
    match c.submit(Op::Query(Query::Claims(item))).await {
        Ok(done) => match done.result {
            OpResult::Leases(v) => v,
            _ => Vec::new(),
        },
        Err(_) => Vec::new(),
    }
}

pub async fn run(args: ConflictArgs) -> Result<(), String> {
    let ConflictArgs {
        cfg,
        machine,
        zone,
        offline_secs,
    } = args;
    let err = |e: SubmitError| e.to_string();
    let name = format!("client{machine}");
    let log = EventLog::create(&cfg.run.log_dir, &cfg.run.run_id, &name, "conflict", None)
        .map_err(|e| e.to_string())?;
    let salt = (u64::from(machine) << 16) | 0xC0F;
    let mw_a = Middleware::start(&cfg, Some(log.clone()), fresh_incarnation(salt));
    let mw = Middleware::start(&cfg, Some(log.clone()), fresh_incarnation(salt + 1));
    if !(mw_a.wait_connected(Duration::from_secs(10)).await
        && mw.wait_connected(Duration::from_secs(10)).await)
    {
        return Err("the nodes are not reachable".into());
    }
    let m = Arc::new(OfflineManager::new(
        format!("{name}.conflict"),
        [ZoneId(zone)],
        None,
        Some(log.clone()),
    ));
    mw_a.attach_offline_manager(m.clone());
    let id = |process, user| ClientId {
        machine,
        process,
        user,
    };
    let a = mw_a.client(id(900, 1));
    let reader = mw_a.client(id(900, u32::MAX));
    let (owner, b, c) = (
        mw.client(id(901, 1)),
        mw.client(id(901, 2)),
        mw.client(id(901, 3)),
    );
    let t0 = now_ms();

    // 1. A generator nobody's incident has taken yet (the planner may give a
    // fresh offer to an incident waiting for one; then offer another).
    let mut found = None;
    for _ in 0..5 {
        let offer = owner
            .submit(Op::OfferResource {
                kind: ResourceKind::Generator,
                capacity: 2,
                zone: ZoneId(zone),
                lease_ms: 600_000,
            })
            .await
            .map_err(err)?;
        let r = owner
            .submit(Op::Query(Query::Resource(offer.req)))
            .await
            .map_err(err)?;
        if let OpResult::Resource(Some(r)) = r.result
            && r.available > 0
        {
            found = Some(r);
            break;
        }
    }
    let Some(generator) = found else {
        return Err("every generator offered went to waiting incidents; retry".into());
    };
    let item = ClaimItem::Resource(generator.id);
    say(
        t0,
        &format!(
            "owner {} offers generator {} in zone {zone} ({} units free)",
            owner.id(),
            generator.id,
            generator.available
        ),
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    mw_a.sync_cache(&reader).await.map_err(err)?;
    let seen = m.with_cache(|c| c.version_of(generator.id));
    say(
        t0,
        &format!(
            "A {} has it in its cache at version {}",
            a.id(),
            seen.map_or("?".into(), |s| s.0.to_string())
        ),
    );

    // 2. A goes offline and claims.
    mw_a.go_offline();
    say(t0, "A's link goes DOWN");
    let claim = |units| Op::ClaimResource {
        resource: generator.id,
        units,
        lease_ms: 120_000,
        seen_version: None,
    };
    match a.submit(claim(1)).await {
        Err(SubmitError::QueuedOffline { req }) => say(
            t0,
            &format!(
                "A claims 1 unit offline: queued as speculative claim {req}, labelled as such"
            ),
        ),
        other => return Err(format!("A's claim was not queued: {other:?}")),
    }

    // 3. B and C, online.
    let free = match owner.submit(Op::Query(Query::Resource(generator.id))).await {
        Ok(d) => match d.result {
            OpResult::Resource(Some(r)) => r.available.max(1),
            _ => 1,
        },
        Err(_) => 1,
    };
    let got = b.submit(claim(free)).await.map_err(err)?;
    let b_lease = match got.result {
        OpResult::Claimed(l) => {
            say(
                t0,
                &format!(
                    "B {} claims {free} unit(s) online: GRANTED, {}",
                    b.id(),
                    show(&l)
                ),
            );
            l
        }
        other => return Err(format!("B's claim was not granted: {other:?}")),
    };
    match c.submit(claim(1)).await.map_err(err)?.result {
        OpResult::Refused(why) => say(
            t0,
            &format!(
                "C {} claims 1 unit online: REFUSED ({why}): first committed claim wins",
                c.id()
            ),
        ),
        other => say(t0, &format!("C's claim: {other:?}")),
    }

    // 4. A comes back.
    tokio::time::sleep(Duration::from_secs_f64(offline_secs)).await;
    say(
        t0,
        "A's link comes back UP: catch up, replay the outbox, catch up again",
    );
    let st = mw_a.reconnect(&reader).await.map_err(err)?;
    say(
        t0,
        &format!(
            "A reconciled in {} ms: {} replayed, {} claim(s) moved into Reconciling, {} refused",
            st.delay_ms, st.replayed, st.claims_reconciling, st.claims_refused
        ),
    );
    // Reads are answered from a node's applied state (DL-019): wait until
    // the node that answers has applied the replay.
    let mut pair = Vec::new();
    for _ in 0..30 {
        pair = claims(&owner, item).await;
        if pair.iter().any(|l| l.reconciling_with.is_some()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    say(
        t0,
        &format!("any client asks for the claims on {}:", item_name(item)),
    );
    for l in &pair {
        println!("           {}", show(l));
    }
    let Some(a_lease) = pair.iter().find(|l| l.reconciling_with == Some(b_lease.id)) else {
        return Err("A's claim did not reach Reconciling".into());
    };
    let since = a_lease.claimed_at_ms;

    // 5. The owner decides.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let op = Op::ResolveReconciling {
        keep: b_lease.id,
        drop: a_lease.id,
    };
    match owner.submit(op).await.map_err(err)?.result {
        OpResult::Claimed(kept) => {
            let ms = now_ms().saturating_sub(since);
            say(
                t0,
                &format!(
                    "the owner resolves for the earlier claim, B's; it was in Reconciling for {ms} ms"
                ),
            );
            log.emit(
                log.event(EventKind::LeaseResolved)
                    .field("item", item_name(item))
                    .field("keep", kept.id.to_string())
                    .field("drop", a_lease.id.to_string())
                    .field("kept_speculative", kept.speculative())
                    .field("reconciling_ms", ms),
            );
        }
        other => say(t0, &format!("the owner's resolution: {other:?}")),
    }
    for _ in 0..30 {
        let left = claims(&owner, item).await;
        if left.iter().all(|l| l.reconciling_with.is_none()) {
            for l in &left {
                println!("           {}", show(l));
            }
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    mw_a.shutdown();
    mw.shutdown();
    log.finish();
    Ok(())
}
