//! Offline operation against the stand-in cloud (`client::testkit`):
//! queuing, request ids and `ackedUpTo`, requests in flight when the link
//! goes down, writes made while reconnecting, and obsolete entries
//! (design log DL-087). The catch-up through `ChangesSince` and conflicts
//! are tested against real nodes in `crates/node/tests/phase2_localhost.rs`.

use client::offline::{Link, OfflineManager};
use client::testkit::{StubCluster, StubOpts};
use client::{Middleware, NetConfig, RetryPolicy, SubmitError};
use proto::codec::WireFormat;
use proto::{
    Category, ClientId, Endpoint, Op, PresenceInfo, PresenceOp, Query, ResourceKind, Role,
    Severity, ZoneId,
};
use std::sync::Arc;
use std::time::Duration;

fn policy() -> RetryPolicy {
    RetryPolicy {
        timeout_initial: Duration::from_millis(1_000),
        p99_multiple: 3,
        max_retries: 3,
        backoff_factor: 2.0,
        min_timeout: Duration::from_millis(20),
        max_timeout: Duration::from_secs(10),
        busy_base: Duration::from_millis(20),
        min_samples: 200,
    }
}

fn net(stub: &StubCluster) -> NetConfig {
    let a = stub.addrs();
    NetConfig {
        nodes: [a[0].to_string(), a[1].to_string(), a[2].to_string()],
        format: WireFormat::Postcard,
        probe_interval: Duration::from_millis(100),
        connect_timeout: Duration::from_secs(1),
        write_timeout: Duration::from_secs(2),
        queue_cap: 1024,
    }
}

fn uid(n: u32) -> ClientId {
    ClientId {
        machine: 1,
        process: 1,
        user: n,
    }
}

fn report(ttl_ms: u64) -> Op {
    Op::ReportIncident {
        category: Category::PowerOutage,
        zone: ZoneId(2),
        severity: Severity(2),
        ttl_ms,
        attachment: None,
    }
}

/// A middleware with an offline manager that follows no zones (the stub
/// answers no catch-up reads).
async fn setup(service_ms: u64) -> (StubCluster, Middleware, Arc<OfflineManager>) {
    let stub = StubCluster::start_local(StubOpts {
        service: Duration::from_millis(service_ms),
        ..StubOpts::default()
    })
    .await
    .unwrap();
    let mw = Middleware::with_net(&net(&stub), policy(), None, 9);
    assert!(mw.wait_connected(Duration::from_secs(2)).await);
    let m = Arc::new(OfflineManager::new("client1.1", [], None, None));
    mw.attach_offline_manager(m.clone());
    (stub, mw, m)
}

#[tokio::test]
async fn writes_made_offline_keep_their_ids_and_are_replayed_in_order() {
    let (_stub, mw, m) = setup(2).await;
    let user = mw.client(uid(1));
    let reader = mw.client(uid(u32::MAX));
    user.submit(report(60_000)).await.unwrap();
    assert_eq!(user.acked_up_to(), 1);

    mw.go_offline();
    assert_eq!(m.link(), Link::Offline);
    for want in 2..=4 {
        match user.submit(report(60_000)).await {
            Err(SubmitError::QueuedOffline { req }) => assert_eq!(req.seq, want),
            other => panic!("not queued: {other:?}"),
        }
    }
    // A read takes no sequence number and is answered from the cache, which
    // follows no zone here, so not answered.
    assert!(matches!(
        user.submit(Op::Query(Query::IncidentsInZone(ZoneId(2))))
            .await,
        Err(SubmitError::OfflineRead { cached: None })
    ));
    // A presence operation is not queued: the user should lapse.
    let presence = Op::Presence(PresenceOp::Refresh {
        info: PresenceInfo {
            role: Role::Member,
            zone: ZoneId(2),
            endpoint: Endpoint { addr: "a:1".into() },
            capabilities: vec![ResourceKind::Medic],
        },
        lease_ms: 30_000,
    });
    assert!(matches!(
        user.submit(presence).await,
        Err(SubmitError::Offline)
    ));
    assert_eq!(m.queued(), 3);
    // Queued requests are not finished: the watermark waits for them.
    assert_eq!(user.acked_up_to(), 1);

    let st = mw.reconnect(&reader).await.unwrap();
    assert_eq!(st.replayed, 3);
    assert_eq!(m.link(), Link::Online);
    assert_eq!(m.queued(), 0);
    assert_eq!(user.acked_up_to(), 4, "every replayed request completed");
    // Online again: the next request takes the next number.
    let done = user.submit(report(60_000)).await.unwrap();
    assert_eq!(done.req.seq, 5);
    assert_eq!(user.acked_up_to(), 5);
}

#[tokio::test]
async fn a_write_in_flight_when_the_link_goes_down_joins_the_outbox() {
    // Each request takes 300 ms at the stub, so it is in flight when the
    // link goes down 50 ms after it is sent.
    let (_stub, mw, m) = setup(300).await;
    let user = Arc::new(mw.client(uid(1)));
    let u = user.clone();
    let pending = tokio::spawn(async move { u.submit(report(60_000)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    mw.go_offline();
    match pending.await.unwrap() {
        Err(SubmitError::QueuedOffline { req }) => assert_eq!(req.seq, 1),
        other => panic!("the reply should not be taken offline: {other:?}"),
    }
    assert_eq!(m.queued(), 1);
    assert_eq!(user.acked_up_to(), 0, "seq 1 waits for its replay");
    let reader = mw.client(uid(u32::MAX));
    let st = mw.reconnect(&reader).await.unwrap();
    assert_eq!(st.replayed, 1);
    assert_eq!(user.acked_up_to(), 1);

    // A read in flight when the link goes down is given up instead, and
    // its number completed.
    let u = user.clone();
    let read =
        tokio::spawn(async move { u.submit(Op::Query(Query::IncidentsInZone(ZoneId(1)))).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    mw.go_offline();
    assert!(matches!(
        read.await.unwrap(),
        Err(SubmitError::OfflineRead { .. })
    ));
    assert_eq!(user.acked_up_to(), 2);
    assert_eq!(m.queued(), 0);
}

#[tokio::test]
async fn writes_made_while_reconnecting_wait_behind_the_outbox() {
    let (_stub, mw, m) = setup(150).await;
    let user = Arc::new(mw.client(uid(1)));
    let reader = mw.client(uid(u32::MAX));
    mw.go_offline();
    for _ in 0..2 {
        assert!(matches!(
            user.submit(report(60_000)).await,
            Err(SubmitError::QueuedOffline { .. })
        ));
    }
    let mw2 = mw.clone();
    let reconnecting = tokio::spawn(async move { mw2.reconnect(&reader).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(m.link(), Link::Reconnecting);
    // Made while the older ones are still being replayed: it waits its turn
    // instead of overtaking them, and is not lost.
    match user.submit(report(60_000)).await {
        Err(SubmitError::QueuedOffline { req }) => assert_eq!(req.seq, 3),
        other => panic!("{other:?}"),
    }
    let st = reconnecting.await.unwrap().unwrap();
    assert_eq!(st.replayed, 3);
    assert_eq!(m.queued(), 0);
    assert_eq!(m.link(), Link::Online);
    assert_eq!(user.acked_up_to(), 3);
}

#[tokio::test]
async fn an_entry_whose_ttl_ran_out_is_dropped_and_its_number_completed() {
    let (_stub, mw, _m) = setup(2).await;
    let user = mw.client(uid(1));
    let reader = mw.client(uid(u32::MAX));
    mw.go_offline();
    let _ = user.submit(report(1)).await;
    let _ = user.submit(report(60_000)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let st = mw.reconnect(&reader).await.unwrap();
    assert_eq!((st.obsolete_dropped, st.replayed), (1, 1));
    assert_eq!(user.acked_up_to(), 2);
}

#[tokio::test]
async fn going_offline_during_the_replay_is_respected_and_nothing_is_lost() {
    // Review (DL-087): the drain used to put the link up regardless.
    let (_stub, mw, m) = setup(150).await;
    let user = mw.client(uid(1));
    let reader = Arc::new(mw.client(uid(u32::MAX)));
    mw.go_offline();
    for _ in 0..3 {
        let _ = user.submit(report(60_000)).await;
    }
    let (mw2, r2) = (mw.clone(), reader.clone());
    let attempt = tokio::spawn(async move { mw2.reconnect(&r2).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    mw.go_offline();
    assert!(attempt.await.unwrap().is_err(), "the attempt stops");
    assert_eq!(m.link(), Link::Offline, "and the link stays down");
    assert_eq!(
        m.queued(),
        3,
        "the replay in flight was abandoned, not lost"
    );
    let st = mw.reconnect(&reader).await.unwrap();
    assert_eq!(st.replayed, 3);
    assert_eq!(m.link(), Link::Online);
    assert_eq!(user.acked_up_to(), 3);
}

#[tokio::test]
async fn two_reconnects_at_once_do_not_replay_or_drop_twice() {
    let (_stub, mw, m) = setup(50).await;
    let user = mw.client(uid(1));
    let reader = Arc::new(mw.client(uid(u32::MAX)));
    mw.go_offline();
    for _ in 0..4 {
        let _ = user.submit(report(60_000)).await;
    }
    let (a, b) = (mw.clone(), mw.clone());
    let (ra, rb) = (reader.clone(), reader.clone());
    let (x, y) = tokio::join!(a.reconnect(&ra), b.reconnect(&rb));
    let (x, y) = (x.unwrap(), y.unwrap());
    // One of them did the work; the other found the link already moving.
    assert_eq!(x.replayed + y.replayed, 4);
    assert!(x.replayed == 0 || y.replayed == 0);
    assert_eq!((m.queued(), m.link()), (0, Link::Online));
    assert_eq!(user.acked_up_to(), 4);
}

#[tokio::test]
async fn an_entry_that_cannot_be_encoded_is_dropped_not_kept_forever() {
    let (_stub, mw, m) = setup(2).await;
    let user = mw.client(uid(1));
    let reader = mw.client(uid(u32::MAX));
    mw.go_offline();
    // Larger than any frame (16 MiB): queued fine, never sendable.
    let huge = Op::ReportIncident {
        category: Category::PowerOutage,
        zone: ZoneId(2),
        severity: Severity(2),
        ttl_ms: 60_000,
        attachment: Some("x".repeat(17 << 20)),
    };
    assert!(matches!(
        user.submit(huge).await,
        Err(SubmitError::QueuedOffline { .. })
    ));
    let _ = user.submit(report(60_000)).await;
    let st = mw.reconnect(&reader).await.unwrap();
    assert_eq!((st.unsendable, st.replayed), (1, 1));
    assert_eq!(m.link(), Link::Online);
    assert_eq!(user.acked_up_to(), 2);
}
