//! Presence and discovery for one simulated user (Phase 2, workstream C).
//!
//! [`Presence`] drives a [`directory::Agent`] over the middleware: it
//! registers at startup, refreshes well inside the lease, registers again
//! after the lease has run out, moves between zones and leaves. Discovery
//! queries go through a short-lived [`directory::DiscoveryCache`], which the
//! peer layer uses to find the subscribers of a zone without asking the
//! cloud every time.
//!
//! Presence operations are ordinary requests: multicast to the three nodes,
//! retried with the same `reqID`, committed through the log. Queries are
//! answered by whichever node replies first, from its applied state.

use crate::eventlog::EventLog;
use crate::middleware::{Client, SubmitError, now_ms};
use directory::{Agent, DiscoveryCache};
use proto::config::PresenceCfg;
use proto::event::EventKind;
use proto::{
    Op, OpResult, PresenceAnswer, PresenceFilter, PresenceInfo, PresenceOp, PresenceQuery,
    PresenceRecord, Query, ZoneId,
};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

/// Cached discovery answers kept per user.
const CACHE_ENTRIES: usize = 32;
/// How often the refresher checks whether something is due. The agent
/// decides what is due; this only bounds how late a refresh can start.
const TICK: Duration = Duration::from_millis(250);

#[derive(Debug)]
pub enum PresenceError {
    Submit(SubmitError),
    /// The node refused the operation, for example an unknown zone.
    Refused(String),
    /// A reply of the wrong kind; a bug on one side.
    Unexpected(Box<OpResult>),
}

impl fmt::Display for PresenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PresenceError::Submit(e) => write!(f, "{e}"),
            PresenceError::Refused(why) => write!(f, "refused: {why}"),
            PresenceError::Unexpected(r) => write!(f, "unexpected reply: {r:?}"),
        }
    }
}

impl std::error::Error for PresenceError {}

pub struct Presence {
    client: Arc<Client>,
    /// Held from choosing an operation until it is answered, so this user's
    /// operations get request numbers in the order they were chosen: a
    /// refresh chosen before a move can never be numbered after it and
    /// undo it in the directory (DL-085).
    serial: tokio::sync::Mutex<()>,
    agent: Mutex<Agent>,
    cache: Mutex<DiscoveryCache>,
    max_answer: u32,
    log: Option<Arc<EventLog>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Presence {
    pub fn new(
        client: Arc<Client>,
        info: PresenceInfo,
        cfg: &PresenceCfg,
        log: Option<Arc<EventLog>>,
    ) -> Presence {
        Presence {
            client,
            serial: tokio::sync::Mutex::new(()),
            agent: Mutex::new(Agent::new(info, cfg.lease_ms, cfg.refresh_ms)),
            cache: Mutex::new(DiscoveryCache::new(cfg.cache_ms, CACHE_ENTRIES)),
            max_answer: cfg.max_answer,
            log,
        }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Whether the last committed register, refresh or move is still within
    /// its lease, by this client's clock.
    pub fn is_online(&self) -> bool {
        lock(&self.agent).is_online(now_ms())
    }

    pub fn zone(&self) -> ZoneId {
        lock(&self.agent).info().zone
    }

    async fn send(&self, op: PresenceOp) -> Result<(), PresenceError> {
        let sent = now_ms();
        let done = self
            .client
            .submit(Op::Presence(op.clone()))
            .await
            .map_err(PresenceError::Submit)?;
        match done.result {
            OpResult::Presence(PresenceAnswer::Committed) => {
                lock(&self.agent).committed(&op, sent);
                Ok(())
            }
            OpResult::Refused(why) => Err(PresenceError::Refused(why)),
            other => Err(PresenceError::Unexpected(Box::new(other))),
        }
    }

    /// Sends whatever is due now: the first registration, a refresh, or a
    /// registration again after the lease ran out. `Ok(false)` if nothing
    /// was due.
    pub async fn tick(&self) -> Result<bool, PresenceError> {
        let _serial = self.serial.lock().await;
        let op = lock(&self.agent).due(now_ms());
        match op {
            Some(op) => self.send(op).await.map(|()| true),
            None => Ok(false),
        }
    }

    /// Registers now (call once at startup).
    pub async fn register(&self) -> Result<(), PresenceError> {
        self.tick().await.map(|_| ())
    }

    /// Moves this user to `zone`. Cached answers are dropped, since the
    /// user's own zone shapes what it asks for.
    pub async fn move_to(&self, zone: ZoneId) -> Result<(), PresenceError> {
        let _serial = self.serial.lock().await;
        let op = lock(&self.agent).move_to(zone, now_ms());
        lock(&self.cache).clear();
        match op {
            Some(op) => self.send(op).await,
            None => Ok(()),
        }
    }

    /// Leaves the directory; the refresher stops.
    pub async fn leave(&self) -> Result<(), PresenceError> {
        let _serial = self.serial.lock().await;
        let op = lock(&self.agent).leave();
        self.send(op).await
    }

    /// Keeps the registration alive until [`Presence::leave`], or until the
    /// last other handle to this `Presence` is dropped (a simulated crash):
    /// the task holds only a weak reference. Failures are left to the next
    /// tick: the agent registers again once a whole lease has passed
    /// without a committed refresh.
    pub fn spawn_refresher(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        let weak: Weak<Presence> = Arc::downgrade(&self);
        drop(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(TICK).await;
                let Some(p) = weak.upgrade() else { break };
                if lock(&p.agent).has_left() {
                    break;
                }
                let _ = p.tick().await;
            }
        })
    }

    /// Online users matching `filter`, at most `limit`, from the cache if
    /// it has a fresh answer, otherwise from the first node to reply.
    pub async fn discover(
        &self,
        filter: PresenceFilter,
        limit: u32,
    ) -> Result<Vec<PresenceRecord>, PresenceError> {
        let now = now_ms();
        let limit = limit.min(self.max_answer);
        if let Some((records, matched)) = lock(&self.cache).get(&filter, limit, now) {
            self.log_query(&filter, records.len(), matched, true, 0, None);
            return Ok(records);
        }
        let op = Op::Query(Query::Presence(PresenceQuery::Find {
            filter: filter.clone(),
            limit,
        }));
        let done = self
            .client
            .submit(op)
            .await
            .map_err(PresenceError::Submit)?;
        match done.result {
            OpResult::Presence(PresenceAnswer::Users {
                records,
                matched,
                applied,
            }) => {
                let us = u64::try_from(done.latency.as_micros()).unwrap_or(u64::MAX);
                self.log_query(&filter, records.len(), matched, false, us, Some(applied.0));
                lock(&self.cache).put(filter, records.clone(), matched, now);
                Ok(records)
            }
            OpResult::Refused(why) => Err(PresenceError::Refused(why)),
            other => Err(PresenceError::Unexpected(Box::new(other))),
        }
    }

    fn log_query(
        &self,
        filter: &PresenceFilter,
        results: usize,
        matched: u32,
        cached: bool,
        latency_us: u64,
        applied: Option<u64>,
    ) {
        let Some(log) = &self.log else { return };
        let mut ev = log
            .event(EventKind::DiscoveryQuery)
            .field("user", self.client.id().to_string())
            .field("filter", format!("{filter:?}"))
            .field("results", results as u64)
            .field("matched", matched)
            .field("cached", cached)
            .field("latency_us", latency_us);
        if let Some(seq) = applied {
            ev = ev.field("applied", seq);
        }
        log.emit(ev);
    }
}
