//! How the node uses the directory: a planner branch for presence writes and
//! a state machine that applies them beside the incident state.
//!
//! Presence writes take the Phase 1 write path unchanged (Phase 2 plan,
//! decision 1): the executor plans them, the coordinator commits them and
//! every node applies them. The executor only checks the request and wraps
//! it in a [`Write::Presence`]; the outcome is decided when each node
//! applies the entry (DL-078). The directory is never part of the planning
//! snapshot (decision 4).

use crate::table::{Applied, Directory, Pruned};
use proto::config::{Config, PresenceCfg};
use proto::{
    Entry, EntryKind, Op, OpResult, PlanOutput, Planner, PresenceAnswer, PresenceInfo, PresenceOp,
    PresenceQuery, PresenceWrite, Query, Request, ResourceId, Seq, Snapshot, StateMachine, Version,
    Write,
};
use std::collections::VecDeque;
use std::sync::Arc;

/// Longest endpoint address accepted, in bytes.
pub const MAX_ENDPOINT_LEN: usize = 128;

/// The directory's hash is recorded at every entry whose `seq` is a
/// multiple of this, after that entry's prune, so every node records it at
/// the same positions (DL-083). Costs one pass over the directory per
/// 1,024 entries.
pub const DIGEST_EVERY: u64 = 1_024;
/// Recorded hashes kept: the last 16, about 16,000 entries of history.
pub const DIGESTS_KEPT: usize = 16;

/// What the directory needs from the configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirCfg {
    /// Zones are `0..zones` (`planner.zones`).
    pub zones: u16,
    pub presence: PresenceCfg,
}

impl DirCfg {
    pub fn from_config(cfg: &Config) -> DirCfg {
        DirCfg {
            zones: cfg.planner.zones,
            presence: cfg.presence.clone(),
        }
    }
}

impl Default for DirCfg {
    fn default() -> Self {
        DirCfg {
            zones: 30,
            presence: PresenceCfg::default(),
        }
    }
}

fn refused(why: impl Into<String>) -> PlanOutput {
    PlanOutput {
        read_set: Vec::new(),
        writes: Vec::new(),
        result: OpResult::Refused(why.into()),
    }
}

fn check_info(cfg: &DirCfg, info: &PresenceInfo, lease_ms: u64) -> Result<(), String> {
    let p = &cfg.presence;
    if info.zone.0 >= cfg.zones {
        return Err(format!("unknown zone {}", info.zone.0));
    }
    if !(p.min_lease_ms..=p.max_lease_ms).contains(&lease_ms) {
        return Err(format!(
            "lease must be {}..={} ms",
            p.min_lease_ms, p.max_lease_ms
        ));
    }
    let caps = info.clone().normalized().capabilities.len();
    if caps > p.max_capabilities as usize {
        return Err(format!("at most {} capabilities", p.max_capabilities));
    }
    let addr = &info.endpoint.addr;
    if addr.is_empty() || addr.len() > MAX_ENDPOINT_LEN {
        return Err(format!("endpoint must be 1..={MAX_ENDPOINT_LEN} bytes"));
    }
    Ok(())
}

/// Plans a presence operation: checks it and wraps it as a write. Pure, and
/// cheap compared with an incident plan.
pub fn plan_presence(cfg: &DirCfg, req: &Request, op: &PresenceOp) -> PlanOutput {
    if let PresenceOp::Register { info, lease_ms }
    | PresenceOp::Refresh { info, lease_ms }
    | PresenceOp::Move { info, lease_ms } = op
        && let Err(why) = check_info(cfg, info, *lease_ms)
    {
        return refused(why);
    }
    let op = match op.clone() {
        PresenceOp::Register { info, lease_ms } => PresenceOp::Register {
            info: info.normalized(),
            lease_ms,
        },
        PresenceOp::Refresh { info, lease_ms } => PresenceOp::Refresh {
            info: info.normalized(),
            lease_ms,
        },
        PresenceOp::Move { info, lease_ms } => PresenceOp::Move {
            info: info.normalized(),
            lease_ms,
        },
        PresenceOp::Deregister => PresenceOp::Deregister,
    };
    PlanOutput {
        // Nothing to compare: the rules run when the entry is applied.
        read_set: Vec::new(),
        writes: vec![Write::Presence(PresenceWrite {
            user: req.id.client,
            incarnation: req.id.incarnation,
            req_seq: req.id.seq,
            sent_at_ms: req.sent_at_ms,
            op,
        })],
        result: OpResult::Presence(PresenceAnswer::Committed),
    }
}

/// A planner that sends presence operations to [`plan_presence`] and
/// everything else to `inner`.
pub struct WithPresence<P> {
    inner: P,
    cfg: DirCfg,
}

impl<P: Planner> WithPresence<P> {
    pub fn new(inner: P, cfg: DirCfg) -> WithPresence<P> {
        WithPresence { inner, cfg }
    }
}

impl<P: Planner> Planner for WithPresence<P> {
    fn plan(&self, snapshot: &Snapshot, request: &Request) -> PlanOutput {
        match &request.op {
            Op::Presence(op) => plan_presence(&self.cfg, request, op),
            _ => self.inner.plan(snapshot, request),
        }
    }
}

/// A directory change, for the event log (`presence_register`,
/// `presence_move`, `presence_expire`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Applied {
        seq: Seq,
        /// `presence_register`, `presence_refresh`, ...
        op: &'static str,
        applied: Applied,
    },
    Pruned {
        seq: Seq,
        pruned: Pruned,
    },
}

/// Receives every [`Change`] as it is applied. Called on the node's core
/// task, so it must only queue or write, never block for long.
pub type Sink = Box<dyn FnMut(Change) + Send>;

/// The node's state: `inner` (the incident state) plus the directory.
pub struct PresenceState<S> {
    inner: S,
    dir: Directory,
    max_answer: u32,
    sink: Option<Sink>,
    /// `(seq, hash)` at the last [`DIGESTS_KEPT`] multiples of
    /// [`DIGEST_EVERY`].
    checkpoints: VecDeque<(Seq, u64)>,
}

impl<S: StateMachine> PresenceState<S> {
    pub fn new(inner: S, cfg: &DirCfg) -> PresenceState<S> {
        PresenceState {
            inner,
            dir: Directory::new().with_count_every(cfg.presence.refresh_ms),
            max_answer: cfg.presence.max_answer,
            sink: None,
            checkpoints: VecDeque::new(),
        }
    }

    /// Sends every directory change to `sink` (the event log).
    pub fn with_sink(mut self, sink: Sink) -> PresenceState<S> {
        self.sink = Some(sink);
        self
    }

    pub fn directory(&self) -> &Directory {
        &self.dir
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }

    fn emit(&mut self, c: Change) {
        if let Some(sink) = &mut self.sink {
            sink(c);
        }
    }

    /// Answers a presence query at the request's own time.
    pub fn answer(&self, q: &PresenceQuery, now: u64) -> PresenceAnswer {
        match q {
            PresenceQuery::Find { filter, limit } => {
                let limit = (*limit).min(self.max_answer) as usize;
                let (records, matched) = self.dir.find(filter, limit, now);
                PresenceAnswer::Users {
                    records,
                    matched,
                    applied: self.dir.applied(),
                }
            }
            PresenceQuery::Digest => {
                let (records, online, hash) = self.dir.digest(now);
                PresenceAnswer::Digest {
                    applied: self.dir.applied(),
                    records,
                    online,
                    hash,
                    checkpoints: self.checkpoints.iter().copied().collect(),
                }
            }
        }
    }
}

impl<S: StateMachine> StateMachine for PresenceState<S> {
    fn apply(&mut self, entry: &Entry) {
        self.inner.apply(entry);
        if let EntryKind::Result { writes, .. } = &entry.kind {
            for w in writes {
                if let Write::Presence(p) = w {
                    let applied = self.dir.apply(entry.seq, p);
                    let op = p.op.name();
                    self.emit(Change::Applied {
                        seq: entry.seq,
                        op,
                        applied,
                    });
                }
            }
        }
        for pruned in self.dir.on_entry(entry.seq) {
            self.emit(Change::Pruned {
                seq: entry.seq,
                pruned,
            });
        }
        if entry.seq.0 != 0 && entry.seq.0.is_multiple_of(DIGEST_EVERY) {
            // The hash does not depend on the time; `online` is not kept.
            let (_, _, hash) = self.dir.digest(0);
            if self.checkpoints.len() == DIGESTS_KEPT {
                self.checkpoints.pop_front();
            }
            self.checkpoints.push_back((entry.seq, hash));
        }
    }

    fn snapshot(&self) -> Arc<Snapshot> {
        self.inner.snapshot()
    }

    fn version_of(&self, resource: ResourceId) -> Option<Version> {
        self.inner.version_of(resource)
    }

    fn applied(&self) -> Seq {
        self.inner.applied()
    }

    fn query(&self, request: &Request) -> OpResult {
        match &request.op {
            Op::Query(Query::Presence(q)) => OpResult::Presence(self.answer(q, request.sent_at_ms)),
            _ => self.inner.query(request),
        }
    }
}
