//! Best-effort offline client support (Phase 2, workstream E).
//!
//! This module deliberately keeps the offline queue independent of the cloud
//! protocol additions owned by workstream A and the peer transport owned by B.
//! `ReconnectBackend` is the narrow adapter those modules implement once their
//! `ChangesSince` and pending-peer APIs are merged.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::eventlog::EventLog;
use proto::event::EventKind;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct VersionVector(pub BTreeMap<String, u64>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Causality {
    Before,
    After,
    Equal,
    Concurrent,
}

impl VersionVector {
    pub fn increment(&mut self, origin: impl Into<String>) {
        let e = self.0.entry(origin.into()).or_default();
        *e = e.saturating_add(1);
    }
    pub fn compare(&self, other: &Self) -> Causality {
        let keys: BTreeSet<_> = self.0.keys().chain(other.0.keys()).collect();
        let mut less = false;
        let mut greater = false;
        for key in keys {
            let a = self.0.get(key).copied().unwrap_or(0);
            let b = other.0.get(key).copied().unwrap_or(0);
            less |= a < b;
            greater |= a > b;
        }
        match (less, greater) {
            (true, true) => Causality::Concurrent,
            (true, false) => Causality::Before,
            (false, true) => Causality::After,
            (false, false) => Causality::Equal,
        }
    }
    pub fn merge(&mut self, other: &Self) {
        for (origin, count) in &other.0 {
            let current = self.0.entry(origin.clone()).or_default();
            *current = (*current).max(*count);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OfflineUpdate {
    /// Original request ID. It is never regenerated during replay.
    pub req_id: String,
    pub kind: String,
    pub payload: Value,
    pub speculative: bool,
    pub base_cloud_seq: u64,
    pub version: VersionVector,
    pub created_at_ms: u64,
    /// Optional item expiry (TTL); expired work is discarded on reconnect.
    pub expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct OutboxFile {
    updates: Vec<OfflineUpdate>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileStats {
    pub replayed: usize,
    pub committed_changes: usize,
    pub peer_updates: usize,
    pub obsolete_dropped: usize,
    pub conflicts: usize,
    pub final_cloud_seq: u64,
}

#[derive(Debug)]
pub enum OfflineError {
    Io(io::Error),
    Json(serde_json::Error),
    Backend(String),
}
impl std::fmt::Display for OfflineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "offline outbox I/O: {e}"),
            Self::Json(e) => write!(f, "offline outbox format: {e}"),
            Self::Backend(e) => write!(f, "reconnect failed: {e}"),
        }
    }
}
impl std::error::Error for OfflineError {}
impl From<io::Error> for OfflineError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<serde_json::Error> for OfflineError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}

/// Adapter for cloud/peer APIs. Workstream A supplies committed catch-up;
/// workstream B supplies pending peer deliveries. Replay must be idempotent
/// because it receives the original `req_id`.
pub trait ReconnectBackend {
    fn replay(&mut self, update: &OfflineUpdate) -> Result<(), String>;
    fn changes_since(
        &mut self,
        zones: &[String],
        after_seq: u64,
        limit: usize,
    ) -> Result<(Vec<OfflineUpdate>, u64), String>;
    fn take_pending_peer_updates(&mut self) -> Result<Vec<OfflineUpdate>, String>;
    fn apply_committed(&mut self, update: &OfflineUpdate) -> Result<(), String>;
    fn surface_conflict(
        &mut self,
        local: &OfflineUpdate,
        remote: &OfflineUpdate,
    ) -> Result<(), String>;
}

pub struct OfflineManager {
    offline: AtomicBool,
    outbox: Mutex<OutboxFile>,
    path: PathBuf,
    client_origin: String,
    log: Option<Arc<EventLog>>,
}

impl OfflineManager {
    pub fn open(
        path: impl AsRef<Path>,
        client_origin: impl Into<String>,
        log: Option<Arc<EventLog>>,
    ) -> Result<Self, OfflineError> {
        let path = path.as_ref().to_path_buf();
        let state = if path.exists() {
            serde_json::from_slice(&fs::read(&path)?)?
        } else {
            OutboxFile::default()
        };
        Ok(Self {
            offline: AtomicBool::new(false),
            outbox: Mutex::new(state),
            path,
            client_origin: client_origin.into(),
            log,
        })
    }
    pub fn is_offline(&self) -> bool {
        self.offline.load(Ordering::Acquire)
    }
    pub fn set_offline(&self, value: bool) {
        let previous = self.offline.swap(value, Ordering::AcqRel);
        if previous != value {
            self.emit(
                if value {
                    EventKind::OfflineStart
                } else {
                    EventKind::OfflineEnd
                },
                serde_json::json!({"client":self.client_origin}),
            );
        }
    }
    pub fn enqueue(
        &self,
        req_id: impl Into<String>,
        kind: impl Into<String>,
        payload: Value,
        speculative: bool,
        base_cloud_seq: u64,
        expires_at_ms: Option<u64>,
    ) -> Result<OfflineUpdate, OfflineError> {
        let mut version = VersionVector::default();
        version.increment(self.client_origin.clone());
        let update = OfflineUpdate {
            req_id: req_id.into(),
            kind: kind.into(),
            payload,
            speculative,
            base_cloud_seq,
            version,
            created_at_ms: now_ms(),
            expires_at_ms,
        };
        let mut state = self.outbox.lock().unwrap_or_else(|e| e.into_inner());
        if !state.updates.iter().any(|u| u.req_id == update.req_id) {
            state.updates.push(update.clone());
            self.persist(&state)?;
        }
        Ok(update)
    }
    pub fn pending(&self) -> Vec<OfflineUpdate> {
        self.outbox
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .updates
            .clone()
    }

    /// Reconnect order follows the Phase 2 contract: idempotent outbox replay,
    /// cloud catch-up, pending peer deliveries, then causal merge. On any
    /// backend error the outbox remains intact for a safe retry.
    pub fn reconnect<B: ReconnectBackend>(
        &self,
        backend: &mut B,
        zones: &[String],
        last_cloud_seq: u64,
        limit: usize,
    ) -> Result<ReconcileStats, OfflineError> {
        let mut stats = ReconcileStats::default();
        let pending = self.pending();
        let now = now_ms();
        let mut retained = Vec::new();
        for update in pending {
            if update.expires_at_ms.is_some_and(|t| t <= now) {
                stats.obsolete_dropped += 1;
                continue;
            }
            backend.replay(&update).map_err(OfflineError::Backend)?;
            stats.replayed += 1;
            retained.push(update);
        }
        let (mut committed, seq) = backend
            .changes_since(zones, last_cloud_seq, limit)
            .map_err(OfflineError::Backend)?;
        stats.committed_changes = committed.len();
        stats.final_cloud_seq = seq;
        let peer = backend
            .take_pending_peer_updates()
            .map_err(OfflineError::Backend)?;
        stats.peer_updates = peer.len();
        committed.extend(peer);
        // Keep the latest local copy by req_id for causal comparison.
        let locals: BTreeMap<_, _> = retained.iter().map(|u| (u.req_id.as_str(), u)).collect();
        for remote in &committed {
            if let Some(local) = locals.get(remote.req_id.as_str()) {
                match local.version.compare(&remote.version) {
                    Causality::Concurrent => {
                        backend
                            .surface_conflict(local, remote)
                            .map_err(OfflineError::Backend)?;
                        stats.conflicts += 1;
                    }
                    Causality::Before => backend
                        .apply_committed(remote)
                        .map_err(OfflineError::Backend)?,
                    Causality::After | Causality::Equal => {}
                }
            } else {
                backend
                    .apply_committed(remote)
                    .map_err(OfflineError::Backend)?;
            }
        }
        // Successfully replayed items leave the outbox. A conflict is retained
        // only as visible conflict evidence in the backend, not replayed again.
        let mut state = self.outbox.lock().unwrap_or_else(|e| e.into_inner());
        state.updates.clear();
        self.persist(&state)?;
        self.emit(EventKind::Reconciled, serde_json::json!({"replayed":stats.replayed,"committed_changes":stats.committed_changes,"peer_updates":stats.peer_updates,"obsolete_dropped":stats.obsolete_dropped,"conflicts":stats.conflicts,"reconciliation_delay_ms":now.saturating_sub(retained.iter().map(|u|u.created_at_ms).min().unwrap_or(now)),"final_cloud_seq":stats.final_cloud_seq}));
        self.offline.store(false, Ordering::Release);
        Ok(stats)
    }
    fn persist(&self, state: &OutboxFile) -> Result<(), OfflineError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = self.path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(state)?;
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        // `std::fs::rename` replaces an existing destination on Unix, but
        // Windows generally rejects that operation. Preserve the normal
        // atomic-rename path where it is supported, and use a Windows
        // replacement fallback when the outbox already exists.
        match fs::rename(&tmp, &self.path) {
            Ok(()) => {}
            Err(_rename_error) if cfg!(windows) && self.path.exists() => {
                fs::remove_file(&self.path)?;
                if let Err(retry_error) = fs::rename(&tmp, &self.path) {
                    let _ = fs::remove_file(&tmp);
                    return Err(OfflineError::Io(retry_error));
                }
            }
            Err(rename_error) => {
                let _ = fs::remove_file(&tmp);
                return Err(OfflineError::Io(rename_error));
            }
        }
        Ok(())
    }
    fn emit(&self, kind: EventKind, fields: Value) {
        if let Some(log) = &self.log {
            let mut event = log.event(kind);
            if let Some(map) = fields.as_object() {
                for (k, v) in map {
                    event = event.field(k, v.clone());
                }
            }
            log.emit(event);
        }
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use self::tempfile_dir::TempDir;
    use super::*;
    struct Backend {
        cloud: Vec<OfflineUpdate>,
        peer: Vec<OfflineUpdate>,
        replayed: Vec<String>,
        conflicts: usize,
    }
    impl ReconnectBackend for Backend {
        fn replay(&mut self, u: &OfflineUpdate) -> Result<(), String> {
            self.replayed.push(u.req_id.clone());
            Ok(())
        }
        fn changes_since(
            &mut self,
            _: &[String],
            _: u64,
            _: usize,
        ) -> Result<(Vec<OfflineUpdate>, u64), String> {
            Ok((self.cloud.clone(), 9))
        }
        fn take_pending_peer_updates(&mut self) -> Result<Vec<OfflineUpdate>, String> {
            Ok(self.peer.clone())
        }
        fn apply_committed(&mut self, _: &OfflineUpdate) -> Result<(), String> {
            Ok(())
        }
        fn surface_conflict(&mut self, _: &OfflineUpdate, _: &OfflineUpdate) -> Result<(), String> {
            self.conflicts += 1;
            Ok(())
        }
    }
    mod tempfile_dir {
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT_ID: AtomicU64 = AtomicU64::new(0);

        pub struct TempDir(std::path::PathBuf);

        impl TempDir {
            pub fn new() -> Self {
                // Unit tests run concurrently. A process-ID-only directory
                // lets tests delete or overwrite one another's outbox files.
                loop {
                    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
                    let path = std::env::temp_dir()
                        .join(format!("rm-offline-{}-{id}", std::process::id()));
                    match std::fs::create_dir(&path) {
                        Ok(()) => return Self(path),
                        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                            // A previous interrupted test may have left this
                            // directory behind, so try the next unique ID.
                        }
                        Err(error) => panic!("failed to create test temp dir: {error}"),
                    }
                }
            }

            pub fn path(&self) -> &std::path::Path {
                &self.0
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
    fn update(id: &str, origin: &str, n: u64) -> OfflineUpdate {
        let mut v = VersionVector::default();
        v.0.insert(origin.into(), n);
        OfflineUpdate {
            req_id: id.into(),
            kind: "resource_update".into(),
            payload: serde_json::json!({"x":1}),
            speculative: true,
            base_cloud_seq: 2,
            version: v,
            created_at_ms: now_ms(),
            expires_at_ms: None,
        }
    }
    #[test]
    fn version_vectors_detect_concurrency_and_merge() {
        let a = update("a", "a", 2).version;
        let b = update("b", "b", 1).version;
        assert_eq!(a.compare(&b), Causality::Concurrent);
        let mut m = a.clone();
        m.merge(&b);
        assert_eq!(m.0["b"], 1);
    }
    #[test]
    fn outbox_is_durable_and_reqid_is_preserved() {
        let d = TempDir::new();
        let path = d.path().join("outbox.json");
        {
            let m = OfflineManager::open(&path, "client-1", None).unwrap();
            m.set_offline(true);
            m.enqueue(
                "original/req/7",
                "incident_report",
                serde_json::json!({"a":1}),
                false,
                4,
                None,
            )
            .unwrap();
        }
        let m = OfflineManager::open(&path, "client-1", None).unwrap();
        assert_eq!(m.pending()[0].req_id, "original/req/7");
    }
    #[test]
    fn reconnect_replays_before_catchup_and_clears_queue() {
        let d = TempDir::new();
        let m = OfflineManager::open(d.path().join("outbox.json"), "local", None).unwrap();
        m.set_offline(true);
        m.enqueue(
            "r1",
            "incident_report",
            serde_json::json!({}),
            false,
            1,
            None,
        )
        .unwrap();
        let mut b = Backend {
            cloud: vec![],
            peer: vec![],
            replayed: vec![],
            conflicts: 0,
        };
        let s = m.reconnect(&mut b, &[], 1, 100).unwrap();
        assert_eq!(b.replayed, vec!["r1"]);
        assert_eq!(s.replayed, 1);
        assert!(m.pending().is_empty());
        assert!(!m.is_offline());
    }
    #[test]
    fn concurrent_version_conflict_is_surfaced() {
        let d = TempDir::new();
        let m = OfflineManager::open(d.path().join("outbox.json"), "local", None).unwrap();
        m.enqueue(
            "same",
            "resource_update",
            serde_json::json!({}),
            true,
            1,
            None,
        )
        .unwrap();
        let mut remote = update("same", "remote", 1);
        remote.version.0.insert("local".into(), 0);
        let mut b = Backend {
            cloud: vec![remote],
            peer: vec![],
            replayed: vec![],
            conflicts: 0,
        };
        let s = m.reconnect(&mut b, &[], 1, 100).unwrap();
        assert_eq!(s.conflicts, 1);
        assert_eq!(b.conflicts, 1);
    }
}
