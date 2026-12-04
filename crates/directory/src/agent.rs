//! The client's side of presence, as plain state with no I/O, so it can be
//! tested without a network. `crates/client` drives it from a timer.
//!
//! - [`Agent`] decides what to send: register at startup, refresh well
//!   inside the lease, register again once the lease has surely run out,
//!   move, leave.
//! - [`DiscoveryCache`] keeps recent query answers for a short time, so the
//!   peer layer can look up subscribers without a round trip each time.
//!
//! Times are the client's own milliseconds (`client::now_ms`).

use proto::{PresenceFilter, PresenceInfo, PresenceOp, PresenceRecord, ZoneId};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Nothing committed yet, or the lease has surely run out.
    Unregistered,
    /// A register, refresh or move committed at `last_ok_ms`.
    Online,
    Left,
}

/// One user's presence on the client.
#[derive(Debug, Clone)]
pub struct Agent {
    info: PresenceInfo,
    lease_ms: u64,
    refresh_ms: u64,
    phase: Phase,
    /// Send time of the last operation the cloud committed.
    last_ok_ms: u64,
    /// Send time of the last refresh attempted, committed or not.
    last_try_ms: u64,
}

impl Agent {
    /// `refresh_ms` must be at most half of `lease_ms` (the config checks
    /// this), so one lost refresh never lets the lease run out.
    pub fn new(info: PresenceInfo, lease_ms: u64, refresh_ms: u64) -> Agent {
        Agent {
            info: info.normalized(),
            lease_ms,
            refresh_ms: refresh_ms.max(1),
            phase: Phase::Unregistered,
            last_ok_ms: 0,
            last_try_ms: 0,
        }
    }

    pub fn info(&self) -> &PresenceInfo {
        &self.info
    }

    /// Whether the user has left; nothing more is ever due.
    pub fn has_left(&self) -> bool {
        self.phase == Phase::Left
    }

    pub fn is_online(&self, now: u64) -> bool {
        self.phase == Phase::Online && now < self.last_ok_ms.saturating_add(self.lease_ms)
    }

    /// The operation to send at `now`, if one is due: the first
    /// registration, a refresh every `refresh_ms`, or a fresh registration
    /// once the last committed one has surely expired.
    pub fn due(&mut self, now: u64) -> Option<PresenceOp> {
        match self.phase {
            Phase::Left => None,
            Phase::Online if now >= self.last_ok_ms.saturating_add(self.lease_ms) => {
                // Every refresh since failed: the record has expired.
                self.phase = Phase::Unregistered;
                self.due(now)
            }
            Phase::Unregistered => {
                if self.last_try_ms != 0 && now < self.last_try_ms.saturating_add(self.refresh_ms) {
                    return None;
                }
                self.last_try_ms = now;
                Some(PresenceOp::Register {
                    info: self.info.clone(),
                    lease_ms: self.lease_ms,
                })
            }
            Phase::Online => {
                let since = self.last_ok_ms.max(self.last_try_ms);
                if now < since.saturating_add(self.refresh_ms) {
                    return None;
                }
                self.last_try_ms = now;
                Some(PresenceOp::Refresh {
                    info: self.info.clone(),
                    lease_ms: self.lease_ms,
                })
            }
        }
    }

    /// The operation that moves the user to `zone`, sent at `now`.
    pub fn move_to(&mut self, zone: ZoneId, now: u64) -> Option<PresenceOp> {
        if self.phase == Phase::Left || zone == self.info.zone {
            return None;
        }
        self.info.zone = zone;
        self.last_try_ms = now;
        Some(PresenceOp::Move {
            info: self.info.clone(),
            lease_ms: self.lease_ms,
        })
    }

    /// The operation that removes the user; afterwards nothing more is due.
    pub fn leave(&mut self) -> PresenceOp {
        self.phase = Phase::Left;
        PresenceOp::Deregister
    }

    /// An operation sent at `sent_at_ms` was committed.
    pub fn committed(&mut self, op: &PresenceOp, sent_at_ms: u64) {
        match op {
            PresenceOp::Deregister => self.phase = Phase::Left,
            _ if self.phase == Phase::Left => {}
            _ => {
                self.phase = Phase::Online;
                self.last_ok_ms = self.last_ok_ms.max(sent_at_ms);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Cached {
    fetched_at_ms: u64,
    records: Vec<PresenceRecord>,
    matched: u32,
}

/// Recent discovery answers, kept for `ttl_ms`.
#[derive(Debug, Clone)]
pub struct DiscoveryCache {
    ttl_ms: u64,
    max_entries: usize,
    entries: BTreeMap<PresenceFilter, Cached>,
    pub hits: u64,
    pub misses: u64,
}

impl DiscoveryCache {
    pub fn new(ttl_ms: u64, max_entries: usize) -> DiscoveryCache {
        DiscoveryCache {
            ttl_ms,
            max_entries: max_entries.max(1),
            entries: BTreeMap::new(),
            hits: 0,
            misses: 0,
        }
    }

    /// A cached answer for `filter` with at most `limit` users, if one is
    /// younger than the TTL and can answer it: it holds at least `limit`
    /// users, or every user that matched. Users whose lease has run out
    /// since are left out. Also the number that matched.
    pub fn get(
        &mut self,
        filter: &PresenceFilter,
        limit: u32,
        now: u64,
    ) -> Option<(Vec<PresenceRecord>, u32)> {
        let fresh = self.entries.get(filter).filter(|c| {
            now < c.fetched_at_ms.saturating_add(self.ttl_ms)
                // A smaller earlier query cannot answer a larger one (DL-085).
                && (c.records.len() >= limit as usize || c.records.len() as u64 >= u64::from(c.matched))
        });
        match fresh {
            Some(c) => {
                self.hits += 1;
                let records: Vec<PresenceRecord> = c
                    .records
                    .iter()
                    .filter(|r| r.expires_at_ms > now)
                    .take(limit as usize)
                    .cloned()
                    .collect();
                let expired = c.records.iter().filter(|r| r.expires_at_ms <= now).count() as u32;
                Some((records, c.matched.saturating_sub(expired)))
            }
            None => {
                self.misses += 1;
                None
            }
        }
    }

    pub fn put(
        &mut self,
        filter: PresenceFilter,
        records: Vec<PresenceRecord>,
        matched: u32,
        now: u64,
    ) {
        if self.entries.len() >= self.max_entries && !self.entries.contains_key(&filter) {
            // Drop the oldest answer.
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(f, c)| (c.fetched_at_ms, (*f).clone()))
                .map(|(f, _)| f.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(
            filter,
            Cached {
                fetched_at_ms: now,
                records,
                matched,
            },
        );
    }

    /// Forgets everything, for example after this user moved zone.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
