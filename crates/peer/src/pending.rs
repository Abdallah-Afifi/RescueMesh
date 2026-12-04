//! Updates held for users whose process is unreachable (spec p. 4; plan
//! decision 9, "receive pending updates from peers that held them").
//!
//! A process holds an update for a subscriber when it cannot reach the
//! subscriber's process: the process was already known to be unreachable
//! when the update was sent, or the link to it failed with the update still
//! unacknowledged. Held updates are delivered, in the order they were held,
//! when that process says hello again.
//!
//! Retention rules, per destination user:
//! - **Obsolete.** An update about an item is obsolete once a newer version
//!   of the same item is held for the same user (by the cloud's log
//!   position, then by version vector; plan decision 10). A newer arrival
//!   replaces the older held one; an older or equal arrival is not held.
//!   Two concurrent versions (version vectors that do not order) are both
//!   kept, so the receiver sees the conflict.
//! - **Expired.** An update is dropped once its `expires_at_ms` has passed
//!   (the item's TTL or lease), or once it has been held `max_age_ms`.
//! - **Retention limit `R`.** At most `R` updates are held for one user;
//!   beyond that the oldest is dropped.
//! - **Destinations.** At most `max_destinations` users have updates held at
//!   once; an update for one more user is dropped, not held.
//!
//! Every hold and drop is reported to the caller, which counts and logs it.

use crate::version::{Order, compare};
use proto::ClientId;
use proto::peer::{Update, UpdateId};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// A newer version of the same item is held for the same user.
    Obsolete,
    /// Over the retention limit `R`.
    Retention,
    /// The item's time ran out, or it was held too long.
    Expired,
    /// Too many users already have updates held.
    Destinations,
}

impl DropReason {
    pub fn as_str(self) -> &'static str {
        match self {
            DropReason::Obsolete => "obsolete",
            DropReason::Retention => "retention",
            DropReason::Expired => "expired",
            DropReason::Destinations => "destinations",
        }
    }
}

#[derive(Debug, Clone)]
struct Held {
    update: Update,
    /// Local monotonic time it was held.
    held_at: u64,
}

/// What [`PendingStore::hold`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct HoldOutcome {
    pub held: bool,
    /// Updates given up because of this one (possibly itself).
    pub dropped: Vec<(UpdateId, DropReason)>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PendingCounts {
    pub held: u64,
    pub delivered: u64,
    pub dropped_obsolete: u64,
    pub dropped_retention: u64,
    pub dropped_expired: u64,
    pub dropped_destinations: u64,
}

#[derive(Debug)]
pub struct PendingStore {
    retention: usize,
    max_destinations: usize,
    max_age_ms: u64,
    per_user: BTreeMap<ClientId, VecDeque<Held>>,
    counts: PendingCounts,
}

impl PendingStore {
    pub fn new(retention: usize, max_destinations: usize, max_age_ms: u64) -> PendingStore {
        PendingStore {
            retention: retention.max(1),
            max_destinations: max_destinations.max(1),
            max_age_ms,
            per_user: BTreeMap::new(),
            counts: PendingCounts::default(),
        }
    }

    pub fn counts(&self) -> PendingCounts {
        self.counts
    }

    /// Updates held for `to` now.
    pub fn held_for(&self, to: ClientId) -> usize {
        self.per_user.get(&to).map_or(0, VecDeque::len)
    }

    /// Updates held in all.
    pub fn len(&self) -> usize {
        self.per_user.values().map(VecDeque::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.per_user.is_empty()
    }

    fn count_drop(&mut self, why: DropReason) {
        match why {
            DropReason::Obsolete => self.counts.dropped_obsolete += 1,
            DropReason::Retention => self.counts.dropped_retention += 1,
            DropReason::Expired => self.counts.dropped_expired += 1,
            DropReason::Destinations => self.counts.dropped_destinations += 1,
        }
    }

    /// Holds `update` for `to`. `now_wall` is this machine's wall clock (for
    /// the item's expiry), `now` its monotonic clock (for the age limit).
    pub fn hold(&mut self, to: ClientId, update: Update, now_wall: u64, now: u64) -> HoldOutcome {
        let mut out = HoldOutcome::default();
        if update.expires_at_ms <= now_wall {
            out.dropped.push((update.id, DropReason::Expired));
            self.count_drop(DropReason::Expired);
            return out;
        }
        if !self.per_user.contains_key(&to) && self.per_user.len() >= self.max_destinations {
            out.dropped.push((update.id, DropReason::Destinations));
            self.count_drop(DropReason::Destinations);
            return out;
        }
        if self
            .per_user
            .get(&to)
            .is_some_and(|q| q.iter().any(|h| h.update.id == update.id))
        {
            // The same update is already held for this user (the origin
            // held it, and a forwarder's link to the user failed with a
            // copy): nothing new to hold, nothing given up.
            return out;
        }
        let q = self.per_user.entry(to).or_default();
        let key = update.payload.key();
        // Same item: keep only the newest; concurrent versions both stay.
        let mut newer_or_same_held = false;
        let mut obsolete = Vec::new();
        q.retain(|h| {
            if h.update.payload.key() != key {
                return true;
            }
            match compare(&h.update.version, &update.version) {
                Order::Older => {
                    obsolete.push(h.update.id);
                    false
                }
                Order::Newer | Order::Same => {
                    newer_or_same_held = true;
                    true
                }
                Order::Concurrent => true,
            }
        });
        let mut drops = Vec::new();
        for id in obsolete {
            drops.push((id, DropReason::Obsolete));
        }
        if newer_or_same_held {
            drops.push((update.id, DropReason::Obsolete));
        } else {
            q.push_back(Held {
                update,
                held_at: now,
            });
            out.held = true;
            while q.len() > self.retention {
                let gone = q.pop_front().expect("over the limit");
                drops.push((gone.update.id, DropReason::Retention));
            }
        }
        if q.is_empty() {
            self.per_user.remove(&to);
        }
        if out.held {
            self.counts.held += 1;
        }
        for &(_, why) in &drops {
            self.count_drop(why);
        }
        out.dropped = drops;
        out
    }

    /// Drops what has expired or been held too long, for every user.
    pub fn prune(&mut self, now_wall: u64, now: u64) -> Vec<(ClientId, UpdateId, DropReason)> {
        let mut out = Vec::new();
        let max_age = self.max_age_ms;
        for (&to, q) in &mut self.per_user {
            q.retain(|h| {
                let keep = h.update.expires_at_ms > now_wall && now < h.held_at + max_age;
                if !keep {
                    out.push((to, h.update.id, DropReason::Expired));
                }
                keep
            });
        }
        self.per_user.retain(|_, q| !q.is_empty());
        for _ in &out {
            self.count_drop(DropReason::Expired);
        }
        out
    }

    /// Takes everything still valid that is held for `to`, oldest first,
    /// with the longest time any of it was held. Expired updates are
    /// dropped and returned separately.
    pub fn take(&mut self, to: ClientId, now_wall: u64, now: u64) -> Taken {
        let mut t = Taken::default();
        let Some(q) = self.per_user.remove(&to) else {
            return t;
        };
        for h in q {
            if h.update.expires_at_ms <= now_wall || now >= h.held_at + self.max_age_ms {
                t.expired.push(h.update.id);
                self.counts.dropped_expired += 1;
            } else {
                t.held_ms_max = t.held_ms_max.max(now.saturating_sub(h.held_at));
                t.updates.push(h.update);
            }
        }
        t
    }

    /// Counts updates as delivered once the receiver acknowledged them.
    pub fn delivered(&mut self, n: u64) {
        self.counts.delivered += n;
    }

    /// Users with updates held whose process is `proc`.
    pub fn users_of(&self, proc: proto::peer::ProcId) -> Vec<ClientId> {
        self.per_user
            .keys()
            .copied()
            .filter(|u| proto::peer::ProcId::of(*u) == proc)
            .collect()
    }
}

#[derive(Debug, Default)]
pub struct Taken {
    pub updates: Vec<Update>,
    pub expired: Vec<UpdateId>,
    pub held_ms_max: u64,
}
