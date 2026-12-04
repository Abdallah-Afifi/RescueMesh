//! The seen set: every update id this process has processed, each kept for
//! `seen_ttl_ms`, so a second copy is recognised and dropped (plan decision
//! 6, duplicate suppression).
//!
//! The set is bounded twice: entries expire, and beyond `max` the oldest
//! are forgotten early (counted, so it is visible if that ever happens).
//! A forgotten id could let a very late copy through, so the receiver also
//! drops any update older than `seen_ttl_ms` by its origin's clock
//! (`Disseminator::on_update`): an id is forgotten only after any copy of it
//! would be dropped as stale anyway.

use proto::peer::UpdateId;
use std::collections::{HashMap, VecDeque};

#[derive(Debug)]
pub struct SeenSet {
    ttl_ms: u64,
    max: usize,
    expires: HashMap<UpdateId, u64>,
    /// Insertion order with expiry; entries are monotone in expiry because
    /// every insertion uses the same TTL and a non-decreasing clock.
    order: VecDeque<(u64, UpdateId)>,
    evicted_early: u64,
}

impl SeenSet {
    pub fn new(ttl_ms: u64, max: usize) -> SeenSet {
        SeenSet {
            ttl_ms,
            max: max.max(1),
            expires: HashMap::new(),
            order: VecDeque::new(),
            evicted_early: 0,
        }
    }

    /// Records `id` and returns true if it was not already there.
    pub fn insert(&mut self, id: UpdateId, now: u64) -> bool {
        self.prune(now);
        if self.expires.contains_key(&id) {
            return false;
        }
        let exp = now + self.ttl_ms;
        self.expires.insert(id, exp);
        self.order.push_back((exp, id));
        while self.expires.len() > self.max {
            if let Some((_, old)) = self.order.pop_front() {
                self.expires.remove(&old);
                self.evicted_early += 1;
            }
        }
        true
    }

    pub fn contains(&self, id: &UpdateId, now: u64) -> bool {
        self.expires.get(id).is_some_and(|&e| e > now)
    }

    /// Forgets every id whose time is up.
    pub fn prune(&mut self, now: u64) {
        while let Some(&(exp, id)) = self.order.front() {
            if exp > now {
                break;
            }
            self.order.pop_front();
            if self.expires.get(&id) == Some(&exp) {
                self.expires.remove(&id);
            }
        }
    }

    pub fn len(&self) -> usize {
        self.expires.len()
    }

    pub fn is_empty(&self) -> bool {
        self.expires.is_empty()
    }

    /// Ids forgotten before their time because the set was full.
    pub fn evicted_early(&self) -> u64 {
        self.evicted_early
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::ClientId;

    fn id(seq: u64) -> UpdateId {
        UpdateId {
            origin: ClientId {
                machine: 1,
                process: 2,
                user: 3,
            },
            seq,
        }
    }

    #[test]
    fn an_id_is_new_once_and_forgotten_after_its_ttl() {
        let mut s = SeenSet::new(1_000, 100);
        assert!(s.insert(id(1), 0));
        assert!(!s.insert(id(1), 500));
        assert!(s.contains(&id(1), 999));
        assert!(!s.contains(&id(1), 1_000));
        assert!(s.insert(id(1), 1_000), "expired, so new again");
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn the_set_never_grows_past_its_bound() {
        let mut s = SeenSet::new(1_000_000, 50);
        for i in 0..200 {
            assert!(s.insert(id(i), i));
        }
        assert_eq!(s.len(), 50);
        assert_eq!(s.evicted_early(), 150);
        assert!(s.contains(&id(199), 200) && !s.contains(&id(0), 200));
    }
}
