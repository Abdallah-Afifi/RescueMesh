//! The peer layer's use of discovery (workstream C's `client::Presence`).
//!
//! A user publishes its process's peer listener as its presence endpoint
//! ([`endpoint`]), so the directory answers "who is in zone Z" with the
//! addresses peers dial. Before disseminating in a zone, the process asks
//! the directory for the zone's users ([`ZoneDiscovery::refresh`]), at most
//! once per `p2p.discovery_refresh_ms` per zone; `Presence::discover` adds
//! its own short cache on top. The cloud carries the discovery query, never
//! the update itself.

use crate::node::PeerNode;
use client::{Presence, PresenceError};
use proto::{ClientId, Endpoint, PresenceFilter, ZoneId};
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The endpoint a user of `node`'s process registers in the directory.
pub fn endpoint(node: &PeerNode) -> Endpoint {
    Endpoint {
        addr: node.listen_addr().to_owned(),
    }
}

/// Asks the directory who is in `zone` and feeds the answer to `node`.
/// Returns how many users it listed.
pub async fn discover_zone(
    node: &PeerNode,
    presence: &Presence,
    zone: ZoneId,
    limit: u32,
) -> Result<usize, PresenceError> {
    let records = presence
        .discover(PresenceFilter::InZone(zone), limit)
        .await?;
    let users: Vec<(ClientId, String)> = records
        .into_iter()
        .map(|r| (r.user, r.endpoint.addr))
        .collect();
    node.learn_zone(zone, &users);
    Ok(users.len())
}

/// Rate-limits [`discover_zone`] per zone.
pub struct ZoneDiscovery {
    every: Duration,
    limit: u32,
    last: Mutex<BTreeMap<ZoneId, Instant>>,
}

impl ZoneDiscovery {
    pub fn new(refresh_ms: u64, limit: u32) -> ZoneDiscovery {
        ZoneDiscovery {
            every: Duration::from_millis(refresh_ms),
            limit,
            last: Mutex::new(BTreeMap::new()),
        }
    }

    /// Refreshes `zone` if its last answer is older than the interval.
    /// `Ok(None)` when the previous answer is still fresh.
    pub async fn refresh(
        &self,
        node: &PeerNode,
        presence: &Presence,
        zone: ZoneId,
    ) -> Result<Option<usize>, PresenceError> {
        {
            let last = self.last.lock().unwrap_or_else(|e| e.into_inner());
            if last.get(&zone).is_some_and(|t| t.elapsed() < self.every) {
                return Ok(None);
            }
        }
        let n = discover_zone(node, presence, zone, self.limit).await?;
        self.last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(zone, Instant::now());
        Ok(Some(n))
    }
}
