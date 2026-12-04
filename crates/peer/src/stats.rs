//! Counters of one peer process, for the workstream B measurements (Phase 2
//! plan: delivery latency and ratio, duplicate rate, forwarding overhead,
//! peer bytes against cloud bytes). Cumulative; take differences between
//! samples. Logged once a second as a `resource_sample` with
//! `scope = "peer"` and the field names below.

use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($(#[$doc:meta])* $name:ident),* $(,)?) => {
        #[derive(Debug, Default)]
        pub struct PeerStats {
            $($(#[$doc])* pub $name: AtomicU64,)*
        }

        /// A copy of [`PeerStats`] at one moment.
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct StatsSnapshot {
            $($(#[$doc])* pub $name: u64,)*
        }

        impl PeerStats {
            pub fn snapshot(&self) -> StatsSnapshot {
                StatsSnapshot {
                    $($name: self.$name.load(Ordering::Relaxed),)*
                }
            }
        }

        impl StatsSnapshot {
            /// `(name, value)` for every counter, in declaration order.
            pub fn fields(&self) -> Vec<(&'static str, u64)> {
                vec![$((stringify!($name), self.$name),)*]
            }
        }
    };
}

counters! {
    /// Updates published by users of this process.
    published,
    /// Update copies sent by this process for the first time: the origin's
    /// sends and forwards (not retransmissions, not pending deliveries).
    update_sends,
    /// Of `update_sends`, the copies forwarded for other origins.
    forwarded,
    /// Update copies received (live and pending), duplicates included.
    updates_received,
    /// Received copies dropped because the id was already seen.
    duplicates,
    /// Received copies dropped as past their time.
    stale,
    /// Received copies dropped because a newer version was already here.
    obsolete,
    /// Updates handed to local users (one per update, not per user).
    delivered_updates,
    /// User deliveries: updates times local users that follow the zone.
    delivered_users,
    /// Sum and largest of the hop counts of fresh receipts.
    hop_sum,
    hop_max,
    /// Peer messages with a body sent for the first time, of every type.
    msgs_sent,
    /// Peer messages with a body received and delivered by the link.
    msgs_received,
    retransmits,
    bare_acks,
    link_duplicates,
    frames_tx,
    frames_rx,
    /// Bytes written to and read from peer connections, framing included.
    bytes_tx,
    bytes_rx,
    pending_held,
    pending_delivered,
    pending_dropped_obsolete,
    pending_dropped_retention,
    pending_dropped_expired,
    pending_dropped_destinations,
    /// Times a peer process was declared unreachable, and came back.
    peers_down,
    peers_up,
    /// Frames dropped because this process was offline.
    dropped_offline,
    decode_errors,
    connects,
    connect_failures,
}

impl PeerStats {
    pub fn add(&self, c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }

    pub fn max(&self, c: &AtomicU64, v: u64) {
        c.fetch_max(v, Ordering::Relaxed);
    }
}

impl StatsSnapshot {
    pub fn pending_dropped(&self) -> u64 {
        self.pending_dropped_obsolete
            + self.pending_dropped_retention
            + self.pending_dropped_expired
            + self.pending_dropped_destinations
    }
}
