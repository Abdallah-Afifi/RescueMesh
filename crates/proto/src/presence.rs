//! Discovery and presence (spec p. 4, Phase 2 plan workstream C): the
//! records of the replicated directory, the operations that change it and the
//! queries that read it. The rules that apply them live in `crates/directory`.
//!
//! A user is identified by its [`ClientId`]. The operations carry no user
//! field: the user is always the client that sent the request, so a client
//! can only register, refresh, move or remove itself.

use crate::domain::{ResourceKind, ZoneId};
use crate::ids::{ClientId, Seq, Version};
use serde::{Deserialize, Serialize};

/// What a user does on campus (spec p. 2). Only used for filtering and
/// display; it gives no rights.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Role {
    /// A campus participant who reports incidents and reads updates.
    Member,
    /// On duty to respond: medic, security, technician.
    Responder,
    Volunteer,
    /// Staff watching the system, such as the demo operator.
    Operator,
}

/// Where peers reach a user directly (Phase 2 plan, decision 5): the peer
/// listener of the user's client process. The user's [`ClientId`] tells the
/// process which of its users a peer message is for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Endpoint {
    /// `host:port` of the peer listener.
    pub addr: String,
}

/// What a user publishes about itself. Every operation that can create a
/// record carries all of it, so a late refresh or a move that arrives after
/// the record expired can re-create it without another round trip
/// (design log DL-079).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceInfo {
    pub role: Role,
    pub zone: ZoneId,
    pub endpoint: Endpoint,
    /// What the user can provide or do, sorted and without duplicates. The
    /// directory normalizes it; see [`PresenceInfo::normalized`].
    pub capabilities: Vec<ResourceKind>,
}

impl PresenceInfo {
    /// The same info with `capabilities` sorted and deduplicated, so equal
    /// sets compare and hash equal on every node.
    pub fn normalized(mut self) -> PresenceInfo {
        self.capabilities.sort();
        self.capabilities.dedup();
        self
    }
}

/// A presence-changing request from a user (spec p. 4: register, refresh
/// through a lease, move between zones, leave).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceOp {
    /// The user is online. Creates the record, or replaces one left by an
    /// earlier run of the same user.
    Register { info: PresenceInfo, lease_ms: u64 },
    /// The user is still online: extends the lease. If the record has already
    /// expired, this registers the user again.
    Refresh { info: PresenceInfo, lease_ms: u64 },
    /// The user moved to `info.zone`. Also extends the lease.
    Move { info: PresenceInfo, lease_ms: u64 },
    /// The user is going offline on purpose.
    Deregister,
}

impl PresenceOp {
    pub fn name(&self) -> &'static str {
        match self {
            PresenceOp::Register { .. } => "presence_register",
            PresenceOp::Refresh { .. } => "presence_refresh",
            PresenceOp::Move { .. } => "presence_move",
            PresenceOp::Deregister => "presence_deregister",
        }
    }
}

/// A committed presence change. It carries the operation itself, not a
/// computed record: every node applies the directory's rules to it in log
/// order, at the committed clock, so all nodes reach the same directory
/// without the coordinator comparing versions (design log DL-078).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceWrite {
    pub user: ClientId,
    /// The request's `incarnation` and `seq`, which order one user's
    /// operations (design log DL-080).
    pub incarnation: u32,
    pub req_seq: u64,
    /// The client's timestamp of the request.
    pub sent_at_ms: u64,
    pub op: PresenceOp,
}

/// One user in the directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceRecord {
    pub user: ClientId,
    /// The run of the client process that last registered.
    pub incarnation: u32,
    pub role: Role,
    pub zone: ZoneId,
    pub endpoint: Endpoint,
    pub capabilities: Vec<ResourceKind>,
    /// When this registration started, in committed client time.
    pub registered_at_ms: u64,
    /// The last register, refresh or move, in committed client time.
    pub refreshed_at_ms: u64,
    /// From this time on the user is offline and no query returns it.
    pub expires_at_ms: u64,
    /// The `seq` of the last entry that changed the record.
    pub version: Version,
}

/// Which users a query asks for (spec p. 4: who is online, who is in a zone,
/// who provides a capability).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PresenceFilter {
    Online,
    InZone(ZoneId),
    WithCapability(ResourceKind),
    InZoneWithCapability(ZoneId, ResourceKind),
    /// One user's record, if online.
    User(ClientId),
}

/// A read of the directory, answered from applied state by any node.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceQuery {
    /// Users matching `filter`, at most `limit` (and never more than the
    /// node's `presence.max_answer`), in `ClientId` order.
    Find { filter: PresenceFilter, limit: u32 },
    /// A fingerprint of the whole directory, for checking that the three
    /// nodes agree (`rm-ctl directory`).
    Digest,
}

/// The answer to a presence operation or query.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PresenceAnswer {
    /// The operation was committed. Every node applies it the same way; the
    /// client sees the outcome in later queries.
    Committed,
    Users {
        records: Vec<PresenceRecord>,
        /// How many users matched, including any left out by the limit.
        matched: u32,
        /// The log position the answer reflects.
        applied: Seq,
    },
    Digest {
        applied: Seq,
        /// Records stored, including expired ones not yet pruned.
        records: u32,
        /// Users online at the query's time.
        online: u32,
        /// FNV-1a over every stored record in `ClientId` order.
        hash: u64,
        /// The same hash taken at fixed log positions, oldest first
        /// (`directory::DIGEST_EVERY`). Every node takes it at the same
        /// positions, so under load, when the three nodes are rarely at the
        /// same applied position at once, they can still be compared at the
        /// latest position they all have (`rm-ctl directory`, DL-083).
        checkpoints: Vec<(Seq, u64)>,
    },
}
