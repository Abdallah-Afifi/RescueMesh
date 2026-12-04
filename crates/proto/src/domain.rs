//! The incident, resource and assignment model (spec pp. 2–3), the operations
//! clients can request, and what they get back. All data is synthetic.
//!
//! Times are milliseconds since the Unix epoch as stamped by the client that
//! sent the request. The planner treats the request's timestamp as "now", so
//! a plan never depends on the executing node's clock.

use crate::ids::{ClientId, IncidentId, ReqId, ResourceId};
use crate::presence::{PresenceAnswer, PresenceOp, PresenceQuery, PresenceWrite};
use serde::{Deserialize, Serialize};

/// A logical campus zone, a vertex of the synthetic campus graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ZoneId(pub u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Category {
    BlockedRoad,
    PowerOutage,
    LabIncident,
    Flooding,
    NetworkOutage,
    MedicalAssistance,
    TechnicalAssistance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum IncidentStatus {
    Open,
    Assigned,
    Resolved,
    Expired,
    /// A conflict that could not be resolved automatically (spec p. 3).
    Reconciling,
}

/// Severity from 1 (minor) to 5 (critical).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Severity(pub u8);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Incident {
    pub id: IncidentId,
    pub owner: ClientId,
    pub category: Category,
    pub zone: ZoneId,
    pub severity: Severity,
    pub reported_at_ms: u64,
    pub status: IncidentStatus,
    pub ttl_ms: u64,
    /// Optional small test attachment, represented by metadata only.
    pub attachment: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ResourceKind {
    Medic,
    Technician,
    SecurityOfficer,
    Vehicle,
    Generator,
    FirstAidKit,
    Volunteer,
}

/// Units of a resource held by one assignment until the assignment expires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    pub incident: IncidentId,
    pub units: u32,
    /// The assignment's `expires_at_ms`. From this time on the units count as
    /// free again, and the next plan that writes the resource releases them.
    pub expires_at_ms: u64,
}

/// A resource and how its units are split.
///
/// `capacity == available + Σ holds.units` always holds. A hold whose
/// expiry has passed still counts as held here until a plan writes the
/// resource; readers that need the units free at time `t` add the units of
/// holds with `expires_at_ms <= t` to `available`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceOffer {
    pub id: ResourceId,
    pub owner: ClientId,
    pub kind: ResourceKind,
    pub capacity: u32,
    pub available: u32,
    pub zone: ZoneId,
    pub expires_at_ms: u64,
    /// One entry per assignment still holding units, oldest first.
    pub holds: Vec<Hold>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Assignment {
    pub incident: IncidentId,
    pub resource: ResourceId,
    pub units: u32,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
}

/// What a client asks for. Every variant except `Query` changes state and
/// therefore goes through claim, propose and commit (Section 5.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Op {
    /// Report an incident; the executor computes a response plan.
    ReportIncident {
        category: Category,
        zone: ZoneId,
        severity: Severity,
        ttl_ms: u64,
        attachment: Option<String>,
    },
    OfferResource {
        kind: ResourceKind,
        capacity: u32,
        zone: ZoneId,
        lease_ms: u64,
    },
    UpdateResource {
        resource: ResourceId,
        available: u32,
        extend_lease_ms: Option<u64>,
    },
    /// Register, refresh, move or leave the directory (Phase 2, spec p. 4).
    /// Committed like any other write; applied by `crates/directory`.
    Presence(PresenceOp),
    /// Read-only. Answered by any node from its applied state, which may be
    /// slightly behind the coordinator's.
    Query(Query),
}

impl Op {
    pub fn is_write(&self) -> bool {
        !matches!(self, Op::Query(_))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Query {
    Incident(IncidentId),
    IncidentsInZone(ZoneId),
    Resource(ResourceId),
    /// The directory of online users.
    Presence(PresenceQuery),
    /// What changed in some zones since a log position: the catch-up read of
    /// a client that reconnects after being offline (Phase 2 plan,
    /// workstream A; design log DL-082). Answered by [`OpResult::Changes`].
    ChangesSince(ChangesSince),
}

/// Most distinct zones one [`Query::ChangesSince`] may name; more is refused.
pub const MAX_CHANGE_ZONES: usize = 64;
/// The largest `limit` a [`Query::ChangesSince`] may ask for. An answer is
/// never cut inside one log entry, so it can exceed the limit by the items
/// of one entry.
pub const MAX_CHANGE_ITEMS: u32 = 1_000;

/// A catch-up read: every incident and resource in `zones`, and every
/// assignment to an incident in `zones`, written after log position `after`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangesSince {
    /// At most [`MAX_CHANGE_ZONES`] distinct zones; duplicates are ignored.
    pub zones: Vec<ZoneId>,
    /// The `upto` of the client's previous answer, or 0 for everything.
    pub after: crate::ids::Seq,
    /// Most items wanted; capped at [`MAX_CHANGE_ITEMS`].
    pub limit: u32,
}

/// The answer to [`Query::ChangesSince`].
///
/// Each item appears once, as last written, at the log position of that
/// write. An item that was written after `after` and has since been pruned
/// is missing: it had expired at least `PRUNE_SLACK_MS` before the prune
/// (`incident::state`), so a client that holds an older copy already sees
/// it as expired by its own TTL or lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Changes {
    /// Each with the log position of its last write, which a client keeps as
    /// that copy's version (offline reconciliation, DL-087).
    pub incidents: Vec<(Incident, crate::ids::Seq)>,
    pub resources: Vec<(ResourceOffer, crate::ids::Seq)>,
    pub assignments: Vec<(Assignment, crate::ids::Seq)>,
    /// The answer holds every change in `zones` up to this log position.
    /// The client asks again with `after = upto` for anything newer.
    pub upto: crate::ids::Seq,
    /// False when the answer was cut at `limit`: more changes exist after
    /// `upto`, and the client should ask again straight away.
    pub complete: bool,
}

/// One client request as every module sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub id: ReqId,
    pub sent_at_ms: u64,
    pub op: Op,
}

/// A response plan (spec p. 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub incident: IncidentId,
    /// Higher is more urgent. Integer so every machine computes the same value.
    pub priority: i64,
    pub assignments: Vec<Assignment>,
    /// Recommended sequence of zones for the first assigned responder.
    pub route: Vec<ZoneId>,
    /// Prioritized responder list (spec p. 3): capable resources, best first,
    /// ranked by the total dispatch cost if the incident were given each one.
    /// The substitutes if the assigned responder cannot go (DL-059). The
    /// planner ranks up to `top_k` candidates but keeps only the best few
    /// (`incident::planner::RESPONDERS_KEPT`), so plans stay small in the log.
    pub responders: Vec<ResourceId>,
}

/// A state change carried by a committed `Result` entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Write {
    PutIncident(Incident),
    PutResource(ResourceOffer),
    PutAssignment(Assignment),
    /// Applied by the directory, not the incident state; never part of the
    /// planning snapshot (Phase 2 plan, decision 4).
    Presence(PresenceWrite),
}

/// What the client receives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpResult {
    Planned(Plan),
    Accepted,
    Incident(Option<Incident>),
    Incidents(Vec<Incident>),
    Resource(Option<ResourceOffer>),
    Presence(PresenceAnswer),
    /// The answer to a catch-up read ([`Query::ChangesSince`]).
    Changes(Changes),
    /// The operation was understood but cannot be applied, for example an
    /// update to a resource that does not exist.
    Refused(String),
}
