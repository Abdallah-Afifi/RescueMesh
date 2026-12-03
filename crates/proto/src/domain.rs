//! The incident, resource and assignment model (spec pp. 2–3), the operations
//! clients can request, and what they get back. All data is synthetic.
//!
//! Times are milliseconds since the Unix epoch as stamped by the client that
//! sent the request. The planner treats the request's timestamp as "now", so
//! a plan never depends on the executing node's clock.

use crate::ids::{ClientId, IncidentId, LeaseId, ReqId, ResourceId, Version};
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

/// A client-held reservation of units on a resource, for Phase 2 claims.
///
/// A lease is a hold the client owns directly. The invariant
/// `capacity == available + Σ holds.units + Σ active leases.units` always
/// holds, so a unit is never given to two clients. The lease ends when
/// `expires_at_ms` passes or the client releases it. If two clients both
/// think they hold the same units because one was offline, both leases are
/// kept with `reconciling_with` set to each other. An owner decision or the
/// first expiry ends the dispute.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub id: LeaseId,
    pub resource: ResourceId,
    pub client: ClientId,
    pub units: u32,
    pub expires_at_ms: u64,
    /// The version of the resource the client saw when it claimed. `None`
    /// means the claim was made online against the current committed state.
    pub seen_version: Option<Version>,
    /// Set when this lease and another lease both hold the same units after a
    /// speculative claim was committed late. The pair is visible to queries
    /// and peer updates until one is released or expires.
    pub reconciling_with: Option<LeaseId>,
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
    /// Claim units of a resource for a client-held lease.
    ///
    /// `seen_version` carries the resource version the client saw if the
    /// claim is speculative (made offline against a cached snapshot); the
    /// coordinator applies it even if the version has moved, and marks it
    /// `reconciling` if the units are no longer free. If `seen_version` is
    /// `None`, the claim is online and is refused the moment the units are
    /// not free.
    ClaimResource {
        resource: ResourceId,
        units: u32,
        lease_ms: u64,
        seen_version: Option<Version>,
    },
    /// Extend the lease the request already holds.
    RenewLease {
        lease: LeaseId,
        extend_ms: u64,
    },
    /// Release the lease. Units go back to the resource's available pool.
    ReleaseLease { lease: LeaseId },
    /// The resource owner picks which of two reconciling leases keeps the
    /// units. The other lease is released.
    ResolveReconciling { keep: LeaseId, drop: LeaseId },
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
    Lease(LeaseId),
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
    /// Insert or replace a lease. Also used to mark one `reconciling_with`
    /// another when a speculative claim is committed late.
    PutLease(Lease),
    /// Delete a lease. Used on release, on expiry and when a reconciling
    /// pair is resolved.
    DeleteLease(LeaseId),
}

/// What the client receives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OpResult {
    Planned(Plan),
    Accepted,
    Incident(Option<Incident>),
    Incidents(Vec<Incident>),
    Resource(Option<ResourceOffer>),
    /// The claim or renewal was committed.
    Claimed(Lease),
    /// The claim was committed but the units overlap with an existing lease.
    /// Both leases are kept until one is released, expires, or the owner
    /// resolves the dispute.
    Reconciling(Lease),
    Lease(Option<Lease>),
    /// The operation was understood but cannot be applied, for example an
    /// update to a resource that does not exist.
    Refused(String),
}
