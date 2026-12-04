//! The synthetic operation mix. Everything here is seeded: user `u` of
//! process `p` on machine `m` draws the same sequence of operations in every
//! run with the same seed (spec p. 8, repeatable workloads). All data is
//! synthetic.

use client::rng::{Rng, seed_from};
use proto::{Category, ClientId, Op, OpResult, Query, ReqId, ResourceKind, Severity, ZoneId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mix {
    pub report: u32,
    pub offer: u32,
    pub update: u32,
    pub query: u32,
    /// Claim a unit of one of the claim targets, or release a lease held
    /// (Phase 2, DL-090).
    pub claim: u32,
    /// Claim the response task of one of the target incidents.
    pub task: u32,
}

impl Mix {
    /// Parses `report=60,offer=20,update=15,query=5,claim=10,task=5`.
    /// Missing names are zero.
    pub fn parse(s: &str) -> Result<Mix, String> {
        let mut m = Mix {
            report: 0,
            offer: 0,
            update: 0,
            query: 0,
            claim: 0,
            task: 0,
        };
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (name, value) = part
                .split_once('=')
                .ok_or_else(|| format!("mix entry '{part}' is not name=weight"))?;
            let w: u32 = value
                .trim()
                .parse()
                .map_err(|_| format!("mix weight '{value}' is not a number"))?;
            match name.trim() {
                "report" => m.report = w,
                "offer" => m.offer = w,
                "update" => m.update = w,
                "query" => m.query = w,
                "claim" => m.claim = w,
                "task" => m.task = w,
                other => return Err(format!("unknown mix entry '{other}'")),
            }
        }
        if m.total() == 0 {
            return Err("mix weights sum to zero".into());
        }
        Ok(m)
    }

    fn total(&self) -> u64 {
        u64::from(self.report)
            + u64::from(self.offer)
            + u64::from(self.update)
            + u64::from(self.query)
            + u64::from(self.claim)
            + u64::from(self.task)
    }

    /// True if the mix makes claims, which need the claim targets.
    pub fn claims(&self) -> bool {
        self.claim + self.task > 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Report,
    Offer,
    Update,
    Query,
    Claim,
    Task,
    Release,
}

/// What claims aim at (DL-090): the same few items for every process, so
/// claims contend. Taken from the process's cache of the cloud's state: the
/// `k` oldest live resources and open incidents
/// (`worker::refresh_targets`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Targets {
    pub resources: Vec<ReqId>,
    pub tasks: Vec<ReqId>,
}

const CATEGORIES: [Category; 7] = [
    Category::BlockedRoad,
    Category::PowerOutage,
    Category::LabIncident,
    Category::Flooding,
    Category::NetworkOutage,
    Category::MedicalAssistance,
    Category::TechnicalAssistance,
];

const RESOURCES: [ResourceKind; 7] = [
    ResourceKind::Medic,
    ResourceKind::Technician,
    ResourceKind::SecurityOfficer,
    ResourceKind::Vehicle,
    ResourceKind::Generator,
    ResourceKind::FirstAidKit,
    ResourceKind::Volunteer,
];

/// Severity 1..=5 with 1 the most common and 5 the rarest.
const SEVERITY_WEIGHTS: [u64; 5] = [30, 25, 20, 15, 10];

const REMEMBER: usize = 32;
/// How long a reported incident stays open, and so how long the units given
/// to it are held. Shorter than the resource lease, so held units come back
/// while their resource is still offered; with 10 minutes, unserved
/// incidents piled up for 10 minutes and every plan and snapshot copy grew
/// with them (DL-075).
const INCIDENT_TTL_MS: u64 = 120_000;
const LEASE_MS: u64 = 300_000;
/// How long a claim's lease asks for by default (`--claim-lease-secs`).
pub const CLAIM_LEASE_MS: u64 = 10_000;

/// Draws operations for one simulated user.
pub struct UserGen {
    rng: Rng,
    zones: u16,
    mix: Mix,
    /// Resources this user created and was told about, for later updates.
    resources: Vec<ReqId>,
    incidents: Vec<ReqId>,
    reported: u64,
    /// Leases this user holds, with their expiry, to release some.
    leases: Vec<(ReqId, u64)>,
    claim_lease_ms: u64,
}

impl UserGen {
    pub fn new(seed: u64, user: ClientId, zones: u16, mix: Mix) -> UserGen {
        UserGen {
            rng: Rng::new(seed_from(&[
                seed,
                u64::from(user.machine),
                u64::from(user.process),
                u64::from(user.user),
            ])),
            zones: zones.max(1),
            mix,
            resources: Vec::new(),
            incidents: Vec::new(),
            reported: 0,
            leases: Vec::new(),
            claim_lease_ms: CLAIM_LEASE_MS,
        }
    }

    /// How long a claim's lease asks for.
    pub fn with_claim_lease(mut self, ms: u64) -> UserGen {
        self.claim_lease_ms = ms.max(1);
        self
    }

    /// A claim on one of the targets (one unit of a resource, or a task),
    /// or, half the time when the user holds a live lease, its release.
    /// Falls back to a report or an offer when there is nothing to claim.
    fn claim(&mut self, targets: &Targets, task: bool, now_ms: u64) -> (Op, Kind) {
        self.leases.retain(|(_, until)| *until > now_ms);
        if !self.leases.is_empty() && self.rng.below(2) == 0 {
            let i = self.rng.below(self.leases.len() as u64) as usize;
            let (lease, _) = self.leases.swap_remove(i);
            return (Op::ReleaseLease { lease }, Kind::Release);
        }
        let lease_ms = self.claim_lease_ms;
        if task {
            match self.pick(&targets.tasks) {
                Some(incident) => (
                    Op::ClaimTask {
                        incident,
                        lease_ms,
                        seen_version: None,
                    },
                    Kind::Task,
                ),
                None => (self.report(), Kind::Report),
            }
        } else {
            match self.pick(&targets.resources) {
                Some(resource) => (
                    Op::ClaimResource {
                        resource,
                        units: 1,
                        lease_ms,
                        seen_version: None,
                    },
                    Kind::Claim,
                ),
                None => (self.offer(), Kind::Offer),
            }
        }
    }

    fn zone(&mut self) -> ZoneId {
        ZoneId(self.rng.below(u64::from(self.zones)) as u16)
    }

    fn pick(&mut self, from: &[ReqId]) -> Option<ReqId> {
        (!from.is_empty()).then(|| from[self.rng.below(from.len() as u64) as usize])
    }

    fn offer(&mut self) -> Op {
        Op::OfferResource {
            kind: RESOURCES[self.rng.below(RESOURCES.len() as u64) as usize],
            capacity: 1 + self.rng.below(8) as u32,
            zone: self.zone(),
            lease_ms: LEASE_MS,
        }
    }

    fn report(&mut self) -> Op {
        let mut r = self.rng.below(SEVERITY_WEIGHTS.iter().sum());
        let mut severity = 1u8;
        for (i, w) in SEVERITY_WEIGHTS.iter().enumerate() {
            if r < *w {
                severity = i as u8 + 1;
                break;
            }
            r -= w;
        }
        self.reported += 1;
        let attachment =
            (self.rng.below(20) == 0).then(|| format!("synthetic-photo-{}", self.reported));
        Op::ReportIncident {
            category: CATEGORIES[self.rng.below(CATEGORIES.len() as u64) as usize],
            zone: self.zone(),
            severity: Severity(severity),
            ttl_ms: INCIDENT_TTL_MS,
            attachment,
        }
    }

    /// The next operation. Without claims in the mix, `targets` and
    /// `now_ms` are not used, and the draws are those of Phase 1.
    pub fn next_op(&mut self, targets: &Targets, now_ms: u64) -> (Op, Kind) {
        let mut r = self.rng.below(self.mix.total());
        let m = self.mix;
        if r < u64::from(m.claim) {
            return self.claim(targets, false, now_ms);
        }
        r -= u64::from(m.claim);
        if r < u64::from(m.task) {
            return self.claim(targets, true, now_ms);
        }
        r -= u64::from(m.task);
        if r < u64::from(m.report) {
            return (self.report(), Kind::Report);
        }
        r -= u64::from(m.report);
        if r < u64::from(m.offer) {
            return (self.offer(), Kind::Offer);
        }
        r -= u64::from(m.offer);
        if r < u64::from(m.update) {
            let known = self.resources.clone();
            return match self.pick(&known) {
                Some(resource) => (
                    Op::UpdateResource {
                        resource,
                        available: self.rng.below(9) as u32,
                        extend_lease_ms: (self.rng.below(4) == 0).then_some(LEASE_MS),
                    },
                    Kind::Update,
                ),
                // Nothing to update yet: create something instead.
                None => (self.offer(), Kind::Offer),
            };
        }
        let incidents = self.incidents.clone();
        let resources = self.resources.clone();
        let q = match self.rng.below(3) {
            0 => self.pick(&incidents).map(Query::Incident),
            1 => self.pick(&resources).map(Query::Resource),
            _ => None,
        }
        .unwrap_or_else(|| Query::IncidentsInZone(self.zone()));
        (Op::Query(q), Kind::Query)
    }

    /// Records that request `id` of this kind completed, so later operations
    /// can refer to what it created. An incident or resource is identified by
    /// the request that created it (DL-021).
    ///
    /// A granted lease is remembered, to be released later. One in
    /// `Reconciling` is not: its claimant waits for the owner's decision or
    /// the expiry (DL-090), so the time a pair spends there measures that.
    pub fn note(&mut self, kind: Kind, id: ReqId, result: &OpResult) {
        match result {
            OpResult::Claimed(l) => {
                if l.client == id.client {
                    self.leases.push((l.id, l.expires_at_ms));
                }
                return;
            }
            OpResult::Reconciling(_) => return,
            _ => {}
        }
        let list = match kind {
            Kind::Report => &mut self.incidents,
            Kind::Offer => &mut self.resources,
            _ => return,
        };
        if list.len() == REMEMBER {
            list.remove(0);
        }
        list.push(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn uid(u: u32) -> ClientId {
        ClientId {
            machine: 1,
            process: 2,
            user: u,
        }
    }

    fn rid(seq: u64) -> ReqId {
        ReqId {
            client: uid(1),
            incarnation: 1,
            seq,
        }
    }

    #[test]
    fn mix_parsing() {
        let m = Mix::parse("report=1, query = 3").unwrap();
        assert_eq!((m.report, m.offer, m.update, m.query), (1, 0, 0, 3));
        let m = Mix::parse("report=1,claim=2,task=3").unwrap();
        assert_eq!((m.claim, m.task), (2, 3));
        assert!(m.claims());
        assert!(Mix::parse("report=x").is_err());
        assert!(Mix::parse("fly=3").is_err());
        assert!(Mix::parse("report").is_err());
        assert!(Mix::parse("").is_err());
    }

    #[test]
    fn same_seed_same_operations_different_user_different_operations() {
        let mix = Mix::parse("report=60,offer=20,update=15,query=5").unwrap();
        let draw = |seed, user| {
            let mut g = UserGen::new(seed, uid(user), 30, mix);
            (0..50)
                .map(|_| g.next_op(&Targets::default(), 0).0)
                .collect::<Vec<_>>()
        };
        assert_eq!(draw(7, 1), draw(7, 1));
        assert_ne!(draw(7, 1), draw(8, 1));
        assert_ne!(draw(7, 1), draw(7, 2));
    }

    #[test]
    fn frequencies_follow_the_mix_and_values_are_in_range() {
        let mix = Mix::parse("report=60,offer=20,update=15,query=5").unwrap();
        let mut g = UserGen::new(1, uid(1), 30, mix);
        g.note(Kind::Offer, rid(1), &OpResult::Accepted);
        let mut counts = [0u32; 4];
        let n = 40_000;
        for _ in 0..n {
            let (op, kind) = g.next_op(&Targets::default(), 0);
            counts[kind as usize] += 1;
            match op {
                Op::ReportIncident { zone, severity, .. } => {
                    assert!(zone.0 < 30);
                    assert!((1..=5).contains(&severity.0));
                }
                Op::OfferResource { zone, capacity, .. } => {
                    assert!(zone.0 < 30 && (1..=8).contains(&capacity));
                }
                Op::UpdateResource { resource, .. } => assert_eq!(resource, rid(1)),
                other => assert!(matches!(other, Op::Query(_)), "{other:?}"),
            }
        }
        let share = |c: u32| f64::from(c) / f64::from(n);
        assert!((share(counts[0]) - 0.60).abs() < 0.02, "{counts:?}");
        assert!((share(counts[3]) - 0.05).abs() < 0.01, "{counts:?}");
    }

    #[test]
    fn update_without_a_known_resource_becomes_an_offer() {
        let mut g = UserGen::new(1, uid(1), 30, Mix::parse("update=1").unwrap());
        assert_eq!(g.next_op(&Targets::default(), 0).1, Kind::Offer);
        g.note(Kind::Offer, rid(5), &OpResult::Accepted);
        assert_eq!(g.next_op(&Targets::default(), 0).1, Kind::Update);
    }

    #[test]
    fn remembered_ids_are_bounded() {
        let mut g = UserGen::new(1, uid(1), 30, Mix::parse("query=1").unwrap());
        for s in 0..1000 {
            g.note(Kind::Report, rid(s), &OpResult::Accepted);
        }
        assert_eq!(g.incidents.len(), REMEMBER);
        assert_eq!(*g.incidents.last().unwrap(), rid(999));
    }

    #[test]
    fn claims_aim_at_the_targets_and_release_leases_held() {
        let mut g = UserGen::new(1, uid(1), 30, Mix::parse("claim=1,task=1").unwrap())
            .with_claim_lease(5_000);
        // Nothing to claim yet: an offer or a report instead.
        let (_, k) = g.next_op(&Targets::default(), 0);
        assert!(matches!(k, Kind::Offer | Kind::Report));
        let targets = Targets {
            resources: vec![rid(100)],
            tasks: vec![rid(200)],
        };
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..200 {
            let (op, kind) = g.next_op(&targets, 1_000);
            match (&op, kind) {
                (
                    Op::ClaimResource {
                        resource,
                        units,
                        lease_ms,
                        seen_version,
                    },
                    Kind::Claim,
                ) => {
                    assert_eq!((*resource, *units, *lease_ms), (rid(100), 1, 5_000));
                    assert!(seen_version.is_none(), "the client makes it speculative");
                    // Granted: the user now holds a lease to release.
                    let l = proto::Lease {
                        id: rid(300),
                        item: proto::ClaimItem::Resource(rid(100)),
                        client: uid(1),
                        owner: uid(9),
                        units: 1,
                        claimed_at_ms: 1_000,
                        updated_at_ms: 1_000,
                        requested_at_ms: 1_000,
                        expires_at_ms: 6_000,
                        item_expires_at_ms: 99_000,
                        seen_version: None,
                        reconciling_with: None,
                        granted_at: proto::Version(5),
                    };
                    g.note(kind, rid(300), &OpResult::Claimed(l));
                }
                (Op::ClaimTask { incident, .. }, Kind::Task) => assert_eq!(*incident, rid(200)),
                (Op::ReleaseLease { lease }, Kind::Release) => assert_eq!(*lease, rid(300)),
                other => panic!("{other:?}"),
            }
            seen.insert(kind as u8);
        }
        assert_eq!(seen.len(), 3, "claims, tasks and releases");
        // A lease in Reconciling is not released by its claimant.
        g.leases.clear();
        let paired = proto::Lease {
            id: rid(301),
            item: proto::ClaimItem::Resource(rid(100)),
            client: uid(1),
            owner: uid(9),
            units: 1,
            claimed_at_ms: 1_000,
            updated_at_ms: 1_000,
            requested_at_ms: 1_000,
            expires_at_ms: 6_000,
            item_expires_at_ms: 99_000,
            seen_version: Some(proto::Version(3)),
            reconciling_with: Some(rid(300)),
            granted_at: proto::Version(6),
        };
        g.note(Kind::Claim, rid(301), &OpResult::Reconciling(paired));
        assert!(g.leases.is_empty());
        // An expired lease is not released.
        g.leases = vec![(rid(300), 1_500)];
        for _ in 0..50 {
            assert_ne!(g.next_op(&targets, 2_000).1, Kind::Release);
        }
    }
}
