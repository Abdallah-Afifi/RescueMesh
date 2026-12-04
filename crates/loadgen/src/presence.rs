//! The presence part of the workload (Phase 2, design log DL-084): with
//! `--presence`, every simulated user registers in the directory, keeps its
//! registration alive, moves between zones, asks who is around, and leaves
//! at the end. It runs beside the Phase 1 operation mix, through the same
//! client (one `reqID` sequence per user), and off by default, so the Phase 1
//! sweeps are unchanged.
//!
//! What each user publishes is drawn from the seed and its `ClientId`, so
//! the directory is the same in every run with the same seed.

use client::rng::{Rng, seed_from};
use client::{Client, EventLog, Presence};
use proto::config::PresenceCfg;
use proto::{ClientId, Endpoint, PresenceFilter, PresenceInfo, ResourceKind, Role, ZoneId};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::{self, Instant};

const KINDS: [ResourceKind; 7] = [
    ResourceKind::Medic,
    ResourceKind::Technician,
    ResourceKind::SecurityOfficer,
    ResourceKind::Vehicle,
    ResourceKind::Generator,
    ResourceKind::FirstAidKit,
    ResourceKind::Volunteer,
];

/// Most users one discovery query asks for.
pub const DISCOVER_LIMIT: u32 = 50;

/// How the presence workload behaves; from the command line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PresenceLoad {
    /// Mean seconds between one user's zone moves; 0: never.
    pub move_every_secs: f64,
    /// Mean seconds between one user's discovery queries; 0: never.
    pub discover_every_secs: f64,
    /// Registrations are spread evenly over this many milliseconds from the
    /// start, so thousands of users do not all register in one burst.
    pub spread_ms: u64,
    pub zones: u16,
}

/// The role, zone and capabilities a user publishes. Seeded: the same in
/// every run with the same seed. About 70% members with nothing to offer,
/// 15% responders with one or two capabilities, 10% volunteers and 5%
/// operators.
pub fn info_for(seed: u64, id: ClientId, zones: u16, endpoint: &str) -> PresenceInfo {
    let mut rng = Rng::new(seed_from(&[
        seed,
        u64::from(id.machine),
        u64::from(id.process),
        u64::from(id.user),
        0x9E5E,
    ]));
    let pick = |rng: &mut Rng| KINDS[rng.below(KINDS.len() as u64) as usize];
    let (role, capabilities) = match rng.below(100) {
        0..70 => (Role::Member, Vec::new()),
        70..85 => {
            let mut caps = vec![pick(&mut rng)];
            if rng.below(2) == 0 {
                caps.push(pick(&mut rng));
            }
            (Role::Responder, caps)
        }
        85..95 => (Role::Volunteer, vec![ResourceKind::Volunteer]),
        _ => (Role::Operator, Vec::new()),
    };
    PresenceInfo {
        role,
        zone: ZoneId(rng.below(u64::from(zones.max(1))) as u16),
        endpoint: Endpoint {
            addr: endpoint.to_owned(),
        },
        capabilities,
    }
    .normalized()
}

/// The address a user publishes. There is no peer listener yet (workstream
/// B); until there is, the address names the client process, which is
/// where that listener will run (Phase 2 plan, decision 5).
pub fn endpoint_for(machine: u16, process: u16) -> String {
    format!("client{machine}.{process}:0")
}

/// A discovery filter of the kinds the peer layer will use: the user's own
/// zone, the zone with a capability, or a capability anywhere.
fn filter(rng: &mut Rng, zone: ZoneId) -> PresenceFilter {
    let kind = KINDS[rng.below(KINDS.len() as u64) as usize];
    match rng.below(3) {
        0 => PresenceFilter::InZone(zone),
        1 => PresenceFilter::InZoneWithCapability(zone, kind),
        _ => PresenceFilter::WithCapability(kind),
    }
}

fn next_at(rng: &mut Rng, mean_secs: f64) -> Option<Instant> {
    (mean_secs > 0.0).then(|| Instant::now() + Duration::from_secs_f64(rng.exp(mean_secs)))
}

/// Builds the presence of one user over its client.
pub fn presence(
    client: Arc<Client>,
    info: PresenceInfo,
    cfg: &PresenceCfg,
    log: Arc<EventLog>,
) -> Arc<Presence> {
    Arc::new(Presence::new(client, info, cfg, Some(log)))
}

/// One user's presence from registration until `stop`, then it leaves.
/// Failures are left to the refresher, which registers again once a whole
/// lease has passed with nothing committed.
pub async fn run_user(
    p: Arc<Presence>,
    load: PresenceLoad,
    stop: Arc<AtomicBool>,
    mut rng: Rng,
    peer: Option<Arc<crate::p2p::P2p>>,
) {
    time::sleep(Duration::from_millis(rng.below(load.spread_ms.max(1)))).await;
    if stop.load(Ordering::Relaxed) {
        return;
    }
    let _ = p.register().await;
    let refresher = p.clone().spawn_refresher();
    let mut next_move = next_at(&mut rng, load.move_every_secs);
    let mut next_discover = next_at(&mut rng, load.discover_every_secs);
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        if next_move.is_some_and(|t| t <= now) {
            let here = p.zone();
            let mut to = ZoneId(rng.below(u64::from(load.zones.max(2))) as u16);
            if to == here {
                to = ZoneId((here.0 + 1) % load.zones.max(2));
            }
            if p.move_to(to).await.is_ok()
                && let Some(peer) = &peer
            {
                // The user follows its new zone on the peer layer too.
                peer.moved(p.client().id(), to);
            }
            next_move = next_at(&mut rng, load.move_every_secs);
        }
        if next_discover.is_some_and(|t| t <= now) {
            let f = filter(&mut rng, p.zone());
            let _ = p.discover(f, DISCOVER_LIMIT).await;
            next_discover = next_at(&mut rng, load.discover_every_secs);
        }
        let wake = [next_move, next_discover]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(now + Duration::from_millis(100))
            .min(now + Duration::from_millis(100));
        time::sleep_until(wake).await;
    }
    // Leave over two seconds, not all at once.
    time::sleep(Duration::from_millis(rng.below(2_000))).await;
    let _ = p.leave().await;
    refresher.abort();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(user: u32) -> ClientId {
        ClientId {
            machine: 2,
            process: 3,
            user,
        }
    }

    #[test]
    fn what_a_user_publishes_is_seeded() {
        let a = info_for(7, id(4), 30, "client2.3:0");
        assert_eq!(a, info_for(7, id(4), 30, "client2.3:0"));
        let differs = (0..50).any(|u| info_for(7, id(u), 30, "x") != info_for(8, id(u), 30, "x"));
        assert!(differs, "the seed must matter");
    }

    #[test]
    fn roles_capabilities_and_zones_are_valid_and_mixed() {
        let infos: Vec<_> = (0..2_000).map(|u| info_for(1, id(u), 30, "x")).collect();
        assert!(infos.iter().all(|i| i.zone.0 < 30));
        assert!(infos.iter().all(|i| i.capabilities.len() <= 2));
        let members = infos.iter().filter(|i| i.role == Role::Member).count();
        assert!((1_250..1_550).contains(&members), "{members} members");
        assert!(infos.iter().any(|i| i.role == Role::Responder));
        assert!(infos.iter().any(|i| i.role == Role::Operator));
        let zones: std::collections::BTreeSet<_> = infos.iter().map(|i| i.zone).collect();
        assert_eq!(zones.len(), 30);
    }

    #[test]
    fn the_endpoint_names_the_client_process() {
        assert_eq!(endpoint_for(3, 12), "client3.12:0");
        assert!(endpoint_for(u16::MAX, u16::MAX).len() <= directory::node::MAX_ENDPOINT_LEN);
    }
}
