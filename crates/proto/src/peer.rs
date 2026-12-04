//! Peer-to-peer messages (Phase 2, workstream B; design log DL-088).
//!
//! After discovery, client processes talk to each other directly, over TCP,
//! without the cloud in the data path (spec p. 3, steps 4–5). Each client
//! process runs one peer listener shared by all its simulated users (plan
//! decision 5), so a user is reached at its process's endpoint and named by
//! its [`ClientId`]; [`ProcId::of`] gives the process that hosts a user.
//!
//! **Framing.** Every TCP frame is one [`PeerFrame`], with the same 4-byte
//! length prefix and body format as the cloud channels (`codec`).
//!
//! **Acknowledgment.** As between nodes (`msg` module docs, DL-054), each
//! direction between two processes is a numbered stream: `n` increases by
//! one per message, `stream` names the sender's current stream, and every
//! frame carries `ack_up_to`, the highest `n` received in order from the
//! destination. A sender keeps a message until `ack_up_to` covers it and
//! retransmits it otherwise; a receiver drops numbers it has already seen.
//! A bare [`PeerMsg::Ack`] with `n = 0` carries the acknowledgment when
//! nothing else is going out. TCP success alone is never treated as
//! delivery.
//!
//! **Dissemination.** An [`Update`] is named by its [`UpdateId`] (origin
//! user, origin sequence number), which never changes as it travels. Every
//! process keeps the ids it has seen and drops a second copy; `hop` counts
//! the transmissions so far and the update is not forwarded once it reaches
//! `hop_limit` (plan decision 6).

use crate::domain::{Assignment, Incident, ResourceOffer, ZoneId};
use crate::ids::{ClientId, IncidentId, ResourceId, Seq};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

/// Bumped on any incompatible change to the peer messages. Independent of
/// [`crate::msg::PROTOCOL_VERSION`]: the cloud channels did not change.
pub const PEER_PROTOCOL_VERSION: u16 = 1;

/// A client process, the owner of one peer listener (plan decision 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProcId {
    pub machine: u16,
    pub process: u16,
}

impl ProcId {
    /// The process that hosts `user`.
    pub fn of(user: ClientId) -> ProcId {
        ProcId {
            machine: user.machine,
            process: user.process,
        }
    }
}

impl fmt::Display for ProcId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "client{}.{}", self.machine, self.process)
    }
}

/// Names one update for its whole life: the user that published it and that
/// user's own counter, which starts at 1 when the process starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct UpdateId {
    pub origin: ClientId,
    pub seq: u64,
}

impl fmt::Display for UpdateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}#{}", self.origin, self.seq)
    }
}

/// The item an update is about. Two updates about the same item are
/// compared by their [`ItemVersion`]; the older one is obsolete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ItemKey {
    Incident(IncidentId),
    Resource(ResourceId),
    Assignment {
        incident: IncidentId,
        resource: ResourceId,
    },
    /// One user's acknowledgment of one incident.
    Ack {
        incident: IncidentId,
        by: ClientId,
    },
}

/// The version of the copy an update carries (plan decision 10): the log
/// position of the cloud's last write to the item, which is the authority
/// for committed state, and a version vector over the clients that changed
/// the copy since (empty for a copy of committed state). The vector has the
/// layout of `client::offline::VersionVector`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ItemVersion {
    pub seq: Seq,
    pub vv: BTreeMap<String, u64>,
}

/// What peers exchange (spec p. 3): incident summaries, incident updates,
/// resource offers, acknowledgments and assignment updates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    /// A newly reported incident, as committed (or speculative, if labelled).
    IncidentSummary(Incident),
    /// A later state of a known incident (status, severity).
    IncidentUpdate(Incident),
    ResourceOffer(ResourceOffer),
    AssignmentUpdate(Assignment),
    /// A user saw an incident and says so, for example a responder on its
    /// way. Lives until `expires_at_ms` of its update.
    Acknowledgment {
        incident: IncidentId,
        by: ClientId,
        note: String,
    },
}

impl Payload {
    pub fn key(&self) -> ItemKey {
        match self {
            Payload::IncidentSummary(i) | Payload::IncidentUpdate(i) => ItemKey::Incident(i.id),
            Payload::ResourceOffer(r) => ItemKey::Resource(r.id),
            Payload::AssignmentUpdate(a) => ItemKey::Assignment {
                incident: a.incident,
                resource: a.resource,
            },
            Payload::Acknowledgment { incident, by, .. } => ItemKey::Ack {
                incident: *incident,
                by: *by,
            },
        }
    }

    /// When the item itself stops mattering: the incident's TTL, the
    /// resource's lease, the assignment's expiry. `None` for an
    /// acknowledgment, whose update says.
    pub fn expires_at_ms(&self) -> Option<u64> {
        match self {
            Payload::IncidentSummary(i) | Payload::IncidentUpdate(i) => {
                Some(i.reported_at_ms.saturating_add(i.ttl_ms))
            }
            Payload::ResourceOffer(r) => Some(r.expires_at_ms),
            Payload::AssignmentUpdate(a) => Some(a.expires_at_ms),
            Payload::Acknowledgment { .. } => None,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Payload::IncidentSummary(_) => "incident_summary",
            Payload::IncidentUpdate(_) => "incident_update",
            Payload::ResourceOffer(_) => "resource_offer",
            Payload::AssignmentUpdate(_) => "assignment_update",
            Payload::Acknowledgment { .. } => "acknowledgment",
        }
    }
}

/// One disseminated update.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Update {
    pub id: UpdateId,
    /// The zone whose subscribers it is for.
    pub zone: ZoneId,
    /// Peer transmissions so far: 1 when the origin sends it.
    pub hop: u8,
    /// `h`: no process forwards it once `hop` has reached this.
    pub hop_limit: u8,
    /// The origin's wall clock when it published, for latency.
    pub sent_at_ms: u64,
    /// After this (origin wall clock) the update is obsolete everywhere.
    pub expires_at_ms: u64,
    pub version: ItemVersion,
    /// A change made while its author was offline, not yet committed by the
    /// cloud (plan decisions 7 and 9). Receivers must show it as such.
    pub speculative: bool,
    pub payload: Payload,
}

/// Sent first on every new stream, and in reply to one: who the sender is,
/// where its listener is, and which zones each of its users follows. A
/// process that held pending updates for these users delivers them now.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub proc: ProcId,
    /// `host:port` of the sender's peer listener.
    pub listen: String,
    /// The sender's users and the zones each subscribes to.
    pub users: Vec<(ClientId, Vec<ZoneId>)>,
    /// True for the answer to a hello, which is not answered again.
    pub reply: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PeerMsg {
    /// Carries only the frame's `ack_up_to` (`n = 0`), or fills a number
    /// whose content was given up (`n > 0`); never delivered.
    Ack,
    Hello(Hello),
    /// `user` now follows exactly `zones` (empty: none).
    Subscribe {
        user: ClientId,
        zones: Vec<ZoneId>,
    },
    /// An update for `to` and every other subscriber of its zone in the
    /// receiving process.
    Update {
        to: ClientId,
        update: Update,
    },
    /// Updates held for `to` while it was unreachable, delivered after its
    /// process said hello again. Never forwarded.
    Pending {
        to: ClientId,
        updates: Vec<Update>,
    },
}

impl PeerMsg {
    pub fn name(&self) -> &'static str {
        match self {
            PeerMsg::Ack => "ack",
            PeerMsg::Hello(_) => "hello",
            PeerMsg::Subscribe { .. } => "subscribe",
            PeerMsg::Update { .. } => "update",
            PeerMsg::Pending { .. } => "pending",
        }
    }
}

/// One TCP frame between two client processes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerFrame {
    pub version: u16,
    pub from: ProcId,
    /// The sender's stream incarnation towards this receiver.
    pub stream: u32,
    /// Position in that stream, from 1; 0 for a bare acknowledgment.
    pub n: u64,
    /// Highest `n` received in order from the receiver's current stream.
    pub ack_up_to: u64,
    pub body: PeerMsg,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{self, WireFormat};
    use crate::domain::{Category, IncidentStatus, Severity};
    use crate::ids::ReqId;

    fn user(u: u32) -> ClientId {
        ClientId {
            machine: 2,
            process: 1,
            user: u,
        }
    }

    #[test]
    fn every_peer_message_round_trips_in_both_formats() {
        let id = ReqId {
            client: user(4),
            incarnation: 7,
            seq: 3,
        };
        let incident = Incident {
            id,
            owner: user(4),
            category: Category::Flooding,
            zone: ZoneId(5),
            severity: Severity(3),
            reported_at_ms: 1_000,
            status: IncidentStatus::Open,
            ttl_ms: 60_000,
            attachment: None,
        };
        let mut vv = BTreeMap::new();
        vv.insert("client2.1".to_owned(), 2);
        let update = Update {
            id: UpdateId {
                origin: user(4),
                seq: 9,
            },
            zone: ZoneId(5),
            hop: 1,
            hop_limit: 3,
            sent_at_ms: 1_001,
            expires_at_ms: 61_000,
            version: ItemVersion { seq: Seq(12), vv },
            speculative: true,
            payload: Payload::IncidentSummary(incident),
        };
        let bodies = [
            PeerMsg::Ack,
            PeerMsg::Hello(Hello {
                proc: ProcId::of(user(4)),
                listen: "10.0.0.21:7400".into(),
                users: vec![(user(4), vec![ZoneId(5), ZoneId(6)])],
                reply: false,
            }),
            PeerMsg::Subscribe {
                user: user(4),
                zones: vec![ZoneId(1)],
            },
            PeerMsg::Update {
                to: user(8),
                update: update.clone(),
            },
            PeerMsg::Pending {
                to: user(8),
                updates: vec![update],
            },
        ];
        for format in [WireFormat::Postcard, WireFormat::Json] {
            for (i, body) in bodies.iter().enumerate() {
                let frame = PeerFrame {
                    version: PEER_PROTOCOL_VERSION,
                    from: ProcId::of(user(1)),
                    stream: 3,
                    n: i as u64,
                    ack_up_to: 2,
                    body: body.clone(),
                };
                let bytes = codec::encode_frame(format, &frame).unwrap();
                let back: PeerFrame =
                    codec::read_frame(format, &mut std::io::Cursor::new(bytes)).unwrap();
                assert_eq!(back, frame);
            }
        }
    }

    #[test]
    fn item_keys_tie_an_update_to_its_item() {
        let id = ReqId {
            client: user(1),
            incarnation: 1,
            seq: 1,
        };
        let a = Payload::Acknowledgment {
            incident: id,
            by: user(2),
            note: "on my way".into(),
        };
        assert_eq!(
            a.key(),
            ItemKey::Ack {
                incident: id,
                by: user(2)
            }
        );
        assert_eq!(a.expires_at_ms(), None);
        assert_eq!(ProcId::of(user(2)).to_string(), "client2.1");
    }
}
