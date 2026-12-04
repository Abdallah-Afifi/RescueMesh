//! Workstream B, Phase 2: the peer layer of one client process (design log
//! DL-088; `docs/workstream-b-phase2.md`).
//!
//! After discovery, client processes exchange updates directly, without the
//! cloud in the data path (spec p. 3). One [`PeerNode`] per client process
//! listens on one TCP port that is the presence endpoint of all its users
//! (plan decision 5). Updates travel over acknowledged, numbered streams
//! ([`link`]), are disseminated to a zone's subscribers by bounded gossip or
//! direct fan-out ([`dissem`], decision 6), are suppressed as duplicates by a
//! seen set ([`seen`]), compared by version ([`version`], decision 10), and
//! held for peers that are unreachable ([`pending`], decision 9).
//! [`discovery`] connects the layer to workstream C's directory.
//!
//! The messages are in `proto::peer`.

pub mod discovery;
pub mod dissem;
pub mod link;
pub mod node;
pub mod pending;
pub mod seen;
pub mod stats;
pub mod version;

pub use node::{
    Delivery, OfflineGate, PeerNode, PeerOpts, PeerStatus, PublishError, PublishReport,
    is_endpoint, strategy_name,
};
pub use stats::{PeerStats, StatsSnapshot};
