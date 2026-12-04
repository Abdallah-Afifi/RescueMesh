//! Discovery and presence (Phase 2, workstream C; spec p. 4): the
//! replicated directory of online users, their zones, capabilities and
//! endpoints.
//!
//! - [`table`]: the directory and its apply rules, one subsection of the
//!   module docs per case the spec names (delayed heartbeats, expired and
//!   duplicate registrations, server failure, state reconstruction, zone
//!   moves), with indexes by zone, capability and expiry.
//! - [`node`]: how the node uses it. [`node::WithPresence`] plans presence
//!   writes; [`node::PresenceState`] applies them beside the incident state
//!   and answers presence queries.
//! - [`agent`]: the client's side: when to register, refresh, register
//!   again, move and leave, and a short-lived discovery cache.
//!
//! The types that cross the wire are in `proto::presence`. Design log
//! DL-078 to DL-081.
//!
//! Wiring into the node (two lines in `crates/node/src/main.rs`):
//!
//! ```text
//! let dir = directory::DirCfg::from_config(&cfg);
//! planner = Arc::new(directory::WithPresence::new(IncidentPlanner::from_config(&cfg), dir.clone()));
//! state   = Box::new(directory::PresenceState::new(State::new(), &dir).with_sink(...));
//! ```

pub mod agent;
pub mod node;
pub mod table;

pub use agent::{Agent, DiscoveryCache};
pub use node::{
    Change, DIGEST_EVERY, DIGESTS_KEPT, DirCfg, PresenceState, Sink, WithPresence, plan_presence,
};
pub use table::{Applied, Directory, Outcome, Pruned};
