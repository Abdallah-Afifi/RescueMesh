//! Zone subscriptions and bounded dissemination for one client process
//! (Phase 2 plan, decision 6; design log DL-088). No I/O: the runtime
//! carries out what this decides.
//!
//! **Who subscribes to a zone.** A user follows a zone if it said so (its
//! own process's subscriptions, or a peer's [`Hello`] or `Subscribe`), or if
//! the latest discovery answer for that zone lists it as present there: a
//! user in a zone wants that zone's incidents. Discovery answers replace the
//! previous answer for the same zone, so users that left, moved or expired
//! stop being targets.
//!
//! **Fan-out counts endpoints.** One peer listener serves every user of a
//! process (plan decision 5), and the receiving process delivers an update
//! to all of its users that follow the zone. Sending the same update to two
//! users of one process would only create a duplicate, so targets are
//! chosen among processes, and `f` bounds the processes one copy goes to.
//!
//! **Gossip** ([`Dissemination::Gossip`]). The origin sends the update to at
//! most `f` processes that host subscribers, chosen at random among those
//! not known to be unreachable, with `hop = 1`. A process that receives it
//! for the first time delivers it locally and, while `hop < h`, forwards it
//! to at most `f` more such processes, never back to the process it came
//! from or to the origin's, with `hop + 1`. Duplicates are dropped by the
//! seen set, so each process processes and forwards an update at most once,
//! and an update makes at most `f + f² + … + f^h` sends in all.
//!
//! **Direct fan-out** ([`Dissemination::Direct`]), the baseline. The origin
//! sends to every process that hosts subscribers, with `hop_limit = 1`, and
//! nobody forwards.
//!
//! **Unreachable subscribers.** The origin holds the update for every
//! subscriber whose process is known to be unreachable (the runtime's
//! pending store), in either mode.
//!
//! **What a receiver drops.** A duplicate (id in the seen set); a stale copy
//! (past its `expires_at_ms`, or older than the seen set's memory by the
//! origin's clock); an obsolete copy (this process already holds a newer or
//! equal version of the same item).

use crate::seen::SeenSet;
use crate::version::{Order, compare};
use client::rng::Rng;
use proto::config::{Dissemination, P2pCfg};
use proto::peer::{Hello, ItemKey, ItemVersion, Payload, ProcId, Update, UpdateId};
use proto::{ClientId, ZoneId};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Most item versions remembered for obsolescence checks.
const ITEMS_MAX: usize = 200_000;

#[derive(Debug, Default, Clone)]
struct Remote {
    /// Zones the user said it follows.
    explicit: BTreeSet<ZoneId>,
    /// Zone the latest discovery answer placed it in.
    present_in: Option<ZoneId>,
}

impl Remote {
    fn follows(&self, z: ZoneId) -> bool {
        self.present_in == Some(z) || self.explicit.contains(&z)
    }
}

/// One copy to send: to process `proc`, addressed to its user `to`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Target {
    pub proc: ProcId,
    pub to: ClientId,
}

/// The result of publishing.
#[derive(Debug, Clone)]
pub struct Published {
    pub update: Update,
    pub sends: Vec<Target>,
    /// Subscribers on unreachable processes, to hold the update for.
    pub hold_for: Vec<ClientId>,
    /// Users of this process that follow the zone (the origin excluded).
    pub local: Vec<ClientId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Receipt {
    Duplicate,
    /// Past its expiry, or too old to be checked against the seen set.
    Stale,
    /// This process already has a newer or equal version of the item.
    Obsolete,
    Fresh {
        /// Local users to deliver to.
        local: Vec<ClientId>,
        /// Copies to forward, with `hop` already raised.
        forward: Vec<Target>,
        /// The copy to forward (`hop` raised), boxed to keep the enum small.
        forwarded: Option<Box<Update>>,
    },
}

impl Receipt {
    pub fn as_str(&self) -> &'static str {
        match self {
            Receipt::Duplicate => "duplicate",
            Receipt::Stale => "expired",
            Receipt::Obsolete => "obsolete",
            Receipt::Fresh { .. } => "delivered",
        }
    }
}

#[derive(Debug)]
pub struct Disseminator {
    me: ProcId,
    strategy: Dissemination,
    fanout: usize,
    hops: u8,
    seen_ttl_ms: u64,
    rng: Rng,

    local: BTreeMap<ClientId, BTreeSet<ZoneId>>,
    remote: BTreeMap<ClientId, Remote>,
    addrs: BTreeMap<ProcId, String>,

    seen: SeenSet,
    /// Newest version of each item seen, with the item's expiry.
    items: HashMap<ItemKey, (ItemVersion, u64)>,
    next_seq: BTreeMap<ClientId, u64>,
    /// The number before every origin's first update.
    seq_base: u64,
}

impl Disseminator {
    pub fn new(me: ProcId, cfg: &P2pCfg, seed: u64) -> Disseminator {
        Disseminator {
            me,
            strategy: cfg.strategy,
            fanout: cfg.fanout as usize,
            hops: cfg.hops,
            seen_ttl_ms: cfg.seen_ttl_ms,
            rng: Rng::new(seed),
            local: BTreeMap::new(),
            remote: BTreeMap::new(),
            addrs: BTreeMap::new(),
            seen: SeenSet::new(cfg.seen_ttl_ms, cfg.seen_max),
            items: HashMap::new(),
            next_seq: BTreeMap::new(),
            seq_base: 0,
        }
    }

    /// Update numbers of this process start after `base` (its start time,
    /// in `peer::node`), so they differ from those of an earlier run.
    pub fn with_seq_base(mut self, base: u64) -> Disseminator {
        self.seq_base = base;
        self
    }

    pub fn me(&self) -> ProcId {
        self.me
    }

    pub fn strategy(&self) -> Dissemination {
        self.strategy
    }

    pub fn seen_len(&self) -> usize {
        self.seen.len()
    }

    // ------------------------------------------------------------ membership

    /// A user of this process now follows exactly `zones`.
    pub fn subscribe_local(&mut self, user: ClientId, zones: impl IntoIterator<Item = ZoneId>) {
        assert_eq!(ProcId::of(user), self.me, "{user} is not hosted here");
        self.local.insert(user, zones.into_iter().collect());
    }

    pub fn local_users(&self) -> Vec<(ClientId, Vec<ZoneId>)> {
        self.local
            .iter()
            .map(|(u, z)| (*u, z.iter().copied().collect()))
            .collect()
    }

    pub fn is_local(&self, user: ClientId) -> bool {
        self.local.contains_key(&user)
    }

    pub fn addr(&self, p: ProcId) -> Option<&str> {
        self.addrs.get(&p).map(String::as_str)
    }

    pub fn known_procs(&self) -> Vec<ProcId> {
        self.addrs.keys().copied().collect()
    }

    pub fn set_addr(&mut self, p: ProcId, addr: &str) {
        if p != self.me && usable_addr(addr) {
            self.addrs.insert(p, addr.to_owned());
        }
    }

    pub fn on_hello(&mut self, h: &Hello) {
        self.set_addr(h.proc, &h.listen);
        if h.proc == self.me {
            return;
        }
        // The hello lists every user of the process: one it no longer lists
        // follows nothing by its own choice any more.
        let listed: BTreeSet<ClientId> = h.users.iter().map(|(u, _)| *u).collect();
        for (u, r) in self.remote.range_mut(proc_range(h.proc)) {
            if !listed.contains(u) {
                r.explicit.clear();
            }
        }
        for (u, zones) in &h.users {
            if ProcId::of(*u) == h.proc {
                self.remote.entry(*u).or_default().explicit = zones.iter().copied().collect();
            }
        }
    }

    pub fn on_subscribe(&mut self, from: ProcId, user: ClientId, zones: &[ZoneId]) {
        if ProcId::of(user) != from || from == self.me {
            return; // a process speaks only for its own users
        }
        self.remote.entry(user).or_default().explicit = zones.iter().copied().collect();
    }

    /// The latest discovery answer for `zone`: the users online there, with
    /// their endpoints. Users of this process are skipped.
    pub fn learn_zone(&mut self, zone: ZoneId, users: &[(ClientId, String)]) {
        for r in self.remote.values_mut() {
            if r.present_in == Some(zone) {
                r.present_in = None;
            }
        }
        for (u, addr) in users {
            let p = ProcId::of(*u);
            if p == self.me {
                continue;
            }
            self.set_addr(p, addr);
            self.remote.entry(*u).or_default().present_in = Some(zone);
        }
    }

    /// Remote subscribers of `zone`, grouped by process.
    pub fn subscribers(&self, zone: ZoneId) -> BTreeMap<ProcId, Vec<ClientId>> {
        let mut by_proc: BTreeMap<ProcId, Vec<ClientId>> = BTreeMap::new();
        for (u, r) in &self.remote {
            let p = ProcId::of(*u);
            if p != self.me && r.follows(zone) && self.addrs.contains_key(&p) {
                by_proc.entry(p).or_default().push(*u);
            }
        }
        by_proc
    }

    fn local_followers(&self, zone: ZoneId, except: Option<ClientId>) -> Vec<ClientId> {
        self.local
            .iter()
            .filter(|(u, z)| Some(**u) != except && z.contains(&zone))
            .map(|(u, _)| *u)
            .collect()
    }

    fn pick(&mut self, mut cands: Vec<Target>, n: usize) -> Vec<Target> {
        // Partial Fisher–Yates with the seeded generator.
        let n = n.min(cands.len());
        for i in 0..n {
            let j = i + self.rng.below((cands.len() - i) as u64) as usize;
            cands.swap(i, j);
        }
        cands.truncate(n);
        cands.sort();
        cands
    }

    // ------------------------------------------------------------ data path

    /// A user of this process publishes `payload` to the followers of
    /// `zone`. `is_up` says whether a process is reachable as far as the
    /// runtime knows.
    #[allow(clippy::too_many_arguments)]
    pub fn publish(
        &mut self,
        origin: ClientId,
        zone: ZoneId,
        payload: Payload,
        version: ItemVersion,
        speculative: bool,
        expires_at_ms: Option<u64>,
        now_wall: u64,
        now: u64,
        is_up: impl Fn(ProcId) -> bool,
    ) -> Published {
        let seq = self.next_seq.entry(origin).or_insert(self.seq_base);
        *seq += 1;
        let id = UpdateId { origin, seq: *seq };
        let expires = expires_at_ms
            .or(payload.expires_at_ms())
            .unwrap_or(now_wall + self.seen_ttl_ms);
        let hop_limit = match self.strategy {
            Dissemination::Gossip => self.hops,
            Dissemination::Direct => 1,
        };
        let update = Update {
            id,
            zone,
            hop: 1,
            hop_limit,
            sent_at_ms: now_wall,
            expires_at_ms: expires,
            version,
            speculative,
            payload,
        };
        self.seen.insert(id, now);
        self.remember(&update);

        let mut up = Vec::new();
        let mut hold_for = Vec::new();
        for (p, users) in self.subscribers(zone) {
            if is_up(p) {
                up.push(Target {
                    proc: p,
                    to: users[0],
                });
            } else {
                // Once per process: the receiving process delivers to every
                // user of it that follows the zone (DL-091).
                hold_for.push(users[0]);
            }
        }
        let sends = match self.strategy {
            Dissemination::Direct => up,
            Dissemination::Gossip => {
                let f = self.fanout;
                self.pick(up, f)
            }
        };
        Published {
            local: self.local_followers(zone, Some(origin)),
            update,
            sends,
            hold_for,
        }
    }

    fn remember(&mut self, u: &Update) {
        if self.items.len() >= ITEMS_MAX {
            let now = u.sent_at_ms;
            self.items.retain(|_, (_, exp)| *exp > now);
        }
        if self.items.len() < ITEMS_MAX {
            self.items
                .insert(u.payload.key(), (u.version.clone(), u.expires_at_ms));
        }
    }

    /// An update addressed to `to` arrived from process `from`. With
    /// `may_forward` false (a pending delivery) it is never forwarded.
    #[allow(clippy::too_many_arguments)]
    pub fn on_update(
        &mut self,
        from: ProcId,
        to: ClientId,
        update: &Update,
        may_forward: bool,
        now_wall: u64,
        now: u64,
        is_up: impl Fn(ProcId) -> bool,
    ) -> Receipt {
        if !self.seen.insert(update.id, now) {
            return Receipt::Duplicate;
        }
        if update.expires_at_ms <= now_wall
            || (may_forward && update.sent_at_ms.saturating_add(self.seen_ttl_ms) <= now_wall)
        {
            return Receipt::Stale;
        }
        if let Some((have, exp)) = self.items.get(&update.payload.key())
            && *exp > now_wall
            && matches!(compare(have, &update.version), Order::Newer | Order::Same)
        {
            return Receipt::Obsolete;
        }
        self.remember(update);

        let mut local = self.local_followers(update.zone, None);
        if self.local.contains_key(&to) && !local.contains(&to) {
            local.push(to);
            local.sort();
        }

        let mut forward = Vec::new();
        let mut forwarded = None;
        if may_forward
            && self.strategy == Dissemination::Gossip
            && update.hop < update.hop_limit.min(self.hops)
        {
            let origin_proc = ProcId::of(update.id.origin);
            let cands: Vec<Target> = self
                .subscribers(update.zone)
                .into_iter()
                .filter(|(p, _)| *p != from && *p != origin_proc && is_up(*p))
                .map(|(p, users)| Target {
                    proc: p,
                    to: users[0],
                })
                .collect();
            let f = self.fanout;
            forward = self.pick(cands, f);
            if !forward.is_empty() {
                let mut next = update.clone();
                next.hop += 1;
                forwarded = Some(Box::new(next));
            }
        }
        Receipt::Fresh {
            local,
            forward,
            forwarded,
        }
    }

    /// Forgets expired ids and item versions.
    pub fn prune(&mut self, now_wall: u64, now: u64) {
        self.seen.prune(now);
        self.items.retain(|_, (_, exp)| *exp > now_wall);
    }
}

fn proc_range(p: ProcId) -> std::ops::RangeInclusive<ClientId> {
    ClientId {
        machine: p.machine,
        process: p.process,
        user: 0,
    }..=ClientId {
        machine: p.machine,
        process: p.process,
        user: u32::MAX,
    }
}

/// Whether an endpoint can be dialled: `host:port` with a non-zero port.
/// The load generator publishes `client<m>.<p>:0` until a listener exists
/// (DL-084); such placeholders are ignored.
pub fn usable_addr(addr: &str) -> bool {
    addr.rsplit_once(':')
        .and_then(|(h, p)| p.parse::<u16>().ok().map(|p| !h.is_empty() && p != 0))
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::{IncidentId, ReqId, Seq};

    fn user(p: u16, u: u32) -> ClientId {
        ClientId {
            machine: 1,
            process: p,
            user: u,
        }
    }

    fn proc(p: u16) -> ProcId {
        ProcId {
            machine: 1,
            process: p,
        }
    }

    fn ack(n: u32) -> Payload {
        Payload::Acknowledgment {
            incident: IncidentId {
                client: user(0, 0),
                incarnation: 1,
                seq: u64::from(n),
            },
            by: user(0, n),
            note: String::new(),
        }
    }

    fn cfg(strategy: Dissemination, f: u32, h: u8) -> P2pCfg {
        P2pCfg {
            strategy,
            fanout: f,
            hops: h,
            ..P2pCfg::default()
        }
    }

    /// Process 0 plus `n` other processes with one subscriber of zone 7 each.
    fn world(strategy: Dissemination, f: u32, h: u8, n: u16) -> Disseminator {
        let mut d = Disseminator::new(proc(0), &cfg(strategy, f, h), 42);
        d.subscribe_local(user(0, 1), [ZoneId(7)]);
        d.subscribe_local(user(0, 2), [ZoneId(7), ZoneId(8)]);
        let users: Vec<(ClientId, String)> = (1..=n)
            .map(|p| (user(p, 1), format!("127.0.0.1:{}", 9000 + p)))
            .collect();
        d.learn_zone(ZoneId(7), &users);
        d
    }

    fn publish(d: &mut Disseminator, now: u64) -> Published {
        d.publish(
            user(0, 1),
            ZoneId(7),
            ack(1),
            ItemVersion::default(),
            false,
            None,
            1_000_000 + now,
            now,
            |_| true,
        )
    }

    #[test]
    fn direct_fan_out_sends_to_every_subscriber_endpoint_with_no_forwarding() {
        let mut d = world(Dissemination::Direct, 2, 3, 10);
        let p = publish(&mut d, 0);
        assert_eq!(p.sends.len(), 10);
        assert_eq!(p.update.hop_limit, 1);
        assert_eq!(p.local, [user(0, 2)], "the other local follower");
    }

    #[test]
    fn gossip_sends_to_at_most_f_endpoints() {
        let mut d = world(Dissemination::Gossip, 3, 3, 10);
        let p = publish(&mut d, 0);
        assert_eq!(p.sends.len(), 3);
        assert_eq!(p.update.hop_limit, 3);
        let procs: BTreeSet<_> = p.sends.iter().map(|t| t.proc).collect();
        assert_eq!(procs.len(), 3, "distinct endpoints");
    }

    #[test]
    fn unreachable_subscribers_are_held_for_not_sent_to() {
        let mut d = world(Dissemination::Direct, 3, 3, 4);
        let p = d.publish(
            user(0, 1),
            ZoneId(7),
            ack(1),
            ItemVersion::default(),
            false,
            None,
            1_000,
            0,
            |p| p != proc(2),
        );
        assert_eq!(p.sends.len(), 3);
        assert_eq!(p.hold_for, [user(2, 1)]);
    }

    #[test]
    fn an_unreachable_process_is_held_for_once_however_many_users_follow() {
        // Its process delivers to every user of it that follows the zone, so
        // one held copy per process is enough (DL-091).
        let mut d = world(Dissemination::Direct, 3, 3, 4);
        let more: Vec<(ClientId, String)> = (1..=4)
            .flat_map(|p| (1..=5).map(move |u| (user(p, u), format!("127.0.0.1:{}", 9000 + p))))
            .collect();
        d.learn_zone(ZoneId(7), &more);
        let p = d.publish(
            user(0, 1),
            ZoneId(7),
            ack(1),
            ItemVersion::default(),
            false,
            None,
            1_000,
            0,
            |p| p != proc(2),
        );
        assert_eq!(p.sends.len(), 3);
        assert_eq!(p.hold_for.len(), 1, "{:?}", p.hold_for);
        assert_eq!(ProcId::of(p.hold_for[0]), proc(2));
    }

    #[test]
    fn a_receiver_forwards_once_while_hops_remain_and_never_back() {
        let mut d = world(Dissemination::Gossip, 2, 3, 6);
        let mut u = publish(&mut world(Dissemination::Gossip, 2, 3, 6), 0).update;
        u.id.origin = user(9, 1);
        let r = d.on_update(proc(3), user(0, 1), &u, true, 1_000_100, 1, |_| true);
        let Receipt::Fresh {
            local,
            forward,
            forwarded,
        } = r
        else {
            panic!("{r:?}")
        };
        assert_eq!(local, [user(0, 1), user(0, 2)]);
        assert_eq!(forward.len(), 2);
        assert!(forward.iter().all(|t| t.proc != proc(3)));
        assert_eq!(forwarded.unwrap().hop, 2);
        // The same id again, from anywhere: a duplicate, never forwarded.
        assert_eq!(
            d.on_update(proc(4), user(0, 1), &u, true, 1_000_200, 2, |_| true),
            Receipt::Duplicate
        );
    }

    #[test]
    fn nothing_is_forwarded_once_the_hop_limit_is_reached() {
        let mut d = world(Dissemination::Gossip, 2, 3, 6);
        let mut u = publish(&mut world(Dissemination::Gossip, 2, 3, 6), 0).update;
        u.id.origin = user(9, 1);
        u.hop = 3;
        match d.on_update(proc(3), user(0, 1), &u, true, 1_000_100, 1, |_| true) {
            Receipt::Fresh { forward, local, .. } => {
                assert!(forward.is_empty());
                assert_eq!(local.len(), 2, "still delivered locally");
            }
            r => panic!("{r:?}"),
        }
    }

    #[test]
    fn stale_and_obsolete_copies_are_not_delivered() {
        let mut d = world(Dissemination::Gossip, 2, 3, 3);
        let mut u = publish(&mut world(Dissemination::Gossip, 2, 3, 3), 0).update;
        u.id.origin = user(9, 1);
        u.expires_at_ms = 10;
        assert_eq!(
            d.on_update(proc(1), user(0, 1), &u, true, 11, 0, |_| true),
            Receipt::Stale
        );
        // Same item, newer version first, then an older one with a new id.
        let mut newer = u.clone();
        newer.id.seq = 50;
        newer.expires_at_ms = u64::MAX;
        newer.version.seq = Seq(9);
        assert!(matches!(
            d.on_update(proc(1), user(0, 1), &newer, true, 1_000_100, 1, |_| true),
            Receipt::Fresh { .. }
        ));
        let mut older = newer.clone();
        older.id.seq = 51;
        older.version.seq = Seq(8);
        assert_eq!(
            d.on_update(proc(2), user(0, 1), &older, true, 1_000_100, 2, |_| true),
            Receipt::Obsolete
        );
    }

    #[test]
    fn hellos_and_subscriptions_make_followers_and_discovery_replaces_presence() {
        let mut d = Disseminator::new(proc(0), &P2pCfg::default(), 1);
        d.on_hello(&Hello {
            proc: proc(5),
            listen: "127.0.0.1:7005".into(),
            users: vec![(user(5, 1), vec![ZoneId(3)]), (user(6, 1), vec![ZoneId(3)])],
            reply: false,
        });
        let s = d.subscribers(ZoneId(3));
        assert_eq!(s.len(), 1, "a process speaks only for its own users");
        d.learn_zone(ZoneId(4), &[(user(7, 1), "127.0.0.1:7007".into())]);
        assert_eq!(d.subscribers(ZoneId(4)).len(), 1);
        d.learn_zone(ZoneId(4), &[]);
        assert!(d.subscribers(ZoneId(4)).is_empty(), "left the zone");
        d.on_subscribe(proc(5), user(5, 1), &[]);
        assert!(d.subscribers(ZoneId(3)).is_empty(), "unsubscribed");
        // Placeholder endpoints from the load generator are not dialled.
        d.learn_zone(ZoneId(4), &[(user(8, 1), "client1.8:0".into())]);
        assert!(d.subscribers(ZoneId(4)).is_empty());
        let _ = ReqId {
            client: user(0, 0),
            incarnation: 0,
            seq: 0,
        };
    }
}
