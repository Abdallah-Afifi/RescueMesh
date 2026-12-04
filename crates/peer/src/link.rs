//! Application-level acknowledgment and retransmission between two client
//! processes (`proto::peer` module docs, design log DL-088).
//!
//! This is the design of the nodes' `crates/node/src/link.rs` (DL-014,
//! DL-054), carried over to peer frames, with one addition the nodes do not
//! need: a peer can disappear for good. The nodes keep retransmitting to a
//! silent node until the membership view removes it; client processes have
//! no view, so this link decides on its own, by timeout, that its peer is
//! unreachable ([`PeerLink::failure`]).
//!
//! - **Sending.** Every message gets the next number `n` in this link's
//!   stream and is kept until the peer's cumulative `ack_up_to` covers it.
//!   The oldest unacknowledged messages are resent after `retransmit_ms`, at
//!   most [`LinkCfg::burst`] at a time, and the interval doubles up to
//!   [`LinkCfg::max_rto_ms`] while nothing is acknowledged. Acknowledgment
//!   progress resets it.
//! - **Giving up.** The peer is unreachable when the oldest message has been
//!   resent [`LinkCfg::max_retries`] times and is due again, or when nothing
//!   was acknowledged for [`LinkCfg::peer_timeout_ms`] while messages were
//!   waiting. The runtime then takes the waiting messages back
//!   ([`PeerLink::reset`]), holds the updates among them for later delivery,
//!   and starts a new stream.
//! - **Receiving.** A number already seen is a duplicate: it is dropped and
//!   acknowledged again. Messages may be delivered out of order; the
//!   dissemination layer does not depend on order, and waiting for a gap
//!   would stall live traffic behind a retransmission.
//! - **Acknowledging.** `ack_up_to` rides on every outgoing frame; if nothing
//!   else goes out within `ack_delay_ms`, a bare [`PeerMsg::Ack`] with
//!   `n = 0` carries it.
//! - **Streams.** A new stream (first contact, a reset after a failure, or a
//!   restarted process) always begins with a hello at `n = 1`. A receiver
//!   moves to a new stream when its id is newer than the current one, or
//!   when it opens with a hello; a stray frame of an older stream still in
//!   flight on an old connection is dropped and cannot reset the receiver.
//! - **Too much waiting.** Beyond [`LinkCfg::max_bodies`] waiting messages
//!   the oldest bodies are replaced by fillers that keep their numbers, as
//!   in the nodes' link.
//!
//! No I/O and no clock: the runtime passes monotonic milliseconds.

use proto::config::P2pCfg;
use proto::peer::{PEER_PROTOCOL_VERSION, PeerFrame, PeerMsg, ProcId};
use std::collections::{BTreeSet, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkCfg {
    pub retransmit_ms: u64,
    pub ack_delay_ms: u64,
    pub burst: usize,
    pub max_rto_ms: u64,
    pub max_bodies: usize,
    pub max_retries: u32,
    pub peer_timeout_ms: u64,
}

impl LinkCfg {
    pub fn from_p2p(c: &P2pCfg) -> LinkCfg {
        LinkCfg {
            retransmit_ms: c.retransmit_ms,
            ack_delay_ms: c.ack_delay_ms,
            burst: 256,
            max_rto_ms: (c.retransmit_ms * 8).max(1_000),
            max_bodies: 8_192,
            max_retries: c.max_retries,
            peer_timeout_ms: c.peer_timeout_ms,
        }
    }
}

/// Why a peer counts as unreachable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// The oldest message was resent `max_retries` times.
    Retries,
    /// No acknowledgment progress for `peer_timeout_ms`.
    Timeout,
}

impl Failure {
    pub fn as_str(self) -> &'static str {
        match self {
            Failure::Retries => "retries",
            Failure::Timeout => "timeout",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinkStats {
    pub sent_new: u64,
    pub retransmitted: u64,
    pub bare_acks: u64,
    pub delivered: u64,
    pub duplicates: u64,
    pub fillers_made: u64,
    /// Frames of an older stream, dropped.
    pub stale_stream: u64,
}

#[derive(Debug, Clone)]
struct Waiting {
    n: u64,
    /// `PeerMsg::Ack` for a filler.
    body: PeerMsg,
    sent_at: Option<u64>,
    /// Times resent.
    tries: u32,
}

/// What [`PeerLink::on_receive`] found in a frame.
#[derive(Debug, Default)]
pub struct Received {
    /// The body to act on, if new.
    pub body: Option<PeerMsg>,
    /// Messages of ours that this frame acknowledged for the first time.
    pub acked: Vec<PeerMsg>,
}

/// The reliable stream from this process to one peer process, and the
/// receive state of the peer's stream to this one.
#[derive(Debug)]
pub struct PeerLink {
    me: ProcId,
    stream: u32,
    cfg: LinkCfg,

    next_n: u64,
    waiting: VecDeque<Waiting>,
    fillers: usize,
    unsent_from: u64,
    rto: u64,
    force_retransmit: bool,
    /// Since when messages have waited without acknowledgment progress.
    waiting_since: Option<u64>,

    peer_stream: Option<u32>,
    recv_up_to: u64,
    seen_above: BTreeSet<u64>,
    ack_owed_since: Option<u64>,

    stats: LinkStats,
}

/// `a` is a later stream than `b` in serial-number order (RFC 1982), so the
/// comparison survives wrapping.
fn newer(a: u32, b: u32) -> bool {
    a != b && (a.wrapping_sub(b) as i32) > 0
}

impl PeerLink {
    pub fn new(me: ProcId, stream: u32, cfg: LinkCfg) -> PeerLink {
        PeerLink {
            me,
            stream,
            rto: cfg.retransmit_ms,
            cfg,
            next_n: 1,
            waiting: VecDeque::new(),
            fillers: 0,
            unsent_from: 1,
            force_retransmit: false,
            waiting_since: None,
            peer_stream: None,
            recv_up_to: 0,
            seen_above: BTreeSet::new(),
            ack_owed_since: None,
            stats: LinkStats::default(),
        }
    }

    pub fn stats(&self) -> LinkStats {
        self.stats
    }

    pub fn stream(&self) -> u32 {
        self.stream
    }

    /// Messages waiting for acknowledgment, fillers included.
    pub fn unacked(&self) -> usize {
        self.waiting.len()
    }

    pub fn bodies(&self) -> usize {
        self.waiting.len() - self.fillers
    }

    pub fn recv_up_to(&self) -> u64 {
        self.recv_up_to
    }

    // ------------------------------------------------------------ sending

    pub fn push(&mut self, body: PeerMsg) {
        let n = self.next_n;
        self.next_n += 1;
        self.waiting.push_back(Waiting {
            n,
            body,
            sent_at: None,
            tries: 0,
        });
        while self.bodies() > self.cfg.max_bodies {
            if let Some(w) = self.waiting.get_mut(self.fillers) {
                w.body = PeerMsg::Ack;
                self.fillers += 1;
                self.stats.fillers_made += 1;
            }
        }
    }

    /// True if sent messages have waited at least `age_ms` without any
    /// acknowledgment progress: the peer may have missed them while away.
    pub fn stalled(&self, now: u64, age_ms: u64) -> bool {
        self.waiting_since
            .is_some_and(|t| now.saturating_sub(t) >= age_ms)
    }

    /// Resend the waiting messages on the next poll, without touching the
    /// timeout: the peer said hello, so it may have missed them while away,
    /// but whether it acknowledges is still what decides it is Up (DL-091).
    pub fn resend_now(&mut self) {
        self.force_retransmit = true;
        self.rto = self.cfg.retransmit_ms;
    }

    /// Resend the waiting messages on the next poll, and start the timeout
    /// afresh: a new connection, or this process came back from offline.
    pub fn kick(&mut self, now: u64) {
        self.force_retransmit = true;
        self.rto = self.cfg.retransmit_ms;
        for w in &mut self.waiting {
            w.tries = 0;
        }
        if self.waiting.iter().any(|w| w.sent_at.is_some()) {
            self.waiting_since = Some(now);
        }
    }

    fn frame(&self, n: u64, body: PeerMsg) -> PeerFrame {
        PeerFrame {
            version: PEER_PROTOCOL_VERSION,
            from: self.me,
            stream: self.stream,
            n,
            ack_up_to: self.recv_up_to,
            body,
        }
    }

    /// Whether the peer should now count as unreachable.
    pub fn failure(&self, now: u64) -> Option<Failure> {
        let front = self.waiting.front()?;
        let sent_at = front.sent_at?;
        if front.tries >= self.cfg.max_retries && now >= sent_at + self.rto {
            return Some(Failure::Retries);
        }
        if self
            .waiting_since
            .is_some_and(|t| now >= t + self.cfg.peer_timeout_ms)
        {
            return Some(Failure::Timeout);
        }
        None
    }

    /// Everything to send now: retransmissions (oldest first), new
    /// messages, then a bare acknowledgment if one is owed and nothing else
    /// carried it.
    pub fn poll(&mut self, now: u64) -> Vec<PeerFrame> {
        let mut out = Vec::new();
        let sent_count = self.waiting.len() - (self.next_n - self.unsent_from) as usize;
        let oldest_due = self
            .waiting
            .front()
            .and_then(|w| w.sent_at)
            .is_some_and(|t| now >= t + self.rto);
        if sent_count > 0 && (self.force_retransmit || oldest_due) {
            for i in 0..sent_count.min(self.cfg.burst) {
                let w = &self.waiting[i];
                out.push(self.frame(w.n, w.body.clone()));
                let w = &mut self.waiting[i];
                w.sent_at = Some(now);
                w.tries = w.tries.saturating_add(1);
                self.stats.retransmitted += 1;
            }
            if !self.force_retransmit {
                self.rto = (self.rto * 2).min(self.cfg.max_rto_ms);
            }
        }
        self.force_retransmit = false;

        for i in sent_count..self.waiting.len() {
            let w = &self.waiting[i];
            out.push(self.frame(w.n, w.body.clone()));
            self.waiting[i].sent_at = Some(now);
            self.stats.sent_new += 1;
        }
        self.unsent_from = self.next_n;
        if !self.waiting.is_empty() && self.waiting_since.is_none() {
            self.waiting_since = Some(now);
        }

        if out.is_empty()
            && self
                .ack_owed_since
                .is_some_and(|t| now >= t + self.cfg.ack_delay_ms)
        {
            out.push(self.frame(0, PeerMsg::Ack));
            self.stats.bare_acks += 1;
        }
        if !out.is_empty() {
            self.ack_owed_since = None;
        }
        out
    }

    /// When [`PeerLink::poll`] next has something to do.
    pub fn next_due(&self) -> Option<u64> {
        if self.force_retransmit || self.unsent_from < self.next_n {
            return Some(0);
        }
        let retransmit = self
            .waiting
            .front()
            .and_then(|w| w.sent_at)
            .map(|t| t + self.rto);
        let ack = self.ack_owed_since.map(|t| t + self.cfg.ack_delay_ms);
        match (retransmit, ack) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn on_ack(&mut self, up_to: u64, now: u64) -> Vec<PeerMsg> {
        let mut acked = Vec::new();
        // An acknowledgment of numbers never sent refers to an older stream.
        if up_to >= self.unsent_from {
            return acked;
        }
        let mut progressed = false;
        while self.waiting.front().is_some_and(|w| w.n <= up_to) {
            let w = self.waiting.pop_front().expect("checked");
            progressed = true;
            if self.fillers > 0 {
                self.fillers -= 1;
            } else {
                acked.push(w.body);
            }
        }
        if progressed {
            self.rto = self.cfg.retransmit_ms;
            for w in &mut self.waiting {
                w.tries = 0;
            }
            self.waiting_since = self.waiting.front().and_then(|w| w.sent_at).map(|_| now);
        }
        acked
    }

    /// The peer is unreachable: give back every message still waiting (not
    /// the fillers) and start a new stream. The caller sends a hello first
    /// on the new stream.
    pub fn reset(&mut self) -> Vec<PeerMsg> {
        let fillers = self.fillers;
        let bodies = self
            .waiting
            .drain(..)
            .skip(fillers)
            .map(|w| w.body)
            .collect();
        self.stream = self.stream.wrapping_add(1);
        self.fillers = 0;
        self.next_n = 1;
        self.unsent_from = 1;
        self.rto = self.cfg.retransmit_ms;
        self.force_retransmit = false;
        self.waiting_since = None;
        bodies
    }

    // ------------------------------------------------------------ receiving

    pub fn on_receive(&mut self, frame: PeerFrame, now: u64) -> Received {
        let n = frame.n;
        let opens_stream = n == 1 && matches!(frame.body, PeerMsg::Hello(_));
        match self.peer_stream {
            Some(s) if s == frame.stream => {}
            Some(s) if !newer(frame.stream, s) && !opens_stream => {
                // A frame of an older stream: its numbers mean nothing now.
                self.stats.stale_stream += 1;
                return Received::default();
            }
            _ => {
                self.peer_stream = Some(frame.stream);
                self.recv_up_to = 0;
                self.seen_above.clear();
            }
        }
        let acked = self.on_ack(frame.ack_up_to, now);
        if n == 0 {
            return Received { body: None, acked };
        }
        self.ack_owed_since.get_or_insert(now);
        if n <= self.recv_up_to || self.seen_above.contains(&n) {
            self.stats.duplicates += 1;
            return Received { body: None, acked };
        }
        if n == self.recv_up_to + 1 {
            self.recv_up_to = n;
            while self.seen_above.remove(&(self.recv_up_to + 1)) {
                self.recv_up_to += 1;
            }
        } else {
            self.seen_above.insert(n);
        }
        if frame.body == PeerMsg::Ack {
            return Received { body: None, acked };
        }
        self.stats.delivered += 1;
        Received {
            body: Some(frame.body),
            acked,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::ZoneId;
    use proto::peer::Hello;

    fn cfg() -> LinkCfg {
        LinkCfg {
            retransmit_ms: 100,
            ack_delay_ms: 20,
            burst: 8,
            max_rto_ms: 800,
            max_bodies: 1_000,
            max_retries: 3,
            peer_timeout_ms: 2_000,
        }
    }

    fn proc(p: u16) -> ProcId {
        ProcId {
            machine: 1,
            process: p,
        }
    }

    fn sub(i: u16) -> PeerMsg {
        PeerMsg::Subscribe {
            user: proto::ClientId {
                machine: 1,
                process: 0,
                user: 0,
            },
            zones: vec![ZoneId(i)],
        }
    }

    fn hello(p: u16) -> PeerMsg {
        PeerMsg::Hello(Hello {
            proc: proc(p),
            listen: "127.0.0.1:1".into(),
            users: vec![],
            reply: false,
        })
    }

    fn deliver(to: &mut PeerLink, frames: &[PeerFrame], now: u64) -> Vec<PeerMsg> {
        frames
            .iter()
            .filter_map(|f| to.on_receive(f.clone(), now).body)
            .collect()
    }

    #[test]
    fn delivered_once_and_acknowledged_by_piggyback_or_bare_ack() {
        let (mut a, mut b) = (
            PeerLink::new(proc(1), 10, cfg()),
            PeerLink::new(proc(2), 20, cfg()),
        );
        a.push(sub(1));
        a.push(sub(2));
        let f = a.poll(0);
        assert_eq!(deliver(&mut b, &f, 1), [sub(1), sub(2)]);
        assert!(deliver(&mut b, &f, 2).is_empty(), "duplicates dropped");
        assert_eq!(b.stats().duplicates, 2);
        assert!(b.poll(20).is_empty());
        let ack = b.poll(21);
        assert_eq!((ack.len(), ack[0].n, ack[0].ack_up_to), (1, 0, 2));
        let r = a.on_receive(ack[0].clone(), 22);
        assert_eq!(r.acked, [sub(1), sub(2)]);
        assert_eq!(a.unacked(), 0);
    }

    #[test]
    fn retransmits_with_backoff_then_reports_the_peer_unreachable() {
        let mut a = PeerLink::new(proc(1), 1, cfg());
        a.push(sub(1));
        assert_eq!(a.poll(0).len(), 1);
        assert!(a.poll(99).is_empty());
        assert_eq!(a.poll(100).len(), 1); // try 1, rto -> 200
        assert_eq!(a.poll(300).len(), 1); // try 2, rto -> 400
        assert_eq!(a.failure(600), None);
        assert_eq!(a.poll(700).len(), 1); // try 3, rto -> 800
        assert_eq!(a.failure(1_499), None);
        assert_eq!(a.failure(1_500), Some(Failure::Retries));
        let back = a.reset();
        assert_eq!(back, [sub(1)]);
        assert_eq!(a.stream(), 2);
        assert_eq!(a.unacked(), 0);
    }

    #[test]
    fn a_peer_that_acknowledges_nothing_for_the_timeout_is_unreachable() {
        let mut a = PeerLink::new(
            proc(1),
            1,
            LinkCfg {
                max_retries: 100,
                ..cfg()
            },
        );
        a.push(sub(1));
        a.poll(0);
        for t in (100..2_000).step_by(100) {
            a.poll(t);
            assert_eq!(a.failure(t), None, "at {t}");
        }
        assert_eq!(a.failure(2_000), Some(Failure::Timeout));
    }

    #[test]
    fn acknowledgment_progress_restarts_the_timers() {
        let (mut a, mut b) = (
            PeerLink::new(proc(1), 1, cfg()),
            PeerLink::new(proc(2), 2, cfg()),
        );
        a.push(sub(1));
        a.push(sub(2));
        let f = a.poll(0);
        a.poll(100);
        a.poll(300);
        deliver(&mut b, &f[..1], 310);
        let ack = b.poll(400);
        a.on_receive(ack[0].clone(), 401);
        assert_eq!(a.unacked(), 1);
        assert_eq!(a.failure(2_300), None, "timeout counts from 401");
        assert_eq!(a.poll(501).len(), 1, "interval back to 100 ms");
    }

    #[test]
    fn stray_frames_of_an_old_stream_do_not_reset_the_receiver() {
        let (mut a, mut b) = (
            PeerLink::new(proc(1), 5, cfg()),
            PeerLink::new(proc(2), 9, cfg()),
        );
        a.push(hello(1));
        a.push(sub(1));
        let old = a.poll(0);
        deliver(&mut b, &old, 1);
        a.reset();
        a.push(hello(1));
        a.push(sub(2));
        let new = a.poll(10);
        assert_eq!(deliver(&mut b, &new, 11), [hello(1), sub(2)]);
        assert!(deliver(&mut b, &old[1..], 12).is_empty());
        assert_eq!(b.stats().stale_stream, 1);
        assert_eq!(b.recv_up_to(), 2);
    }

    #[test]
    fn a_restarted_peer_is_accepted_through_its_opening_hello() {
        let mut b = PeerLink::new(proc(2), 9, cfg());
        let mut a = PeerLink::new(proc(1), 1_000, cfg());
        a.push(hello(1));
        deliver(&mut b, &a.poll(0), 1);
        // a restarts with a random stream id that happens to be "older".
        let mut a2 = PeerLink::new(proc(1), 7, cfg());
        a2.push(hello(1));
        a2.push(sub(3));
        let f = a2.poll(5);
        assert!(deliver(&mut b, &f[1..], 6).is_empty(), "before the hello");
        assert_eq!(deliver(&mut b, &f[..1], 7), [hello(1)]);
        let f = a2.poll(105); // retransmission of both
        assert_eq!(deliver(&mut b, &f, 106), [sub(3)]);
    }

    #[test]
    fn many_messages_over_a_lossy_link_arrive_exactly_once() {
        let c = LinkCfg {
            burst: 64,
            max_retries: 1_000,
            peer_timeout_ms: 1_000_000,
            ..cfg()
        };
        let (mut a, mut b) = (
            PeerLink::new(proc(1), 1, c.clone()),
            PeerLink::new(proc(2), 2, c),
        );
        let mut x: u64 = 0x2545_f491_4f6c_dd1d;
        let mut lossy = |fs: Vec<PeerFrame>| -> Vec<PeerFrame> {
            fs.into_iter()
                .filter(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x % 10 >= 3
                })
                .collect()
        };
        let mut got = Vec::new();
        for now in 0..20_000u64 {
            if now < 5_000 && now % 5 == 0 {
                a.push(sub((now / 5) as u16));
            }
            let to_b = lossy(a.poll(now));
            got.extend(deliver(&mut b, &to_b, now));
            let to_a = lossy(b.poll(now));
            deliver(&mut a, &to_a, now);
        }
        assert_eq!(got.len(), 1_000);
        let mut zones: Vec<u16> = got
            .iter()
            .map(|m| match m {
                PeerMsg::Subscribe { zones, .. } => zones[0].0,
                _ => unreachable!(),
            })
            .collect();
        zones.sort_unstable();
        zones.dedup();
        assert_eq!(zones.len(), 1_000);
        assert_eq!(a.unacked(), 0);
    }
}
