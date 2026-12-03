//! Digest checkpoints (design log DL-083): every node records the
//! directory's hash at the same log positions, so `rm-ctl directory` can
//! compare the three copies under load, when they are rarely at the same
//! applied position at the same moment.

use directory::{DIGEST_EVERY, DIGESTS_KEPT, DirCfg, PresenceState};
use proto::{
    ClientId, Endpoint, Entry, EntryKind, Epoch, NodeId, Op, OpResult, PresenceAnswer,
    PresenceInfo, PresenceOp, PresenceQuery, PresenceWrite, Query, ReqId, Request, ResourceKind,
    Role, Seq, StateMachine, Write, ZoneId,
};

const T0: u64 = 1_700_000_000_000;

fn presence_entry(seq: u64, user: u32, zone: u16, at: u64) -> Entry {
    let client = ClientId {
        machine: 2,
        process: 1,
        user,
    };
    let op = PresenceOp::Refresh {
        info: PresenceInfo {
            role: Role::Member,
            zone: ZoneId(zone),
            endpoint: Endpoint {
                addr: "10.0.0.5:7100".into(),
            },
            capabilities: vec![ResourceKind::Medic],
        },
        lease_ms: 30_000,
    };
    Entry {
        seq: Seq(seq),
        epoch: Epoch(1),
        kind: EntryKind::Result {
            req: ReqId {
                client,
                incarnation: 3,
                seq,
            },
            executor: NodeId(1),
            writes: vec![Write::Presence(PresenceWrite {
                user: client,
                incarnation: 3,
                req_seq: seq,
                sent_at_ms: at,
                op,
            })],
            result: OpResult::Presence(PresenceAnswer::Committed),
        },
    }
}

/// A log of `n` entries: presence churn among 300 users, with entries that
/// are not presence writes mixed in.
fn log(n: u64) -> Vec<Entry> {
    (1..=n)
        .map(|seq| {
            if seq % 7 == 0 {
                Entry {
                    seq: Seq(seq),
                    epoch: Epoch(1),
                    kind: EntryKind::Noop,
                }
            } else {
                let user = (seq * 2_654_435_761 % 300) as u32;
                presence_entry(seq, user, (seq % 30) as u16, T0 + seq * 20)
            }
        })
        .collect()
}

fn digest(s: &PresenceState<incident::State>) -> (Seq, u64, Vec<(Seq, u64)>) {
    let q = Request {
        id: ReqId {
            client: ClientId {
                machine: 0,
                process: 0,
                user: 0,
            },
            incarnation: 0,
            seq: 0,
        },
        sent_at_ms: T0,
        op: Op::Query(Query::Presence(PresenceQuery::Digest)),
    };
    match s.query(&q) {
        OpResult::Presence(PresenceAnswer::Digest {
            applied,
            hash,
            checkpoints,
            ..
        }) => (applied, hash, checkpoints),
        other => panic!("not a digest: {other:?}"),
    }
}

fn node() -> PresenceState<incident::State> {
    PresenceState::new(incident::State::new(), &DirCfg::default())
}

#[test]
fn checkpoints_are_taken_at_the_same_positions_with_the_same_hashes() {
    let entries = log(5 * DIGEST_EVERY + 300);
    let (mut a, mut b) = (node(), node());
    for e in &entries {
        a.apply(e);
    }
    // b lags: it has applied less, so its live hash differs from a's...
    for e in &entries[..entries.len() - 500] {
        b.apply(e);
    }
    let (applied_a, hash_a, cp_a) = digest(&a);
    let (applied_b, hash_b, cp_b) = digest(&b);
    assert_ne!(applied_a, applied_b);
    assert_ne!(hash_a, hash_b);
    // ...but the positions both have recorded carry the same hash.
    let want: Vec<Seq> = (1..=5).map(|k| Seq(k * DIGEST_EVERY)).collect();
    assert_eq!(cp_a.iter().map(|c| c.0).collect::<Vec<_>>(), want);
    assert_eq!(cp_b.len(), 4, "b is behind the fifth position");
    assert_eq!(&cp_a[..4], &cp_b[..]);
    // The checkpoints are not all equal: the directory changes between them.
    assert_ne!(cp_a[0].1, cp_a[1].1);
    // Once b catches up, everything agrees.
    for e in &entries[entries.len() - 500..] {
        b.apply(e);
    }
    assert_eq!(digest(&a), digest(&b));
}

#[test]
fn only_the_last_few_checkpoints_are_kept() {
    let mut a = node();
    for e in log((DIGESTS_KEPT as u64 + 3) * DIGEST_EVERY) {
        a.apply(&e);
    }
    let (_, _, cp) = digest(&a);
    assert_eq!(cp.len(), DIGESTS_KEPT);
    assert_eq!(
        cp.last().map(|c| c.0),
        Some(Seq((DIGESTS_KEPT as u64 + 3) * DIGEST_EVERY))
    );
    assert!(cp.windows(2).all(|w| w[0].0 < w[1].0));
}

#[test]
fn a_checkpoint_is_the_live_hash_at_its_position() {
    let entries = log(2 * DIGEST_EVERY);
    let mut a = node();
    let mut live_at_first = None;
    for e in &entries {
        a.apply(e);
        if e.seq == Seq(DIGEST_EVERY) {
            live_at_first = Some(digest(&a).1);
        }
    }
    let (_, live, cp) = digest(&a);
    assert_eq!(cp[0], (Seq(DIGEST_EVERY), live_at_first.unwrap()));
    assert_eq!(cp[1], (Seq(2 * DIGEST_EVERY), live));
}
