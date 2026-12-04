//! Comparing the versions of two copies of one item (plan decision 10).
//!
//! The cloud's log position decides first: a copy written at a later log
//! position is newer. Between copies at the same log position, the version
//! vectors over the clients that changed them offline decide, using
//! workstream E's [`VersionVector`]; vectors that do not order mean two
//! concurrent offline changes, which is a conflict to surface, not to
//! resolve by dropping one.

use client::offline::{Causality, VersionVector};
use proto::peer::ItemVersion;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    /// The first is older than the second.
    Older,
    Same,
    Newer,
    Concurrent,
}

pub fn compare(a: &ItemVersion, b: &ItemVersion) -> Order {
    if a.seq != b.seq {
        return if a.seq < b.seq {
            Order::Older
        } else {
            Order::Newer
        };
    }
    let va = VersionVector(a.vv.clone());
    let vb = VersionVector(b.vv.clone());
    match va.compare(&vb) {
        Causality::Before => Order::Older,
        Causality::After => Order::Newer,
        Causality::Equal => Order::Same,
        Causality::Concurrent => Order::Concurrent,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::Seq;
    use std::collections::BTreeMap;

    fn v(seq: u64, vv: &[(&str, u64)]) -> ItemVersion {
        ItemVersion {
            seq: Seq(seq),
            vv: vv
                .iter()
                .map(|&(k, n)| (k.to_owned(), n))
                .collect::<BTreeMap<_, _>>(),
        }
    }

    #[test]
    fn the_log_position_decides_first_then_the_version_vector() {
        assert_eq!(compare(&v(3, &[("a", 9)]), &v(4, &[])), Order::Older);
        assert_eq!(compare(&v(4, &[]), &v(4, &[])), Order::Same);
        assert_eq!(
            compare(&v(4, &[("a", 1)]), &v(4, &[("a", 2)])),
            Order::Older
        );
        assert_eq!(
            compare(&v(4, &[("a", 2)]), &v(4, &[("a", 1)])),
            Order::Newer
        );
        assert_eq!(
            compare(&v(4, &[("a", 1)]), &v(4, &[("b", 1)])),
            Order::Concurrent
        );
    }
}
