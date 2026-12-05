# Workstream B, Phase 2: peer transport and bounded dissemination

Owner: Hanna Shehab. Scope (Phase 2 plan, workstream B):
- the peer listener and the links between client processes;
- the peer messages;
- peer failure detection;
- zone subscriptions and bounded dissemination;
- pending updates for offline peers;
- their measurements.

Hanna built the crate `crates/peer`, the messages in `crates/proto/src/peer.rs`, the `[p2p]` configuration, the peer event kinds, `rm-peer-bench` and its loopback sweep (design log DL-088). The push to `main` left out the crate root (`crates/peer/src/lib.rs`) and this document. Abdallah added both at integration (DL-091), along with:
- fixes from a review;
- the peer layer in `rm-loadgen`;
- demo step 7;
- the measurements in the emulated lab.

## What it does

**One peer listener per client process** (plan decision 5). One `PeerNode` per process listens on one TCP port. That address is the presence endpoint every user of the process registers in the directory (workstream C). A user is named by its `ClientId`, whose `(machine, process)` is its process (`ProcId::of`). So sockets are bounded by processes, not by users.

**Messages** (`proto::peer`), framed as on the cloud channels (4-byte length, postcard):

| Message | What it carries |
|---|---|
| `Hello` | the process's users and the zones they follow; opens every new stream; a reply says so |
| `Subscribe` | one user's zones, replacing its earlier list |
| `Update` | `UpdateId` (origin user, sequence), zone, `hop`, `hop_limit`, the origin's send time, an expiry, the copy's version (cloud `seq` plus a version vector, decision 10), a `speculative` label (decision 7), and one of five payloads: incident summary, incident update, resource offer, assignment update, acknowledgment |
| `Pending` | updates held for an addressee, delivered after its process says hello |
| `Ack` | a bare acknowledgment when nothing else is going out |

**Reliable links** (`link.rs`), the design of the nodes' links (DL-014, DL-054) carried over:
- Each direction between two processes is a numbered stream.
- Every frame carries `ack_up_to`, the highest number received in order.
- A sender keeps a message until it is acknowledged. It retransmits after 200 ms, doubling to 1.6 s.
- A receiver drops numbers it has already seen.
- TCP success alone never counts as delivery: a process that is offline accepts TCP data and drops it.

**Peer failure detection.** Client processes have no membership view, so each link decides on its own. A peer is Down after 3 s without acknowledgment progress while messages wait, or after 5 resends of one message.
- While a peer is Down, updates for it are held.
- A hello on a fresh stream probes the peer every 0.5 s, doubling to 5 s.
- Any frame from it marks it Up again, and what was held is delivered.
- If the peer comes back before it is marked Down, its hello makes the sender resend at once (DL-091).

**Zone subscriptions.** A user follows a zone if its process said so in a hello or a subscribe, or if the latest discovery answer for the zone lists it there.

**Bounded dissemination** (plan decision 6, `dissem.rs`; `p2p.strategy`):
- **Gossip** (`gossip`, the default, `f = 3`, `h = 3`):
  - the origin sends to at most `f` follower processes;
  - a process forwards an update once, on its first receipt, to at most `f` more, while `hop < h`, never back to the sender's or the origin's process;
  - so an update makes at most `f + f² + … + f^h` sends.
- **Direct fan-out** (`direct`, the baseline): the origin sends to every follower process, and nobody forwards.
- **Fan-out counts processes, not users.** A receiving process delivers to all its users that follow the zone.
- **Duplicate suppression.** Every process keeps the ids it has seen for 60 s (`seen.rs`) and drops a second copy. A copy older than that is dropped as stale, so a copy that outlives its entry is never processed twice. A copy older than a version already here is dropped as obsolete.

**Pending updates** (spec p. 4; plan decision 9; `pending.rs`). A sender holds updates for an unreachable process: once per process, since that process delivers to all its followers (DL-091).
- **Limits:**
  - at most `R = 32` per addressee;
  - never past the update's expiry, nor past 120 s;
  - at most 4,096 addressees at once.
- **Versions:** a newer version of the same item replaces an older held one; concurrent versions are both kept.
- **Delivery:** held updates go out in order on the process's hello.
- **Drops:** obsolete, expired or over a limit are dropped, and each drop is counted and logged (`pending_dropped`, with the reason).

**The offline switch** (decision 11). The peer layer obeys workstream E's `OfflineManager`: while the process's link is not Online, it sends nothing, drops every frame unacknowledged, and refuses to publish.
- When the link comes back, it resends at once and says hello to every known peer, which then delivers what it held.
- It waits for Online, not merely for the reconnection to begin. So the cloud's catch-up and the outbox replay come first, and the peers' pending updates after them: decision 9's order (DL-091).

## What goes through the cloud

- **Through the cloud:** registration and discovery (where the peers are).
- **Directly between processes:** everything peers exchange.

The cloud never carries peer payloads:
- `crates/peer/tests/cloud.rs` checks this against three real nodes;
- demo step 7 prints the bytes;
- the lab sweep compares the nodes' received bytes per client request with and without the peer layer.

## In `rm-loadgen` (`--p2p`, with `--presence`; DL-091)

- **Endpoint.** Each worker process runs one `PeerNode`, advertising the address of its machine that the cloud reaches. Its users register that address as their endpoint and follow their zone, including their new zone when they move.
- **What is shared.** When a user's write is committed, the user publishes it to the zone's followers, found through the directory (at most one discovery read per zone every 2 s):
  - a report as an incident summary, with an assignment update for each assignment its plan made;
  - an offer as a resource offer.

  These are copies of committed results: not speculative, and without a version, since the client is not told its commit's log position.
- **To the end of the drain.** The peer layer stays up until the end of the drain in every process, so updates held for a process still offline when the load ends can reach it.
- **Acknowledgments.** A follower that receives a summary acknowledges it with probability `--p2p-ack-permille / 1000` (default 0.1): spec p. 3, "incident summaries and acknowledgments".
- **Logging.** Each process logs `p2p_zones` every 5 s, the zones its users follow, so the analysis knows who should have received each update. Worker summaries carry the peer counters and the client-to-cloud bytes.

## Demo step 7, "Direct P2P exchange"

`rm-loadgen p2p-demo` (`experiments/demo.sh`, `--skip-p2p`), narrated as it runs:
1. Two client processes register in the directory, their peer listeners as endpoints.
2. One asks the directory who is in its zone; this is the only cloud traffic of the exchange.
3. It publishes incident summaries with a 2 KB photo each. The other receives them directly and acknowledges one.
4. The receiver goes offline. The sender holds its next update and delivers it when the receiver says hello.
5. The bytes: tens of kilobytes between the peers, none of them to the cloud.

## Configuration (`[p2p]`)

`strategy` (gossip / direct), `fanout` (`f`), `hops` (`h`), `seen_ttl_ms`, `seen_max`, `retention` (`R`), `pending_max_destinations`, `pending_max_ms`, `retransmit_ms`, `ack_delay_ms`, `max_retries`, `peer_timeout_ms`, `reconnect_min_ms`, `reconnect_max_ms`, `connect_timeout_ms`, `discovery_refresh_ms`. Defaults are in `crates/proto/src/config.rs`.

## Events

| Event | Fields |
|---|---|
| `p2p_send` | update, origin, zone, payload, strategy, targets, held, local, speculative, bytes, sent_at_ms |
| `p2p_recv` | update, zone, from, hop, duplicate, outcome (delivered, duplicate, obsolete, expired), delivered_to, latency_ms, pending |
| `p2p_forward` | update, zone, hop, targets |
| `pending_held` | update, to, held, reason |
| `pending_dropped` | update, to, reason |
| `pending_delivered` | to, updates, held_ms_max |
| `peer_down` | peer, reason |
| `peer_up` | peer, down_ms |
| `p2p_zones` | proc, zones (from `rm-loadgen`) |

## Measurements

- **Loopback** (`rm-peer-bench sweep`, `results/summary/p2p/`, DL-088): one machine, up to 64 processes with one user each, direct against gossip at several `f` and `h`, 3 seeds.
  - The offline rows do not measure holding for an offline peer. The bench shortened the timeout to 1 s and its offline windows were shorter than that, so they measured the resend bug fixed in DL-091.
- **Emulated lab** (`experiments/sweeps/p2p.toml`, `analysis/phase2_p2p.py`; results in `results/summary/p2p-lab/`, DL-091, DL-092): three client machines, 12 or 24 processes with 40 users each, the Phase 1 workload at 200 ops/s, 5 seeds. It compares:
  - direct against gossip (`f`, `h`);
  - a quarter of the processes going offline;
  - a baseline without the peer layer.
  It reports the delivery ratio against the processes that followed the zone, latency, copies and duplicates, hops, pending updates, and peer against cloud bytes.

  Results (report Section 10.2):
  - **Correct everywhere.** Of about 609,000 updates, none was delivered twice to a process, and none went beyond `h`. Latency was 2 ms at the median and 3–6 ms at p99.
  - **Direct fan-out** delivered to every follower, at one copy per delivery.
  - **Gossip.** `f = 3, h = 3` reached 96% of followers with 12 processes and 83% with 24, at about 2 copies per delivery. A zone here is followed by most processes, so gossip's forwards mostly reach processes that already have the update. At these zone sizes, direct fan-out is complete, and cheaper than gossip settings of similar reach; only `f = 2, h = 2` sends less, reaching 60% of followers.
  - **Offline peers.** Direct fan-out delivered all 64,499 held updates, a median of 6.1 s after publishing. Gossip delivered all but 456 of 91,993; those were dropped, oldest first, at `R = 32`.
  - **The nodes' received bytes** rose only from 174 to 185 KB/s with the peer layer (the discovery reads), while up to 1.5 MB/s went between the peers.

## Tests

- `crates/peer` has 37 tests:
  - unit tests: link, seen set, dissemination rules (including one hold per process), versions;
  - over real sockets: `tests/transport.rs` (including a peer back from a short silence), `tests/dissemination.rs`, `tests/pending.rs`;
  - with three real nodes: `tests/cloud.rs`.
- `analysis/test_phase2_p2p.py`.

## Known limits

- **`ack_up_to` does not name the stream it acknowledges.** After a process opens a new stream, an acknowledgment meant for the old one, still in flight, can acknowledge messages of the new one. That needs a retransmission burst to cross a probe; the peer timeout then recovers the link.
- **`Subscribe` replaces a user's zones,** and the link may deliver out of order. Two subscriptions retransmitted after a silence can arrive in the wrong order. The next discovery answer, or the user's next move, corrects it.
- **Zones a user declared are not forgotten** when its process leaves for good. It is probed, with backoff, until the run ends.
- **The offline switch is per process**, which decision 11 allows.
- **Nothing publishes `speculative` updates,** since the offline switch takes the whole process's peer traffic down while its changes are unconfirmed. Peer deliveries are not merged into workstream E's cache, which holds only committed state.
- **Publishing is by zone only;** there is no send to one user.
