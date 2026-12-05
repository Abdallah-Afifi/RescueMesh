# Workstream E, Phase 2: offline operation

Owner: Sara Faheem. Scope (Phase 2 plan, workstream E): the client's offline mode, the outbox, reconnection, the offline workload and its measurements.

Sara built the first version: the outbox file, version vectors, an offline switch in the client middleware, and a reconnect routine behind an adapter for workstreams A and B (commit `0a8d1b4`). Reviewed at integration, it was not yet connected to the cloud. Abdallah completed it on the integration branch (design log DL-087): replay under the original request ids, catch-up through `ChangesSince`, a link that drops traffic both ways, the local cache and conflict detection, offline episodes in the load generator, the sweep, the analysis and the demo step.

## What it does

The link of one client process to the cloud is in one of three states (`crates/client/src/offline.rs`):

| Link | New writes | New reads | In flight |
|---|---|---|---|
| Online | sent | sent | as usual |
| Offline | queued in the outbox, under their own request id | answered from the local cache if it can, else refused | not sent again, replies ignored, writes join the outbox |
| Reconnecting | queued behind the outbox, so order is kept | sent | as usual |

Presence operations are not queued while the link is down, nor while it reconnects: an offline user should lapse from the directory, not refresh it late.

"Down" means no request is sent and no reply is taken. The TCP connections to the nodes stay open, and the middleware's round-trip probes, which are TCP handshakes, go on. The cloud sees no request from the process.

Every link change is a compare-and-swap. A write is queued only under the outbox lock, and only if the link is still down; reconnect puts the link up under that same lock. A write therefore can never be left in the outbox of a process that is online. An operator's `go_offline` during a reconnect is kept, and the episode continues. Only one reconnect runs at a time.

Reconnecting (`Middleware::reconnect`):
1. **Catch up.** Fetch what changed in the process's zones since the cache's log position (`ChangesSince`, paging until complete).
2. **Find conflicts.** A queued update whose target the cloud changed after the cache's last catch-up before the update was queued is a `concurrent_update`. The owner's change still goes in, since the owner is authoritative for its own resource (plan decision 9). The conflict is logged once per request and episode. The window is from that last catch-up, up to 2 s before the link went down, to step 1, so it has known limits:
   - **False positives:** a change in the last seconds before the link went down counts too, including the user's own update committed just before it. The cloud does not say who wrote a change.
   - **False negatives:** a change after step 1 but before the entry's replay is missed, as is one a lagging node had not yet applied when it answered step 1.
3. **Replay.** Send the outbox in order, each request under its original request id, with its timestamp renewed. The cloud times a write when it arrives. An old timestamp would drag the committed clients' clock back for every client (DL-072), since replays can be most of the recent writes. Obsolescence is still judged by the original time. The cloud's request table returns the stored result for one it had already committed (invariant I1), so replay is idempotent, including for a write that reached the cloud just before the link went down. A replay the cloud refuses is a `refused_on_replay` conflict. An entry whose TTL ran out first is obsolete: it is dropped and counted. An entry that can never be encoded (larger than a frame) is dropped as `unsendable`, so it cannot keep the process offline for good. Writes made meanwhile join the back of the queue. The link goes online only when the queue is empty, under its lock, so a new write never overtakes an older one.
4. **Catch up again,** to see the replayed writes committed.

If the cloud cannot be reached, or the link is taken down during a reconnect, the attempt stops with the link down. The outbox keeps what was not replayed, and the next attempt continues the same episode. The `reconciled` event reports the episode's totals:
- `offline_ms`: until the first attempt;
- `delay_ms`: from the first attempt until the final catch-up is done.

**Convergence.** The replay is serial, so reconnecting ends only if the process writes more slowly than one replay round trip; otherwise new writes keep joining the queue. At 800 ops/s over 12 processes, a process writes about 60 times a second. Replays ran at several hundred a second in the smoke runs, for example 656 in 2.7 s, catch-ups included.

A queued request's sequence number stays outstanding until its replay is answered, or until it is dropped as obsolete. `ackedUpTo` therefore waits for it, and the nodes keep its request-table row until then (DL-048). A read made offline takes no sequence number.

The outbox is also written to `client<m>-<p>.outbox.jsonl` beside the process's event log, one line per queued write, and emptied once drained (spec p. 3: "logged locally").

## Offline policy (spec p. 3–4, plan decision 9)

- **Allowed offline:**
  - Report incidents. New ids, so no conflict is possible.
  - Offer resources, and update one's own resources. The owner is authoritative; a concurrent cloud change is detected and logged, and the owner's change is applied.
  - Read the cache.
- **Not allowed:**
  - Presence operations, so the user lapses.
  - Claims on others' resources: there are none until workstream D's leases are merged. Under the plan they would be speculative, labelled, and reconciled by D's rules.
- **Best effort:**
  - The cache is as current as its last catch-up, about every 2 s while online.
  - The client's own queued writes are not visible in its cache until replayed.
- **Version vectors** (`VersionVector`) are kept for copies that peers change while offline. The cloud's log position stays the authority for committed state (plan decision 10). They come into use with the peer layer (workstream B), as do pending updates held for offline peers.

## Load generator, sweep, analysis, demo

- `rm-loadgen`:
  - `--offline-secs D` (length of an episode);
  - `--offline-every-secs F` (mean gap between episodes; 0 means one episode);
  - `--offline-first-secs S` (time of the first episode);
  - `--cache-sync-secs` (how often the cache is brought up to date while online).
  Each process takes its own link down. A process still offline at the end of the load reconnects during the drain.
- `experiments/sweeps/offline.toml`: offline duration 5, 10 and 20 s at 400 ops/s, and update rate 200 and 800 ops/s at 10 s offline, 5 seeds.
- `analysis/phase2_offline.py`: per run and per configuration:
  - the reconciliation delay (link back → online again);
  - replays and items fetched per episode;
  - conflicts by type, obsolete drops;
  - offline reads answered from the cache.
- Demo step 8, "Offline peer" (`experiments/demo.sh`): one more client process per client machine goes offline for 15 s while the others keep writing, and its episode is narrated from its event log.
- Replays and the cache's catch-up reads are logged with phase `reconcile`, so `analysis/analyze.py`'s latency and throughput leave them out.

## Results (emulated lab, DL-087, DL-092)

Sweep `experiments/sweeps/offline.toml`, 5 seeds, 30 runs, the final runs on the merged code; summary `results/summary/offline/offline.md`, figure `results/summary/offline/offline-delay.png`.

| Configuration | Episodes | Reconciliation delay p50 / p95 | Replayed / episode | Fetched / episode |
|---|---|---|---|---|
| 5 s offline, 400 ops/s | 129 | 3.1 / 3.7 s | 235 | 5,611 |
| 10 s offline, 400 ops/s | 100 | 6.2 / 7.1 s | 458 | 10,211 |
| 20 s offline, 400 ops/s | 70 | 9.1 / 13.5 s | 712 | 16,248 |
| 10 s offline, 200 ops/s | 107 | 2.6 / 3.1 s | 185 | 4,335 |
| 10 s offline, 400 ops/s (rate series) | 100 | 6.2 / 7.1 s | 458 | 10,205 |
| 10 s offline, 800 ops/s | 61 | 19.0 / 32.1 s | 1,526 | 32,863 |

- **Every episode reconciled.** All 567 did, with 0 writes stranded and none dropped as obsolete. 97–98% of reads made offline were answered from the cache.
- **Conflicts by type.** 3,668 `concurrent_update`, counted over the window described above, so false positives are included. 323 `refused_on_replay`, all of them the planner's re-plan cap under contention ("resources kept changing; please retry"), which online clients also meet at these rates, not conflicts with offline changes.
- **The delay grows with the time offline,** since there is more to fetch and replay. It **grows steeply with the write rate:** the replay is serial, about one commit (11 ms in the lab) per write, so a process replays at most about 90 writes a second. At 800 ops/s it writes about 63 a second while reconnecting, close to that bound. Replaying different users in parallel, each in order, would remove most of this (not built).

## Events

`offline_start`, `offline_end` (`offline_ms`), `offline_queued`, `offline_read` (`cached`), `conflict` (`conflict_type`), `reconciled` (`delay_ms`, `replayed`, `obsolete_dropped`, `fetched`, `pages`, `concurrent_updates`, `refused_on_replay`, `upto`). See `crates/proto/src/event.rs`.

## Tests

- `crates/client/tests/offline.rs`, against the stand-in cloud:
  - ids and `ackedUpTo` through queueing and replay;
  - a write in flight when the link goes down;
  - writes made while reconnecting;
  - obsolete entries.
- `crates/client/src/offline.rs` unit tests: version vectors, the outbox file, the cache.
- `crates/node/tests/phase2_localhost.rs`, `an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict`: against three real nodes. A client offline while another client's report takes its resource reads its cache, replays both writes, and reports one `concurrent_update`.
- `analysis/test_phase2_offline.py`.

## Not done

- **Pending updates held by other peers** for an offline peer: they arrive with workstream B's peer layer (`VersionVector` is ready for them).
- **Speculative claims and the `Reconciling` state:** workstream D.
- **A per-user switch:** the switch is per process, as decision 11 allows.
