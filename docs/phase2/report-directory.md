# Report draft: directory and discovery (workstream C)

Draft of the report sections "Directory and discovery design" and "Peer discovery flow" for the Phase 2 report. The design parts are complete; the results paragraphs are filled in after the sweeps. The cloud-side numbers (query latency, convergence, refresh cost) come from `results/summary/presence/` (A's presence sweep, DL-086); expiry accuracy and stale answers are not produced by any analysis yet (C). Code: `crates/directory`, `crates/proto/src/presence.rs`, `crates/client/src/presence.rs`. Decisions: DL-078 to DL-081.

## Directory and discovery design

The discovery service is a directory of the users who are online: for each user its role, logical zone, peer endpoint and the capabilities it advertises (spec p. 4). It is replicated on the three cloud nodes and must give the same answer on each of them.

**Records and operations.** A user is identified by its `ClientId`, and a request can only change its sender's record. There are four operations: register (the user comes online), refresh (it is still online), move (it changed zone) and deregister (it leaves on purpose). Each record holds the user, the incarnation of the client process that registered it, the role, zone, endpoint and capabilities, the registration and last refresh times, the expiry time and a version, which is the log position of the last entry that changed it (`proto::PresenceRecord`).

**How the directory is replicated.** Presence operations are ordinary writes on the Phase 1 path (DL-078). MWBE picks an executor, the executor checks the request (zone, lease bounds, number of capabilities, endpoint length) and wraps it as a write, the coordinator orders it in the log, and every node applies it once it is committed. The write carries the operation itself rather than a computed record, and each node applies the same rules to it in log order. Since the rules read nothing but the directory and the write, the three nodes hold the same directory after the same entries. This gives consistency, duplicate suppression and recovery from Phase 1 with no new protocol. The directory is kept beside the incident state, outside the planning snapshot, so thousands of presence records never add to the copy a commit may make (DL-072).

**Time.** No node's clock decides anything. A write is applied at the client's timestamp, capped at 5 s past the later of the user's own expiry and the median time of the other recent writers, the users that wrote within the last round of refreshes (DL-079, amended by DL-085). Pruning uses the median of the same writers. A median cannot be moved by a minority of wrong clocks, even all the users of one client machine, so no wrong clock can prune, hide or shorten anyone else's record. A record expires at that time plus the lease (30 s by default). Clients refresh every 10 s, so one refresh can be lost without the user going offline; if two in a row are lost, the user is offline from its expiry until the next attempt, which registers it again. Queries are answered at their own timestamp, so the same query gives the same answer on every node that applied the same entries.

**Queries.** A client can ask who is online, who is in a zone, who advertises a capability, who is in a zone with a capability, or for one user. Answers come from indexes kept in the same step as the records: zone to users, capability to users, and expiry to users. A zone-and-capability query walks the smaller of the two sets. Answers are capped at 500 records, in `ClientId` order, and say how many users matched and which log position they reflect. A digest query returns a hash of the whole directory, which is how we show the three nodes agree.

### Delayed heartbeats

A refresh is applied at the time it was sent, not when it was committed. A refresh sent inside the lease therefore extends it even if retries delayed it past the old expiry. If it was sent after the lease ran out, the user is already offline: the refresh then registers the user again, and the node logs it as `reregistered`. A refresh carries the user's full presence information for this reason, so no extra round trip is needed (DL-080). On the client, a user that sees no committed refresh for a whole lease registers again (`directory::Agent`).

### Expired registrations

A user is offline from its expiry time on: no query asked at or after that time returns it, on any node. The record itself is removed later, at fixed log positions (every 1,024 entries), once it expired 60 s before the pruning clock. Pruning at the same positions with a clock derived from the log keeps the nodes identical. A write stamped before the last prune is ignored, so a very late message cannot bring back a user whose history was pruned. Removals are logged as `presence_expire`.

### Duplicate registrations

There is one record per user. A request repeated with the same `reqID` is suppressed by the coordinator (invariant I1) and never applied twice. Each user also has a mark: the incarnation and sequence number of its last applied request. Within one run of the client, a request older than the mark is ignored, so a late retry cannot undo a newer move or bring back a user who left. A registration from another run of the client (a restarted process) replaces the record if it was sent after the mark; older registrations, and refreshes or moves from the other run, are ignored while the record is live. Incarnations are random, so "newer" is judged by the client's own clock, which both runs share (DL-080).

### Server failure

The directory is in the replicated log, so when a node is silenced the other two still hold it and answer queries. Presence writes need a majority like any other write, so they continue with two nodes. A silenced node answers nothing, and a node that is catching up leaves queries to its peers (DL-077).

### State reconstruction

A node that rejoins catches up through the log and applies the presence entries it missed, with the same rules, and so reaches the same directory. Pruning happens at log positions, not on a timer, so it also prunes the same records. The digest query shows the copies agree. The tests check that a node silenced during 2,000 writes of churn ends with the same digest as the others, and as a node rebuilt from the whole log.

### A user moving between zones

A move changes the user's zone and extends its lease in one write. The zone index is updated in the same step, so a zone query never returns the user in both zones or in neither. A move that arrives after the lease ran out registers the user in the new zone. The node logs `presence_move` with the old and new zones. On the client, a move clears the cached discovery answers.

## Peer discovery flow

1. On startup each user's client registers (`client::Presence::register`), and a background task refreshes every 10 s.
2. When the peer layer needs to reach users (for example the subscribers of a zone), it asks `Presence::discover` with a filter such as "in zone 5" or "in zone 5 with capability Medic".
3. If an answer for that filter is less than 1 s old, it comes from the client's cache, without the users whose lease has run out since. Otherwise the query goes to the three nodes and the first reply is used.
4. The answer lists each user's endpoint (its client process's peer listener). The peer layer then contacts those users directly; the cloud is not on that path.
5. When the user moves, it sends a move and drops its cache. When it shuts down, it deregisters.

Limits:
- A discovery answer can be up to the cache time old, plus the time the answering node is behind the coordinator, so it may include a user who has just left. The peer layer must therefore expect a peer not to answer (workstream B). The discovery sweep measures how often this happens.
- A client whose clock runs `d` ahead can stay listed up to `d` past its last refresh, because its own expiry is part of its cap. It cannot affect any other user while fewer than half of the recent writers have wrong clocks. A client more than a lease behind is never visible to others, and one more than 60 s behind is ignored after the next prune although it is told `Committed` (DL-085).
- One write per user per refresh interval goes through the log: 300 writes/s for 3,000 users with the defaults.

## Results (to fill in after the sweep)

- Discovery query latency against directory size and query rate: `discovery_query` events, `latency_us`, by `cached`.
- Presence-table convergence and expiry accuracy: from the last refresh's send time to the first query that no longer returns the user, on each node.
- Stale answers: how often an answer contains a user who had already left or expired by the answer's time.
- Commit-path cost of refreshes: Phase 1 latency with and without presence churn (with A).
