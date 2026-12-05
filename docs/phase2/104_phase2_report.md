<!-- titlepage -->
RescueMesh: A Cloud-P2P Environment for Smart-Campus Emergency Response and Resource Coordination
CSCE 4411 – Term Project
Phase 2 Technical Report: Discovery, P2P Operation and Offline Reconciliation
Group 104
Dr. Amr El-Kadi
Abdallah Afifi 900225283
Joudy El Gayar 900222142
Sara Faheem 900231240
Hanna Mostafa 900222857
Youssef Badawy 900214672
Fall 2026
<!-- /titlepage -->

# Table of Contents

1. Abstract
2. Introduction
3. Project Overview and Requirements
4. System Architecture and Design
5. Distributed Coordination and Load Balancing
6. Discovery and Presence Service
7. Peer-to-Peer Communication
8. Offline Operation and Reconnection
9. Consistency, Replication, and Conflict Resolution
10. Communication Protocols and Message Formats
11. Implementation Details
12. Phase 1 Integration and End-to-End Workflows
13. Testing and Validation
14. Experimental Evaluation and Performance Analysis
15. Discussion and Limitations
16. Conclusion and Future Work
17. Individual Team Contributions
18. References
19. Appendices

# 1. Abstract

RescueMesh is a simulated smart-campus environment for emergency response and resource coordination. Users report incidents, offer and request resources such as medics, vehicles and generators, and receive response plans computed by a replicated cloud of three peer servers. Phase 1 built that cloud: per-request executor election by measured load (Metric-Weighted Bid Election, MWBE), a coordinator elected by majority vote that orders every state change in a small replicated log, failure detection, failover and the recovery of a server that returns from a silence.

Phase 2 adds the parts of the system that let users work with each other rather than only through the cloud. It adds five capabilities, all built on the Phase 1 write path so that the final system is one integrated whole:

- a **replicated discovery and presence service**, in which registrations, refreshes, moves and expiries are committed writes applied by deterministic rules, so the three servers hold identical directories;
- **direct peer-to-peer communication** between client processes after discovery, over acknowledged and retransmitted streams, with zone subscriptions, **bounded gossip** (fan-out *f*, hop limit *h*) or direct fan-out, **duplicate suppression**, and **pending updates** held with explicit retention limits for peers that are offline;
- a documented **best-effort offline policy**: an outbox replayed under the original request identifiers, a cache of the cloud's state, a catch-up read of what changed, and conflict detection on reconnection;
- **time-limited leases** on resources and response tasks, with first-commit-wins for online claims and a clearly visible `Reconciling` state for an offline claim that collided with a lease its client could not have seen;
- the **integration** of all of the above with the Phase 1 cloud, including measurements, automated experiments, and a scripted demonstration that covers the required scenarios (eight live, with scale/stress shown by the automated sweeps).

The system is written in Rust, in one workspace of ten crates (about 36,000 lines), and is tested by 340 automated Rust tests and 89 Python tests of the analysis pipeline. It was evaluated with 150 automated runs in an emulated six-machine lab, covering well over a million requests. The main results: presence adds no measurable latency to incident processing at up to 6,000 users and 648 presence writes a second, and all three servers applied each of 474,000 presence entries with the same outcome. Peer dissemination delivered no update twice in about 609,000 updates and never exceeded its hop limit; at the lab's zone sizes direct fan-out was complete, and cheaper than gossip of similar reach. Every one of 567 offline episodes reconciled with no write lost, at a delay set by the serial replay. Claims cost one commit, about 13 ms, and only about 1% of online claims raced with another planned on the same version. With every Phase 2 workload running at once and the coordinator silenced for 10 s, failover took 0.6–0.7 s and the directory stayed identical on all servers.

# 2. Introduction

## 2.1 Background and Motivation

A university campus during an emergency needs two kinds of coordination at once. Someone has to see the whole picture: which incidents are open, how severe they are, which resources exist and who should go where. And the people on the ground have to talk to each other quickly: a responder near an incident should learn about it without waiting for a central server, and a volunteer who acknowledges a task should be heard by those nearby.

Relying only on centralized services is fragile in exactly the situations where coordination matters most. A single server is a single point of failure; even a replicated cloud is a bottleneck when every message between two users nearby must travel to it and back; and campus networks lose connectivity in patches, so users regularly lose the cloud for seconds or minutes.

RescueMesh therefore combines the two models. The cloud, three replicated peer servers, remains the authority for shared state: incidents, resources, assignments, leases and the directory of who is online. Once users have found each other through the cloud's discovery service, they exchange incident summaries, resource offers, assignment updates and acknowledgments directly, peer to peer. When a user is cut off, it keeps working locally within a documented policy and reconciles when it returns.

## 2.2 Problem Statement

The problem is to build, as one integrated distributed system, a cloud-P2P environment in which:

- many simulated users on several client machines report incidents, offer and claim resources, and receive response plans from a replicated cloud that keeps working when one server fails (Phase 1);
- users can find each other through a replicated, consistent directory and then communicate directly, without the cloud in the data path, while messages are delayed, duplicated or lost and peers fail (Phase 2);
- users can go offline and come back without losing or silently overwriting work, and two users who claim the same resource or task under delay or disconnection are handled by an explicit conflict policy (Phase 2).

The difficulty is coordination across nodes that do not share memory or a clock. The three servers must agree on one history even when one of them is silenced and comes back with stale state. The directory must give the same answer from every server, even though users refresh, move and expire at their own times and their clocks disagree. Peer messages must reach the users who follow a zone without flooding the network, and each must be processed once even if it arrives by several paths. An offline user's changes must be merged with what happened meanwhile, and a resource must never be given to two users at once, even when one of them made its claim while cut off.

## 2.3 Project Objectives

- **Incident reporting and coordination.** Users report incidents; the cloud computes deterministic, explainable response plans that combine severity, age, distance, resource availability and responder capability.
- **Resource offering and requesting.** Users offer resources with a capacity and a lease, update them, and claim units of them.
- **Distributed discovery and presence.** A replicated directory answers who is online, who is in a zone, and who offers a capability, consistently on all servers.
- **Peer-to-peer communication.** After discovery, users exchange incident and resource updates directly, with subscriptions by zone, duplicate suppression and bounded forwarding.
- **Fault tolerance and recovery.** Service continues through the silence of any one server, including the coordinator, and a returning server reconstructs its state before it participates again.
- **Offline operation and synchronization.** A disconnected client keeps working within a documented best-effort policy and synchronizes when it reconnects.
- **Consistent handling of replicated information.** Every piece of shared state has a stated consistency model, and conflicts are detected and resolved or clearly surfaced, never silently overwritten.

## 2.4 Phase 2 Scope

**New in Phase 2.** The discovery and presence service (Section 6); the peer-to-peer layer with bounded dissemination and pending updates (Section 7); offline operation with an outbox, a cache, a catch-up read and conflict detection (Section 8); leases and claims on resources and response tasks with the `Reconciling` state (Section 9); the Phase 2 workloads, sweeps, analyses and demonstration scenarios (Sections 13–14).

**Carried forward from Phase 1.** The three-node cloud and its replicated log; MWBE executor election and the majority-vote coordinator election; the φ-accrual failure detector, view changes, failover and rejoin; the incident planner (priority by severity and age, Hungarian assignment over a campus zone graph); the client middleware (multicast to all three servers, request identifiers, adaptive timeouts and retries); the load generator, experiment runner, fault injection and analysis pipeline.

**Main technical improvements and extensions.** Presence and leases are committed through the unchanged Phase 1 write path rather than a separate mechanism, so failover and recovery cover them for free. A paged, position-stamped catch-up read (`ChangesSince`) serves both reconnecting clients and their caches. A per-entry change index and directory hashes at fixed log positions make convergence checkable while the system is under load. The client process became the unit of client-side state: one peer listener, one offline switch, one outbox and one cache per process, shared by its simulated users.

## 2.5 Report Organization

Section 3 states the requirements and assumptions. Section 4 presents the architecture, its components and the process/node model. Section 5 summarizes the Phase 1 election and load-balancing design that Phase 2 builds on. Sections 6–9 describe the Phase 2 services: discovery and presence, peer-to-peer communication, offline operation, and consistency, leases and conflicts. Section 10 specifies the protocols and message formats, and Section 11 the implementation. Section 12 explains how Phase 2 integrates with Phase 1 end to end. Section 13 covers testing and Section 14 the experimental evaluation. Section 11 also lists the design decisions changed during Phase 2 (Section 11.6). Section 15 discusses the results and limitations, and Section 16 concludes. Section 17 lists each member's contribution, followed by references and appendices.

# 3. Project Overview and Requirements

## 3.1 System Overview

RescueMesh runs on six machines: three cloud servers and three client machines. Each client machine runs a frontend and several worker processes, and each worker process simulates many users. A user is identified by a `ClientId` made of its machine, process and user number.

Users interact with the system in three ways:

- **With the cloud**, for everything that changes shared state. A request is multicast to all three servers, which elect one executor for it by load (MWBE). The executor plans it, the coordinator orders the result in the replicated log, and every server applies it. Incident reports, resource offers and updates, claims, and presence operations all take this path. Queries are answered by one server from its applied state.
- **With the directory**, to find each other. Users register their role, zone, capabilities and the endpoint of their process's peer listener, and refresh it on a lease. A user asks the directory who is in a zone or who has a capability.
- **With peers**, directly. A user publishes incident summaries, resource offers, assignment updates and acknowledgments to the followers of a zone, and receives theirs, over connections between client processes that do not pass through the cloud.

A client process can go offline. While it is offline it queues its writes, answers reads from a cache, and is invisible to its peers, which hold updates for it. When it comes back it catches up, replays its queue, and receives what its peers held.

## 3.2 Functional Requirements

- **Incident reporting.** Report an incident with category, zone, severity, TTL and an optional attachment; receive the plan's assignments.
- **Resource requests and offers.** Offer a resource with kind, capacity, zone and lease; update its availability; request units through a claim.
- **Service discovery.** Ask who is online, who is in a zone, who has a capability, or who is in a zone with a capability, and receive endpoints.
- **Presence management.** Register, refresh, move between zones and deregister; expire users whose lease ran out.
- **Peer communication.** Subscribe to zones; publish and receive incident summaries, incident updates, resource offers, assignment updates and acknowledgments directly.
- **Resource reservation.** Claim units of a resource, or the response task of an open incident, for a time-limited lease; renew and release it.
- **Synchronization and conflict handling.** Queue work while offline, replay it on reconnection, catch up on what changed, and detect and resolve or surface conflicts.

## 3.3 Non-Functional Requirements

- **Availability.** Service continues while any one of the three servers is unavailable for up to 20 s.
- **Fault tolerance.** No committed write is lost when a server fails; duplicate execution is prevented by request identifiers.
- **Scalability.** Adding users does not add sockets per user: connections scale with processes. The directory and peer layer are measured up to 6,000 users and 24 peer processes.
- **Consistency.** Each kind of state has a stated model (Section 9.1); the three servers hold the same incidents, resources, leases and directory after the same log entries.
- **Performance.** Request latency in the tens of milliseconds at the median under normal load; discovery queries answered in a few milliseconds.
- **Reliability.** Peer messages are acknowledged and retransmitted; a successful TCP write is never taken as delivery.
- **Recovery from network failures.** A returning server or client converges to the current state before it participates again.

## 3.4 Phase 2 Requirements and Deliverables

| Requirement (project description, Phase 2) | Where it is met |
|---|---|
| Replicated Discovery/Presence Service | Section 6; `crates/directory`; DL-078 to DL-086 |
| Direct P2P communication after discovery | Section 7; `crates/peer`; DL-088, DL-091 |
| Dissemination with duplicate suppression and bounded forwarding | Sections 7.3–7.5 |
| Disconnection and reconnection with a documented best-effort offline policy | Section 8; `crates/client/src/offline.rs`; DL-087 |
| Lease/reservation handling with conflict detection and reconciliation | Sections 9.5–9.6; `crates/incident/src/claims.rs`; DL-089, DL-090 |
| Integration with the Phase 1 cloud, end to end | Section 12; demo steps 1–9; integrated sweep |
| Experimental evaluation and validation | Sections 13–14; DL-092 |
| Required demonstration scenarios (nine) | Section 12.5 (Table 12.1) and Appendix G |

Table: Table 3.1. Phase 2 requirements and where they are met.

## 3.5 Assumptions and Constraints

- **Network and node assumptions.** Six machines on one switched subnet with a round trip of about 3 ms. Processes communicate only by messages (TCP for requests, replication and peer traffic; UDP for server heartbeats). Clocks are loosely synchronized by NTP; no correctness rule depends on them, and the directory and leases take their times from the log.
- **Failure assumptions.** Crash-silence failures: a server or client process stops sending and receiving for a period and returns with its memory intact. At most one of the three servers is unavailable at a time. Messages may be delayed, duplicated, reordered or lost. No Byzantine behaviour is assumed.
- **Scope of the educational simulation.** Users, incidents, zones and resources are synthetic. The campus is a graph of logical zones. A simple command-line frontend drives the system; there is no graphical user interface.
- **RescueMesh is a simulation** built for a distributed-systems course. It is not intended for, and must not be used for, real emergency response.

# 4. System Architecture and Design

## 4.1 Overall Architecture

RescueMesh has two tiers that do different jobs (Figure 4.1).

**The cloud** is three peer servers, each a single `rm-node` process. Logically the servers are peers: each receives every request, each can be elected to execute it, and each holds a full replica of the shared state. One of them is also the coordinator, elected by majority vote, which orders committed results in a replicated log; it does not compute plans for the others. Everything that changes shared state goes through this path: incidents, resources and assignments (Phase 1), presence records (Phase 2, Section 6) and leases (Phase 2, Section 9). Because there is one path, there is one history, and the Phase 1 mechanisms for failure detection, failover and recovery protect all of it.

**The clients** are three machines, each running a frontend and several worker processes, each simulating many users. A client process has four parts:

- the **middleware** (Phase 1), which multicasts each request to the three servers, numbers it with a unique request identifier, and retries it with adaptive timeouts;
- the **presence agent** (Phase 2), which registers its users in the directory and refreshes them;
- the **offline manager** (Phase 2), with the offline switch, the outbox and the cache of the cloud's state;
- the **peer listener** (Phase 2), one per process, through which its users exchange updates directly with other processes.

**What travels where.** Requests and queries go from clients to the cloud. Heartbeats with load scores and log replication go between the servers. Incident summaries, resource offers, assignment updates and acknowledgments go directly between client processes, found through the directory; the cloud never carries them. An operator channel (`rm-ctl`) lets the experiment runner and the demo inspect the servers and inject failures.

![Figure 4.1. High-level architecture: three replicated cloud servers, three client machines with worker processes, and direct peer-to-peer links between client processes.](figs/fig4_1_architecture.png)

The design rests on three principles that recur throughout this report:

1. **The cloud's log is the single authority for shared state.** Presence and leases are ordinary committed writes, not soft state kept separately on each server (DL-078, DL-090). Peers carry copies of committed results, labelled as such.
2. **State is applied by deterministic rules in log order.** No rule reads a server's clock or a random number, so three servers that applied the same entries hold the same state, and a server that rejoins rebuilds it by applying what it missed.
3. **The client process is the unit of client-side state.** One peer listener, one offline switch, one outbox and one cache per process serve all its users, so sockets and memory grow with processes, not with users (plan decisions 5 and 11).

## 4.2 Component Responsibilities

### 4.2.1 Incident Processing and Coordination Service

**Responsibilities.** The incident service owns the incident and resource data model, the deterministic response planner and, in Phase 2, client-held claims (leases on resources, and task claims on open incidents). It is the state machine for incidents, resources, assignments and leases on all three nodes.

**Inputs and outputs.** Inputs: a request (`ReportIncident`, `OfferResource`, `UpdateResource`, `ClaimResource`, `ClaimTask`, `RenewLease`, `ReleaseLease`, `ResolveReconciling`) against the current planning snapshot, and committed log entries for apply. Outputs: a `PlanOutput` with the versions the plan read, the writes it proposes (`PutIncident`, `PutResource`, `PutAssignment`, `PutLease`, `DeleteLease`) and the result returned to the client (`Planned`, `Accepted`, `Claimed`, `Reconciling`, `Refused`).

**Interactions.** The incident service is called by the planning worker pool (`crates/node/src/workers.rs`) on each request the elected executor picks up, and its `PlanOutput` is handed to the replication core (workstream A), which performs the version check, commits the entry if nothing has changed, and applies it on all three nodes. The planner reads a copy-on-write snapshot published by `state::apply`, so planning threads never race with applies. Load metrics from the worker pool (queue length, CPU, service time) are fed into the heartbeat sender (workstream B) and consumed by the MWBE scorer (workstream C) to pick the next executor.

### 4.2.2 Discovery and Presence Service

**Responsibilities.** The discovery and presence service keeps the directory of users who are online. For each user it stores the role, the logical zone, the peer endpoint and the capabilities the user advertises. It answers who is online, who is in a zone, who offers a capability, and who is in a zone with a capability. The directory is replicated on the three cloud nodes, and every node gives the same answer after applying the same log entries.

**Inputs and outputs.**

- **Inputs:** presence operations from clients (`Register`, `Refresh`, `Move`, `Deregister`), committed log entries to apply, and discovery queries (`Find` with a filter and a limit, and `Digest`).
- **Outputs:** `Committed` for an operation. For a query, the matching records with the number that matched and the log position the answer reflects, or a hash of the whole directory for `Digest`. Every change is also written to the event log (`presence_register`, `presence_move`, `presence_expire`), and clients log `discovery_query`.

**Interactions.**

- **Planning:** a presence operation is a normal write on the Phase 1 path. MWBE elects an executor, and the executor's planning branch (`directory::WithPresence`) checks the request and wraps it as `Write::Presence`.
- **Replication:** the coordinator commits it through the replicated log (workstream A), and every node applies it in `directory::PresenceState`, which holds the directory beside the incident state but outside the planning snapshot.
- **Peer layer (workstream B):** discovers the subscribers of a zone through `client::Presence::discover`.
- **Offline layer (workstream E):** keeps a user's presence alive through the same client module.

**Code:**

- types: `crates/proto/src/presence.rs`;
- directory: `crates/directory` (`table.rs` rules and indexes, `node.rs` planner branch and node state, `agent.rs` client logic);
- client module: `crates/client/src/presence.rs`.

### 4.2.3 Peer-to-Peer Communication Layer

**Responsibilities.** The peer layer (`crates/peer`) moves updates directly between client processes once they have found each other through the directory. It runs one listener per client process, keeps one reliable, acknowledged stream in each direction between two processes, detects failed peers, tracks which users follow which zones, disseminates each update to a zone's followers by bounded gossip or direct fan-out, suppresses duplicates, and holds updates for peers that are unreachable until they return (Section 7).

**Inputs and outputs.** Inputs: `publish(origin, zone, payload, version, speculative)` calls from the process's users; zone subscriptions from local users and from discovery answers; frames from other processes. Outputs: deliveries to local users that follow the zone (a channel of `Delivery` values, each naming the update, the users it is for, its latency and whether it was held); frames to other processes; and events (`p2p_send`, `p2p_recv`, `p2p_forward`, `pending_held`, `pending_dropped`, `pending_delivered`, `peer_down`, `peer_up`).

**Interactions.** The peer layer finds a zone's followers through the presence service (`Presence::discover`), at most once per zone every 2 s. It obeys the offline manager's switch: while the process is not online it sends nothing and drops what arrives, and it resumes only after the cloud catch-up and the outbox replay (Section 8.4). In the load generator, a user publishes each committed incident report (as an incident summary with its assignments) and each committed resource offer to the zone's followers (DL-091). The cloud is never on this path.

### 4.2.4 Replication and Synchronization Components

**Responsibilities.** The replication core (`crates/replication`, Phase 1) keeps the three servers' state identical and recovers a server that returns. Phase 2 extended it so that the new state is replicated and recovered in the same way, and added the reads that let clients and operators synchronize with it.

- **The replicated log.** The coordinator assigns every committed result a sequence number, sends it to the followers, and commits it once a majority (two of three) hold it. Every node applies committed entries in order to one state machine: `PresenceState`, which holds the incident state (incidents, resources, assignments, leases) and the directory side by side.
- **Concurrency control.** A plan carries the versions of everything it read. The coordinator commits it only if those are still current (invariant I3); otherwise the executor plans the request again on fresh state. Request identifiers make retries harmless (invariant I1). In Phase 2 every claim writes its item (the resource, or the incident unchanged for a task claim), so two concurrent claims on one item are serialized by this check; leases are also versioned by their own identifiers, so two renewals, releases or resolutions of one lease cannot both commit (DL-090).
- **Change index and catch-up read** (DL-082). Each node records, per zone, the log position at which every incident, resource, assignment and lease last changed. `Query::ChangesSince { zones, after, limit }` returns what changed in the given zones after a position, in pages, with the position `upto` the answer is complete to. `upto` never goes backwards, so a client can page through answers from different nodes without missing or repeating anything. Reconnecting clients and their caches use it (Section 8).
- **Directory checkpoints** (DL-083). Each node hashes its whole directory at every 1,024 log positions, so the three nodes can be compared under churn (Section 6.3).
- **Rejoin.** A server that returns from a silence enters a SYNCING state, catches up the entries it missed from the coordinator, applies them with the same rules (rebuilding the directory and leases with everything else), and becomes ACTIVE in a new view before it takes work again. Queries are never answered by a node that is catching up (DL-077).

**Inputs and outputs.** Inputs: proposals from executors, appends and acknowledgments between nodes, heartbeats, catch-up queries. Outputs: commit notifications, applied state, query answers stamped with the log position they reflect, and the events used by the analysis (`propose`, `replan`, `commit`, `view_change`, `sync_start`, `active`).

**Interactions.** The planner reads the applied state through a snapshot; the presence branch and the claims code produce writes that the coordinator versions and commits; the offline manager and peer layer read the change index; the operator channel reports status and digests.

### 4.2.5 Client and User-Facing Components

The client and user-facing components provide the interface between the simulated campus users and the distributed RescueMesh environment. They are responsible for submitting incident and resource operations, discovering available users and services, communicating with other peers, and handling temporary disconnection from the cloud.

In Phase 1, the client middleware was responsible for sending requests to the three cloud nodes, tracking request identifiers, measuring round-trip times, retrying unsuccessful requests, and collecting performance measurements.

In Phase 2, we extended that with an offline operation mechanism that allows selected operations to be retained locally when communication with the cloud is unavailable. Each client process maintains its own middleware state, local cache, and offline outbox. The outbox stores operations that could not be sent while the client was offline. These operations retain their original request identifiers so that replaying them does not cause an operation that was already applied by the cloud to be applied a second time. The client also supports a local cache that can answer selected reads during disconnection. Updates made while offline are handled according to the offline policy and are not automatically treated as committed cloud state. When connectivity is restored, the middleware initiates a reconnection procedure. This procedure retrieves committed changes from the cloud, detects conflicts, replays queued operations, goes online so that peers deliver the updates they held, and catches up again, reconciling the local cache with the recovered information (Section 8.4).

The user-facing side is a command-line frontend: `rm-loadgen` drives many simulated users per process for experiments and runs the scripted demonstration steps (`p2p-demo`, `conflict`), and `rm-ctl` is the operator tool (status, failure injection, the load knob, `directory` and `find`). `experiments/demo.sh` walks through the required demonstration scenarios (Section 12.5).

## 4.3 Process and Node Model

Each client machine runs multiple client processes, and each process simulates multiple users. The cloud nodes continue to handle replicated shared state, incident processing, coordination, and resource operations. The main change to the process model is that we added a peer endpoint for each client process. In Phase 1, the client processes communicated with the cloud nodes but did not accept direct peer messages, and now, in Phase 2, each process can establish peer connections and exchange updates directly with other client processes.

A single peer endpoint is shared by the simulated users within a client process. Individual users are still identified separately, while the process endpoint is used for network communication. This prevents the number of peer connections from growing proportionally to the number of simulated users. The client middleware also maintains the local state required for offline operation. When the client is connected, operations are sent to the cloud as in Phase 1. When the client is offline, selected operations are retained locally and reconciled when communication is restored. Hence, the cloud remains responsible for authoritative shared-state coordination, while client processes handle peer communication, local offline state, and reconnection.

**Parallelism inside each process.** A cloud node runs one core thread for the replication protocol (log, election, views), a separate thread for UDP heartbeats and failure detection (so a busy node still sends heartbeats), and a pool of planning worker threads that plan requests in parallel on copy-on-write snapshots. A client process is a Tokio runtime in which each simulated user is a task; the users share one connection to each server, one peer listener with a writer task per peer, and one timer task for retransmissions and failure detection. All of a peer node's protocol state sits behind one mutex that is never held across an `await`.

| Machine | Processes | Network endpoints |
|---|---|---|
| cloud1–cloud3 | one `rm-node` each | TCP 7000 (clients, log, operator), UDP 7100 (heartbeats) |
| client1–client3 | `rm-loadgen` frontend and K worker processes, each with M users | each worker: one TCP connection per server; one peer listener on its own port |
| controller | `run_sweep.py`, `demo.sh`, `rm-ctl`, analysis | ssh to the six machines; TCP 7000 to the servers |

Table: Table 4.1. Processes and endpoints per machine.

## 4.4 System Architecture Diagrams

Figure 4.1 (Section 4.1) shows the high-level architecture. Figure 4.2 shows how the components interact on one committed write, which is the path every state change takes in Phase 2: incidents, presence and claims alike. Figure 4.3 shows the deployment on the six machines and the process/node model.

![Figure 4.2. Component interaction for one committed write: multicast, MWBE election of the executor, planning, the coordinator's version check, replication to a majority, and apply on every node.](figs/fig4_2_request_path.png)

![Figure 4.3. Deployment and process/node model on the six machines.](figs/fig4_3_deployment.png)

# 5. Distributed Coordination and Load Balancing

This section summarizes the coordination design built in Phase 1, which Phase 2 relies on unchanged, and the evidence for it. The Phase 1 report gives the full design and measurements; here we add what Phase 2 measured about it under the new workloads.

## 5.1 Coordination Requirements

The three servers are peers, so they must agree on two things without a central authority.

- **Who executes each request.** Every request reaches all three servers (the client multicasts it, so the client does not need to know which server will serve it: the transparency requirement). Exactly one should compute the plan, and it should be the one with the most spare capacity. This decision happens thousands of times per second, so it must be fast and cheap.
- **What the shared history is.** Two executors planning at the same time must not both assign the same resource, and a server recovering from a failure must find one order in which to replay what it missed. So every state change must be ordered, and a change planned on stale state must be detected.

The operations that require coordination are all state changes: incident reports, resource offers and updates, the assignments a plan makes, and in Phase 2 presence operations and claims (claim, renew, release, resolve). Queries do not: they are answered by one server from its applied state.

## 5.2 Leader Election Algorithms

Our Phase 0 survey [28] compared five groups of techniques against the course's criteria (assumptions, message complexity, failure behaviour, convergence time, suitability):

- **Classic election algorithms:** Bully [1] and its Invitation variant, ring algorithms (Chang–Roberts [2], Hirschberg–Sinclair, Peterson), spanning-tree and echo algorithms, flooding (FloodMax) and randomized election (Itai–Rodeh). They assume reliable failure detection, elect the highest identifier, and either take O(n²) messages (Bully) or O(n) to O(n log n) messages travelling around a ring.
- **Election inside consensus protocols:** Raft [3], Paxos [4], ZooKeeper's Zab and Viewstamped Replication [5]. The leader is chosen by a majority vote, and an old leader is blocked by a term or epoch number, so two leaders can never act at once.
- **Metric-based election:** variants that rank nodes by a measured value such as load instead of a fixed identifier.
- **Leases and fencing:** a leader holds its role only while it renews a short lease, and every action carries an epoch so that commands from an old leader are rejected.
- **Load-balancing policies without election messages:** random choice, hashing the request identifier, round-robin and the "power of two choices".

Three findings decided the choice. With three nodes, message complexity does not separate the algorithms: every coordinator election costs fewer than ten messages. Plain Bully is unsafe for our failure model, in which a server is silenced for up to 20 s and returns with its memory: the highest-identifier node would take over on return with stale state, and for a while two nodes could believe they are coordinator; only majority-vote protocols prevent this. And per-request selection must be by load and add no round trip, which rules out ring and consensus elections per request.

## 5.3 Selected Election Algorithm

RescueMesh uses two elections, for two different jobs.

**The executor: Metric-Weighted Bid Election (MWBE).** Every 100 ms each server puts its load (queue length, CPU use, recent planning time, and the client's measured round trip) in the heartbeat it already sends. When a request arrives, every server scores all three from the same inputs with the same integer arithmetic, quantizes the scores, breaks ties by a hash of the request identifier, and ranks them. The first-ranked server announces that it takes the request (a `CLAIM`) and plans it. In most cases all three reach the same ranking without talking; when they do not, competing claims are resolved deterministically. Because the inputs travel on heartbeats, choosing the executor costs no extra round trip. MWBE is our own adaptation of an all-to-all score exchange.

**The coordinator: a majority vote with Bully-ordered candidacy.** The coordinator is elected only when the current one disappears. Higher-identifier servers stand first (they wait a shorter time), so candidates rarely compete. The rest follows Raft's rules, implemented by us: a pre-vote checks that the others have also lost the coordinator, so a server returning from silence cannot disturb a healthy one; a candidate needs a majority (two of three), and a server votes only for a candidate whose log is at least as up to date as its own; every coordinator action carries an epoch; and the coordinator holds a 250 ms lease it must keep renewing.

The coordinator never plans for others; it only orders results. Planning stays spread over the three servers, which is what MWBE balances. We did not use full Raft with the leader executing every request, because that would put all computation on one node.

## 5.4 Leader Failure and Recovery

**Detection.** Each server runs a φ-accrual failure detector [7] per peer on UDP heartbeats, on a dedicated thread so that a busy server still sends them. Its timeout adapts to the measured heartbeat intervals, with a floor so a fast network does not make it hair-trigger and a ceiling that bounds detection time. In 319 of the 320 Phase 1 runs no healthy node was ever suspected; the exception was the highest-identifier baseline driven past saturation.

**Election.** When a follower suspects the coordinator, or no append has arrived for a lease period, it runs the pre-vote and election above. Commits pause for the detector timeout, a candidacy delay set by identifier, and the election itself (9–14 ms measured); planning continues meanwhile, and requests caught in the pause are retried by the client and answered. A server silenced while it was a follower is removed from the view by the coordinator; commits never pause.

**Recovery.** A returning server is SYNCING: it catches up the log entries it missed from the coordinator, applies them with the same deterministic rules, and becomes ACTIVE in a new view only then. It plans nothing before it is ACTIVE. Phase 2 state (the directory and leases) is rebuilt by the same catch-up, which is why the Phase 2 services needed no recovery protocol of their own.

**Concurrent failures and partitions.** With three servers the cloud tolerates one failure. If two are unavailable, the remaining server cannot form a majority: it stops committing rather than diverge, and resumes when a majority is back. A minority-side former coordinator cannot commit because its lease and epoch are stale.

**Measured.** In Phase 1 a new coordinator was in place 0.31–0.37 s after the silence began, the woken server caught up about 970 entries per second of silence at 1,000 req/s and was ACTIVE 0.2–0.37 s after waking, and no request was lost. Phase 2 repeated this with every new workload running at once (Section 14.8): failover took 0.6–0.7 s at 200–1,000 ops/s, catch-up of 2,550–10,300 entries took 0.24–0.30 s, and no server was falsely suspected or wrongly removed in any of the 40 presence and integrated runs. The slightly longer failover reflects the added presence and claim traffic in the pause, which the client retries.

## 5.5 Load Balancing Strategy

Incoming work is distributed by MWBE: every request is executed by the server that the shared ranking puts first. The load information is the four terms carried on heartbeats:

- **queue length** of the planning pool, which reacts within a request;
- **CPU use** of the node process as a share of the machine (the load knob's burner threads included), measured over at least 250 ms, which detects a server that is overloaded;
- **recent planning time**, capped at 50 ms;
- **the client's round trip** to each server, so a nearby server is preferred when the others are equal.

Each term is capped and weighted, the score is an integer, and quantization makes small differences tie, so that the three servers' rankings agree. The baselines behind the same switch are random, hash of the request identifier, round-robin, highest identifier (what Bully would do) and power-of-two choices [14].

## 5.6 Load Balancing Evaluation

The Phase 1 report measured MWBE against the baselines over five seeds per configuration:

- **Fairness.** Jain's index [15] over busy time stayed at 0.994 or above for MWBE and random up to 1,000 req/s (1.0 is perfectly even; 0.333 is one node doing everything, which is what highest-identifier scores at light load).
- **Reaction to an overloaded node.** With a CPU burner on node 2 for 20 s at 500 req/s, MWBE moved nearly all work off it within about one second (its share fell from 33.6% to 0.43%) and returned it about a second after the burner stopped; hash did not react (33.4%). Runs with single terms showed that the CPU term causes the reaction.
- **Cost.** 2.7–12.2% of requests saw competing claims at 200–1,500 req/s, raising claim messages per request from 1.90 to 2.02 at 500 req/s; only one result is ever committed per request.
- **Near capacity.** MWBE kept serving about 1,490 req/s with at most 0.06% of requests given up where random and highest-identifier gave up 15–85%; we treat this as weaker evidence because of run order.

On identical servers with similar requests, random is already close to ideal, so MWBE's advantage is its reaction to imbalance rather than lower latency in the balanced case. Phase 2 did not change the policy. Presence writes and claims are planned by the executor MWBE elects like any other write, and the Phase 2 runs kept the load even: with every Phase 2 workload running at once, Jain's index over busy time was 0.990–0.993 at 200–1,000 ops/s. The live demonstration (step 2) shows the same reaction to the load knob.

# 6. Discovery and Presence Service

After Phase 1, users could only talk to the cloud. In Phase 2 they must find each other and talk directly (project description [27], p. 4), so the system needs a shared answer to "who is online, where, and what can they do?". The discovery and presence service is that answer.

## 6.1 Directory Model and Design

The directory keeps **one record per user**, keyed by the user's `ClientId`. Each record holds:

- the role (member, responder, volunteer or operator);
- the logical zone;
- the endpoint (the host:port of the user's client process's peer listener);
- the capabilities (resource kinds such as Medic or Technician);
- the incarnation of the client process that registered it;
- the registration time, the last refresh time and the expiry time;
- a version: the log position of the last entry that changed it.

A request can only change its sender's own record, so no user can register, move or remove another.

The main design choice is that the directory is **part of the replicated state**, not soft state that each node keeps on its own (DL-078). Presence operations take the Phase 1 write path unchanged. The write carries the operation itself, and every node applies the same deterministic rules to it in log order. The rules read nothing but the directory and the write: no node's clock and no random numbers. So the three nodes hold identical directories after the same entries.

## 6.2 Presence Management

**Announcing presence.** When a client process starts, each of its users registers: role, zone, endpoint, capabilities and a lease (30 s by default). A background task refreshes every 10 s, so one refresh can be lost without the user going offline; two in a row take it offline from its expiry until the next refresh registers it again. A move changes the user's zone and extends the lease in one operation. A deregistration removes the user. Register, refresh and move all carry the full record and the lease length, so a refresh that arrives after the lease ran out can register the user again without another round trip. A user's operations are sent one at a time, so a refresh can never overtake and undo a move.

**Time and expiry** (DL-079, amended in review by DL-085).

- **When a write takes effect.** A write is applied at the client's own timestamp, capped at 5 s past the later of two times: the user's own expiry, and the lower median of a clock sample of the other users (the writer excluded). The sample holds the latest time claimed by each user that is still writing; pruning uses the median of the whole sample.
  - A user counts at most once per refresh interval.
  - A user leaves the sample when it deregisters, is pruned, or stops writing.
- **What this guarantees.**
  - A minority of users with wrong clocks cannot move the median, so they cannot hide, prune or shorten anyone else's record.
  - A fast clock only keeps its own user listed longer.
  - A slow clock only shortens its own lease.

**Unavailable or disconnected users.** A user whose lease runs out is offline from that moment: no query asked at or after its expiry returns it, on any node. The record is removed at the next prune. Prunes happen only at fixed log positions (every 1,024 entries) and remove records that expired more than 60 s before the committed clock, so every node removes the same records at the same point.

The six cases the project description [27] names (p. 4) are handled as follows.

| Case | How it is handled |
|---|---|
| Delayed heartbeat | A refresh is applied at the time it was sent. If it was sent inside the lease, it extends it even if retries delayed it. If it was sent after the lease ran out, it registers the user again (`reregistered`). |
| Expired registration | Offline from `expires_at` on, judged at each query's time; removed at the next prune. A write stamped before the last prune is ignored, so it cannot bring back a pruned user. |
| Duplicate registration | A repeated request id is suppressed by the coordinator (I1). Within one run of a client, a request older than the last one applied is ignored, so a late retry cannot undo a move. A registration from a restarted process replaces a live record only if it was sent later. |
| Server failure | The directory is in the replicated log, so the other two nodes keep it, answer queries and commit presence writes with their majority. |
| State reconstruction | A rejoining node applies the entries it missed with the same rules and reaches the same directory, checked by comparing directory hashes. |
| Moving between zones | The record and the zone index change in the same step, so a zone query never shows a user in both zones or in neither. |

Table: Table 6.1. The six presence cases of the specification.

**Queries.** A client can ask for users that are online, in a zone, with a capability, in a zone with a capability, or for one user.

- **Indexes** (zone → users, capability → users, expiry → users) are updated in the same step as the records. A zone-and-capability query walks the smaller of its two sets, so it never scans the whole directory.
- **Answers** are in `ClientId` order and capped at 500 records. Each one says how many users matched and which log position it reflects (DL-081).
- **Query time:** a query is answered at its own timestamp, so the same query gets the same answer from every node that applied the same entries.

## 6.3 Replicated Discovery

**Why replicate it.** If each node kept its own presence table from the heartbeats it happens to see, the three tables would differ, and "who is in zone 5" would depend on which node answered. The specification also asks us to verify directory consistency on all cloud peers. Putting presence in the replicated log gives one answer, survives a node failure, and lets a recovering node rebuild the directory exactly.

**How updates propagate.**

1. The client multicasts the operation to the three nodes.
2. MWBE elects an executor, which checks the request (known zone, lease within bounds, at most 8 capabilities, endpoint length) and proposes it to the coordinator.
3. The coordinator appends the entry and sends it to the other two nodes. Once one acknowledges, two of three hold it and it is committed.
4. Every node then applies the entry with the same rules, and the client is told `Committed`.

Presence writes need no version check at the coordinator, because the outcome is decided when the entry is applied, not when it is planned. The directory is kept outside the planning snapshot, so thousands of presence refreshes never slow down incident planning.

**Keeping and recovering state.** Each node records a hash of its whole directory at every 1,024 log positions. `rm-ctl directory` compares the three nodes at a position they all reached, so agreement can be checked even while users keep registering and refreshing (DL-083). A node that falls behind catches up through the log and applies the same entries, so it ends with the same directory and the same hashes.

## 6.4 Failure Handling

**A node becomes unavailable.** While one node is silenced, the other two still hold the directory, answer discovery queries and commit presence writes, because two of three is a majority. If the silenced node was the coordinator, a new one is elected as in Phase 1, and presence writes wait only for that election. A node that is catching up leaves queries to its peers, so a client never gets an answer from a node that is behind.

**Recovery and synchronization.** When the node comes back, it catches up through the log (the Phase 1 rejoin) and applies every presence entry it missed with the same rules, including the prunes, which happen at the same log positions. It therefore reaches the same directory as the others. This was measured with the coordinator silenced for 10 s while 3,000 users kept refreshing:

- about 3,200 presence writes committed during each silence;
- failover took 0.7 s;
- the woken node caught up about 7,100 entries in 0.25 s and then agreed on every entry;
- no node was falsely suspected in any of the 25 presence runs (Section 14.3).

## 6.5 Discovery Workflow

Figure 6.1 shows a user registering and then discovering another user's endpoint.

1. Client process A registers one of its users. The request goes to all three nodes. MWBE elects node 1 as executor, which proposes the write to the coordinator (node 2). Node 2 replicates it, and once two nodes hold it the write is committed and applied on every node.
2. Before sending to zone z, A's peer layer asks the directory who is there (`Presence::discover(InZone(z))`), at most once every 2 s per zone. The query goes to all three nodes, the first reply is used, and it is cached for 1 s.
3. The answer lists each user's endpoint. A then contacts client process B directly; the cloud is not on that path.

![Figure 6.1. Registration, discovery and direct contact.](figs/fig6_1_discovery.png)

## 6.6 Testing and Results

**Tests.**

- `crates/directory` has 39 automated tests: 20 for the six spec cases and the node wiring, 6 for the client side, 10 for wrong clocks added in review (DL-085), and 3 for the directory hashes.
- Two end-to-end tests in `crates/node/tests/phase2_localhost.rs` run three real nodes.

All pass. The main cases:

| Test case | Procedure | Expected result | Actual result |
|---|---|---|---|
| Queries by zone and capability | Register users in several zones with different capabilities; query each filter | Each filter returns exactly the matching users, from the indexes | Pass |
| Delayed refresh | Commit a refresh late that was sent inside the lease; then one sent after it ran out | First extends the lease from its send time; second registers again | Pass |
| Expiry | Stop refreshing one user | Offline exactly at its expiry; removed at the next prune position | Pass |
| Duplicates and late retries | Retry an older request after a move or deregistration; restart the client | Older request ignored; a newer run replaces the record; the old run is ignored | Pass |
| Zone move | Move a user | It appears only in the new zone, in the same step | Pass |
| Wrong clocks | One client a day ahead; a third of clients fast; everyone leaves, then a long pause | No other user's record hidden, shortened or pruned; new users visible again within three rounds | Pass |
| Agreement under churn | Apply 6,000 random operations on three replicas; in a second test, apply 5,000 with one replica silenced for 2,000 of them, and rebuild a fourth from the whole log | Same directory hash on all replicas, including the silenced one after it catches up and the rebuilt one | Pass |
| Scale | 5,000 users, query by zone and capability | Same answer on every replica | Pass |
| End to end | Three real nodes: users register through the log; silence a node during churn | All nodes hold the same directory; the rejoined node agrees | Pass |

Table: Table 6.2. Directory tests.

**Measured results** (DL-086, DL-092; emulated lab; `results/summary/presence/`, `presence-phase1/`):

- **Cost.** With 0 to 6,000 users refreshing every 10 s on top of 400 incident ops/s (up to 648 presence writes/s), incident latency did not rise: the median stayed at 12.3–13.3 ms. Presence writes take 11 ms at the median and 22–23 ms at p99.
- **Convergence.** The last node applies a committed presence entry about 3 ms after the first at the median (7–10 ms at p99). Over 474,000 entries, all three nodes applied every one with the same outcome.
- **Discovery queries** take 3.1 ms at the median and 3.9–4.0 ms at p99.
- **Failure:** see Section 6.4.

**Limits.**

- A discovery answer can be up to 1 s old (the client cache) plus however far the answering node is behind. It can therefore name a user who has just left, so the peer layer must expect some peers not to answer.
- The log is kept in memory and grows with every refresh, so one run of the cluster is bounded to tens of minutes.

# 7. Peer-to-Peer Communication

After discovery, RescueMesh clients exchange incident summaries, incident updates, resource offers, acknowledgments and assignment updates directly, without the cloud in the data path (project description [27], p. 3, steps 4–5). This section describes the peer layer that does it. The layer is a new crate, `crates/peer`; its message types are in `crates/proto/src/peer.rs`, and its decisions are recorded in design log entries DL-088 (design) and DL-091 (integration and review fixes).

## 7.1 P2P Communication Design

The design rests on four decisions, taken from the Phase 2 plan (decisions 5–7) and refined during implementation.

1. **One peer endpoint per client process.** A client machine runs K load-generator processes, each simulating M users that share one connection to each cloud node (DL-018, DL-039). Each process therefore runs one peer listener, a `PeerNode`, on one TCP port. That host:port is the presence endpoint of every user of the process. A user is still addressed individually by its `ClientId`, whose (machine, process) fields name the hosting process (`ProcId::of`). Sockets per machine stay proportional to processes, not to simulated users.
2. **Application-level reliability on top of TCP.** A successful TCP write is never taken as delivery. A process that is offline, like a silenced node in Phase 1, accepts TCP data and drops it inside the process. Every peer message is therefore numbered, acknowledged cumulatively and retransmitted. This is the scheme of the nodes' `link.rs` (DL-014, DL-054), reused rather than reinvented.
3. **Zone-scoped, bounded dissemination.** Updates are published to the subscribers of a logical zone. Two strategies sit behind one configuration switch. **Bounded gossip** has fan-out f and hop limit h. **Direct fan-out** is the baseline, in which the origin sends to every subscriber.
4. **The cloud stays the authority for shared state.** Anything that changes shared state is still a committed write through the Phase 1 log. Peer messages carry copies of committed results. The message format can also carry a change made while offline as a speculative copy, labelled as such, with a version vector (plan decisions 7 and 10); the final system publishes none, because a process that is offline sends no peer traffic at all (Section 7.6).

Figure 7.1 shows the tasks of one peer process. All protocol state of the process (links, peer states, subscriptions, seen set, pending store) sits behind one mutex in the `Core`. Socket tasks only move bytes, and the mutex is never held across an `await`.

```
listener --> reader task per inbound connection --+
                                                  +--> Core (one mutex) --> writer task per peer --> TCP
timer task every 5 ms: retransmissions,  ---------+         |
  failure detection, probes, offline switch,                +--> deliveries channel (local users)
  pruning, 1 s counter samples                              +--> event log (client::EventLog)
```

*Figure 7.1. Tasks of one PeerNode (`crates/peer/src/node.rs`).*

## 7.2 Peer Discovery and Connection Establishment

**Registration.** When a client process starts its peer layer, the listener binds a port. The process's users register in the replicated directory (workstream C) with `PresenceInfo.endpoint` set to the listener's address (`peer::discovery::endpoint`). Registration is an ordinary committed write, so all three nodes hold the same endpoint (DL-078 to DL-081).

**Discovery.** Before disseminating in a zone, a process asks the directory who is online there: `Presence::discover(PresenceFilter::InZone(z))`, wrapped by `peer::discovery::discover_zone`. It feeds the answer to its subscription table. `ZoneDiscovery` limits these lookups to one per zone every `p2p.discovery_refresh_ms` (2 s), on top of the client's own 1 s discovery cache. Each new answer for a zone replaces the previous one, so users that left the zone, moved away or let their lease expire stop being targets. Endpoints with port 0 are ignored: `rm-loadgen` publishes such placeholders when it runs without a listener (DL-084).

**Connection establishment.** Connections are opened on demand. The first message for a peer process creates a `PeerLink` and a writer task, which dials the peer's listener with a 1 s connect timeout. Every new stream opens with a `Hello` at sequence number 1. The hello carries the sender's process id, its listener address, every local user and the zones each follows. The receiver records the address and subscriptions, answers with its own `Hello` (`reply = true`, never answered again), and delivers any updates it was holding for the sender's users (Section 7.6). Each direction uses its own TCP connection: a process sends on the connection it dialled, and receives on the connections it accepted. Acknowledgments ride on the frames of the opposite direction.

**Subscriptions.** A remote user follows zone Z when its own process said so (in a `Hello`, or later in a `Subscribe` that replaces its set), or when the latest discovery answer for Z lists it as present there. A process may speak only for its own users: a `Subscribe` or hello entry for another process's user is ignored.

## 7.3 Message Forwarding

An update is published with `PeerNode::publish(origin, zone, payload, version, speculative)`. The origin assigns a fresh `UpdateId` and sets `hop = 1` and the item's expiry. Targets are then chosen among the processes that host subscribers of the zone, excluding the origin's own process. The receiving process delivers an update to all of its local users that follow the zone, so targets are processes, not users. A second copy to another user of the same process would only be a duplicate.

- **Gossip** [11] (`p2p.strategy = "gossip"`, defaults *f* = 3, *h* = 3). The origin sends to at most f subscriber processes, chosen uniformly at random (seeded) among those not known to be unreachable. A process that receives the update for the first time delivers it locally. While `hop < h`, it then forwards one copy, with `hop + 1`, to at most f further subscriber processes, excluding the process it came from and the origin's process.
- **Direct fan-out** (`"direct"`, the baseline). The origin sends one copy to every subscriber process, with `hop_limit = 1`, and receivers never forward.

Users of the origin's own process that follow the zone receive the update locally, with no network traffic. In both strategies, subscribers on processes known to be unreachable are not sent to; the origin holds the update for them (Section 7.6).

## 7.4 Duplicate Message Suppression

Duplicates are suppressed at two levels.

- **Transport level.** Each stream numbers its messages. A receiver keeps the highest number received in order and the set of numbers received above it. A retransmitted message that already arrived is dropped and acknowledged again, so a lost acknowledgment cannot cause a second delivery (`PeerLink::on_receive`).
- **Dissemination level.** Every update carries `UpdateId = (origin ClientId, origin sequence number)`, which never changes as the update travels. Each process keeps a seen set of the ids it has processed (`peer::seen::SeenSet`). Entries expire after `seen_ttl_ms` (60 s), and the set is capped at `seen_max` (200,000) entries, the oldest forgotten first. A copy whose id is in the set is counted as a duplicate and dropped before it is delivered or forwarded. So each process handles and forwards each update at most once, whichever peers send it.

Expiry must not reopen the door to duplicates. A receiver therefore also drops any live copy older than `seen_ttl_ms` by the origin's clock, so an id is forgotten only after every copy of it would be rejected anyway. This relies on the lab machines' clocks being synchronized; their offsets are logged, as in Phase 1. Two further checks drop a copy before it is delivered:

- a copy past the item's own expiry is dropped as stale;
- a copy older than, or equal to, the version of the same item already held locally is dropped as obsolete. Versions are compared by the cloud log position first, then by version vector.

A process that restarts gets new update sequence numbers and stream ids: both start from the process's start time, so its peers never drop its new updates as already seen (DL-091).

## 7.5 Bounded Forwarding

Forwarding is bounded in three independent ways, so no update can cause a broadcast storm:

- **Hop limit.** Every update carries `hop` and `hop_limit` (h). A process forwards only while `hop < hop_limit`, and each forward increments `hop`. With direct fan-out `hop_limit = 1`, so nothing is forwarded at all.
- **Fan-out.** The origin and each forwarder send to at most f processes, never back to the process the copy came from or to the origin's process.
- **Forward once.** A process forwards an update only on its first receipt; later copies are dropped by the seen set before they reach the forwarding step.

Together these bound the sends one update can cause to f + *f*² + … + f^h, whatever the size of the zone: at most 39 sends for the default f = h = 3. Every forward is logged (`p2p_forward`, with the hop and targets) and every copy received with its hop (`p2p_recv`), so the bound can be checked from the logs: in about 609,000 updates in the lab, no copy travelled beyond h (Section 14.4).

The bound is a trade-off. A small f and h bound the origin's work and the traffic, but in a large zone they may not reach every follower; direct fan-out always reaches every follower, at one copy per follower sent by the origin. Section 14.4 measures both.

## 7.6 P2P Failure Handling

**Retransmission.** An unacknowledged message is resent after `retransmit_ms` (200 ms). At most 256 messages go per round, and the interval doubles up to max(8 × `retransmit_ms`, 1 s) while nothing is acknowledged. It resets as soon as acknowledgments progress. A bare acknowledgment is sent after `ack_delay_ms` (20 ms) when no other frame carries it.

**Failure detection by timeout.** Client processes have no membership view, unlike the nodes, so each link decides on its own. A peer process is declared **Down** in either case:

- nothing it was sent has been acknowledged for `peer_timeout_ms` (3 s) while messages are waiting;
- the oldest message has been resent `max_retries` (5) times and is due again.

The transition is logged as a `peer_down` event with its reason. With a 600 ms timeout the tests require detection within 0.5–1.5 s (`crates/peer/tests/transport.rs`). A peer that comes back before it is declared Down says hello on its current stream; if the link to it has waited at least one retransmission interval without progress, the sender resends what is waiting at once instead of waiting for its backed-off timer; without this, a short silence could still end in a false Down (DL-091).

**When a peer becomes unreachable.** Every update and pending batch still waiting on the link is taken back and held for its addressees, and the stream is reset. From then on, updates for that process's users are held instead of sent. In gossip, forwarders choose among reachable processes only. Other message types waiting on the link (hellos, subscriptions) are discarded; they are sent again on reconnection.

**Recovery.** A Down peer is probed with a `Hello` on a fresh stream after `reconnect_min_ms` (500 ms), then at doubling intervals up to `reconnect_max_ms` (5 s). The writer re-establishes the TCP connection when needed. Any frame from the peer marks it Up again (`peer_up`, with the time it was down). Everything held for its users is then sent as `Pending` messages of at most 64 updates, in the order held. Pending updates are counted as delivered only when the peer acknowledges them. A restarted peer process starts a new stream, and the receiver accepts it because the stream opens with a hello.

**Pending updates for offline peers.** Retention is bounded (`peer::pending::PendingStore`). An update for an unreachable process is held **once per process**, addressed to one of its users, because that process delivers it to all of its users that follow the zone (DL-091). Four rules bound what is held:

- **Obsolete.** A newer version of the same item replaces an older held one, and an older or equal version is not held. Concurrent versions (same log position, incomparable version vectors) are both kept, so the receiver sees the conflict.
- **Expired.** An update is dropped once the item's TTL or lease passes, or after `pending_max_ms` (120 s).
- **Retention limit R.** At most `p2p.retention` updates (R = 32) are held per addressee; beyond that the oldest is dropped.
- **Destination cap.** At most 4,096 addressees may have updates held at once.

The same update offered twice for one addressee is held once. Every hold, delivery and drop is counted and logged with its reason. An obsolete or expired update is never delivered as current information: it is dropped and counted, and the returning process gets the current state from the cloud's catch-up instead.

**Offline switch.** The peer layer obeys workstream E's `OfflineManager` (`PeerNode::attach_offline_gate`). While the process's link is not Online (offline, or still reconnecting):

- nothing is sent;
- arriving frames are dropped unacknowledged;
- publishing is refused (`PublishError::Offline`). The cloud outbox, not the peer layer, records what a user changed offline.

Peers therefore see the process stop acknowledging, and hold updates for it. When the link is Online again, every link is resent at once, timeouts restart, and a hello goes to every known peer, which delivers what it held. Because the gate waits for Online rather than for the reconnection to begin, this happens after E's catch-up from the cloud and the outbox replay, as plan decision 9 orders (DL-091).

## 7.7 Testing and Results

The peer layer has 37 automated tests: 17 over real TCP sockets and 20 without them (18 unit tests of the protocol modules and 2 of the pending store). Two of the socket tests run against three real cloud nodes. All pass, and repeated runs (20× and 15×) found no flaky test after two test-only fixes (DL-088). The main results are summarized here and detailed in Sections 13 and 14.

- Every case of the workstream B test plan passes: connection, direct exchange, acknowledgment, retransmission, failure detection, a peer back from a short silence, zone delivery, duplicate suppression, hop limit, fan-out, direct versus gossip, pending updates (held once per process), delivery after reconnection, obsolete and expired updates, retention limit, and many peers without uncontrolled forwarding.
- **Peer payloads do not pass through the cloud.** In one test, 200 updates of about 2 KB were sent from one process to two others, 826,600 peer bytes in all. Each node's TCP receive counter grew by only 570–870 B, which is node-to-node bookkeeping. The nodes received 0 client requests, and the clients sent 0 bytes to the cloud during the exchange.
- **On loopback** (`rm-peer-bench`, one machine), direct fan-out reached 100% of subscribers in every run. Gossip with f = h = 3 reached 99.3% in 8-process zones and 90.6% in 16-process zones, and cost the origin 3 copies instead of 7 or 15.
- **In the emulated lab** (Section 14.4), with the load generator publishing every committed report and offer: no update was delivered twice in about 609,000, none went beyond h, latency was 2 ms at the median, and every update held for an offline peer under direct fan-out was delivered when it returned.
- **Demo step 7** ("Direct P2P exchange") shows two processes discovering each other through the directory, exchanging 20 incident summaries with a 2 KB photo each, a resource offer and an acknowledgment directly, holding an update for the receiver while it is offline and delivering it on its return: 44 KB between the peers and none of it to the cloud.

# 8. Offline Operation and Reconnection

## 8.1 Motivation and Design

In Phase 2, we created a best-effort offline operation policy, in the spirit of disconnected operation in Coda [13] and Bayou [12], that allows clients to continue performing selected operations during temporary network disconnection. The policy is designed to preserve useful client functionality without allowing disconnected clients to silently overwrite authoritative shared state. The offline policy distinguishes between operations that can be performed locally and operations that require coordination with the cloud. The middleware queues every write except presence operations while the link is not online; it does not check ownership itself, because the cloud decides on replay. When a client becomes disconnected, it can report new incidents using new identifiers, update resources that it owns, read information available in its local cache, and make speculative claims on resources or response tasks owned by other clients, subject to reconciliation after reconnection. The client does not treat speculative claims as committed reservations. They are labelled as speculative and retain the version of the relevant item that the client last observed. Additionally, operations that cannot be completed locally are handled according to the offline policy. In particular, operations that modify shared state must eventually be validated against the authoritative cloud state. This approach provides limited offline functionality while preserving the consistency requirements of the distributed system. The offline switch is implemented in the client middleware and takes a whole client process, with all its users, offline (plan decision 11). It drops cloud and peer traffic in both directions, allowing the system to reproduce disconnection and reconnection scenarios under controlled experimental conditions.

| Operation while offline | Policy | Why |
|---|---|---|
| Report an incident | Queued; replayed on reconnection | It gets a new identifier, so it cannot conflict with anything |
| Offer or update one's own resource | Queued; replayed | The owner is authoritative for its own resource |
| Claim another's resource or task | Queued as a **speculative** claim carrying the item's last seen version | Reconciled on reconnection by the conflict policy (Section 9.6) |
| Renew, release or resolve a lease | Queued; replayed | The cloud decides on replay; a refusal is reported as `refused_on_replay` |
| Read an incident, a resource, a zone's incidents, a lease or the claims on an item | Answered from the cache if it holds the item | The cache is the cloud's committed state as last fetched |
| Discovery query | Not answered | The directory is the cloud's; it is not cached |
| Presence operations | Not sent | An offline user lapses from the directory; it registers again when it returns |
| The owner of a resource or incident is offline | Other clients continue normally: they claim, renew and release through the cloud, which holds the item | Only the owner's own decisions wait: a `Reconciling` pair on its resource then ends by a release or at expiry, and the owner's offline updates are queued |

Table: Table 8.1. The best-effort offline policy (DL-087).

## 8.2 Local Operation During Disconnection

The client middleware maintains a local outbox for operations that are generated while the client is offline. The outbox provides a temporary store for operations that cannot immediately be delivered to the cloud. Each queued operation retains its original request identifier. This is important because the client may not know whether a request sent immediately before disconnection was received or committed by the cloud. Reusing the original identifier allows the cloud's duplicate-handling mechanism to recognize a replayed request rather than applying it again. The outbox also distinguishes operations that can be safely replayed from operations that require reconciliation. Speculative claims retain the version of the item that was observed by the client, allowing the cloud to detect whether the shared state has changed since the claim was made. The client maintains a local cache that supports selected reads during disconnection. The cache is not treated as an authoritative source of shared state. Its contents may become outdated while the client is offline, and the reconnection procedure is responsible for bringing it up to date. This design separates local availability from the commitment of shared state: a client may continue operating with cached information, but the cloud determines whether an offline update can be accepted.

## 8.3 Pending Operations and Outbox

**The outbox.** Every write made while the process is offline joins the outbox in the order it was made, under its own request identifier, and is also appended to a local file (`client<m>-<p>.outbox.jsonl`), so the queue is visible after a run. A write already in flight when the link went down is queued too, with its original identifier; if the cloud had in fact committed it, the replay is answered from the cloud's request table and is not applied twice (invariant I1). Each entry records the original request (identifier included, replayed unchanged), the item it changes if it is an update, the cache's log position when it was queued, when it was queued, and when it expires (the report's TTL or the offer's lease).

**Pending peer updates.** The offline policy also accounts for updates that are generated by other peers while a client is disconnected. The peer layer can retain pending updates for an unreachable peer and deliver them when communication is restored. Pending updates are subject to retention limits and expiry. They are not retained indefinitely. An update is obsolete when a newer version of the same item is already held, and expired when the item's time-to-live or lease has passed; both are dropped rather than delivered as current information (Section 7.6). Validity is checked by the peer layer before delivery, and the client's cache is reconciled with the cloud's committed state. This prevents outdated information from being treated as a current update after a long disconnection. The peer transport and forwarding mechanisms are described in Section 7. The present section focuses on how the client middleware participates in recovery and reconciliation.

## 8.4 Reconnection and Synchronization

When a client reconnects, the middleware performs a synchronization procedure to reconcile its local state with the cloud and other peers. While it runs, the link is *Reconnecting*: the cloud is reachable, but new writes are still queued and the peer layer stays closed. The procedure consists of the following steps, in this order (DL-087, DL-091):

1. **Retrieve committed changes.** The client issues a `ChangesSince` query for its subscribed zones, using the last log position its cache holds. The response, paged and stamped with the position `upto` it is complete to, contains the committed changes that occurred while the client was offline. They are merged into the cache.
2. **Detect concurrent updates.** Each queued update whose target the cloud changed after the update was queued (the target's version in the cache is now newer than the cache's log position at queueing time) is reported as a `concurrent_update` conflict, so it is visible rather than silently applied over the other change. The owner's change still goes in: the owner is authoritative for its own resource.
3. **Replay the local outbox.** Queued operations are replayed to the cloud in order, using their original request identifiers. This allows the cloud to recognize requests that were already applied before disconnection. An entry whose TTL ran out while queued is dropped as obsolete and counted. A speculative claim is granted, moved into `Reconciling`, or refused by the conflict policy (Section 9.6).
4. **Go online and receive pending peer updates.** Writes made during the replay join the back of the queue; the link goes Online, under the queue's lock, only once the queue is empty, so no new write can overtake an older one. The peer layer then says hello to every known peer, and the peers deliver the updates they retained for the disconnected client.
5. **Catch up again.** A second `ChangesSince` brings the cache up to the state that includes the replayed writes and anything committed during the replay. The client records the reconciliation outcome in its event log (`reconciled`, with the delay, the numbers replayed, fetched and dropped, and the conflicts).

Catching up before replaying lets the client detect conflicts against the current state, and opening the peer layer only after the replay means that peers deliver their held updates only once the process has caught up and replayed. The cache itself is fed only by the catch-up reads: the cloud's committed state remains the authority, and peer deliveries go to the users, not into the cache. The synchronization procedure is designed to recover both the operations generated by the disconnected client and the committed changes that occurred elsewhere during the disconnection period. Copies exchanged between peers carry a version (the cloud's log position, and a version vector when a client changed the item offline), so that a copy older than the one held is never delivered over it.

## 8.5 Best-Effort Synchronization Policy

**Guarantees.**

- **No write made offline is lost or applied twice.** Every queued write is either replayed under its original identifier, which is idempotent, or dropped as obsolete and counted. A write that is neither would be *stranded*; the analysis counts stranded writes, and there were none in any run.
- **Nothing contradictory is accepted silently.** An update that crossed a cloud change is reported as a `concurrent_update`; a speculative claim that collided with a lease its client could not have seen becomes a visible `Reconciling` pair; anything else that cannot be granted is refused with a reason.
- **The cache converges to the cloud's committed state** as of the position `upto` of the last catch-up, which is exact: pages never miss or repeat a change. (One exception: a lease released or resolved meanwhile is not listed again, so its cached copy stays until its expiry.)
- **Peer updates are best effort.** They are delivered once, in order, if they are still current and within the retention limits when the process returns; otherwise they are dropped and counted, and the cloud's catch-up provides the current state.

**When synchronization cannot complete.** If the cloud cannot be reached during reconnection, or the link is taken down again meanwhile, the procedure stops and the process is offline again. The outbox keeps every write not yet replayed, the episode's counts so far are kept, and the next reconnection starts again from the catch-up, so replay never runs against an unknown state. Only one reconnection runs at a time. A replayed write that the cloud refuses (for example, the planner's re-plan cap under contention: "resources kept changing; please retry") is reported as `refused_on_replay` and not retried automatically, because the user may no longer want it.

**Retry behaviour.** Replays and catch-up reads use the Phase 1 middleware: multicast to all three servers, adaptive timeouts, exponential backoff with jitter, and the same request identifier on every retry, so a retry is never applied twice.

**Remaining limitations.** The replay is serial, about one commit per write, so the delay grows with the number of writes queued (Section 14.5). The cache answers only for items it holds and does not hold the directory. Speculative peer copies are not published while offline, since the whole process's peer traffic is down then.

## 8.6 Offline-to-Online Workflow

Figure 8.1 shows the workflow end to end: the process goes offline, keeps working locally while its peers hold updates for it, and reconciles in the order of Section 8.4 when the link returns.

![Figure 8.1. Offline-to-online workflow: queueing while offline, then catch-up, conflict detection, replay, going online with the peers' held updates, and a second catch-up.](figs/fig8_1_offline_sequence.png)

## 8.7 Testing and Results

The offline behaviour is tested at three levels (details in Section 13):

- **Unit and model tests** of the outbox, the cache and the replay classification (`crates/client/src/offline.rs`, `crates/client/tests/offline.rs`).
- **End to end against three real nodes** (`crates/node/tests/phase2_localhost.rs`): a client goes offline, another client changes a resource it holds in its outbox, and on reconnection the client catches up, reports the `concurrent_update`, replays its writes under their original identifiers, and ends with a cache equal to the nodes' state.
- **Demo step 8** ("Offline peer") in the emulated lab: three client processes, one per client machine, go offline for 15 s while the others keep writing. Narrated from their event logs, each queued 48–68 writes, answered its reads from the cache, came back, caught up about 5,000 committed changes, detected 2–3 concurrent updates, replayed its writes under their original identifiers with none refused, and was online again 0.5–2.4 s after its link returned.

The offline sweep measured 567 offline episodes of 5–20 s at 200–800 ops/s: every one reconciled, no write was stranded, and 97–98% of the reads made offline were answered from the cache (Section 14.5).

# 9. Consistency, Replication, and Conflict Resolution

## 9.1 Consistency Model

RescueMesh Phase 2 distinguishes between authoritative cloud state and local information maintained by clients. The cloud's committed log sequence number is the authoritative version of shared state. Operations that modify shared state are submitted to the cloud and committed through the Phase 1 replication mechanism. During disconnection, clients may maintain local copies of information and generate selected offline operations. These operations are not immediately committed and are treated according to the offline policy. To support reconciliation, the client retains version information associated with the data it has observed. Speculative changes carry the version that the client last saw, allowing the system to determine whether the relevant shared state has changed during disconnection. When a client reconnects, the middleware retrieves committed changes that occurred after its last observed sequence number. It then merges the recovered information into its local cache. This approach provides best-effort local operation while preserving the cloud's authority over shared state.

Table 9.1 states the model for each kind of state, as the project description asks.

| State | Model |
|---|---|
| Incidents, resources, assignments | One replicated state machine. Updates are totally ordered by the log and serialized by version checks: linearizable for online operations. Reads come from one node's applied state and may trail the latest commit by one replication round (DL-019); never from a node that is catching up (DL-077). |
| Leases and claims | Part of the same state machine. Every claim writes its item, so concurrent claims on one item are serialized by the version check: first committed wins. Leases are timed from the plan's time and judged at the asker's timestamp clamped the same way (`plan_time`). |
| Discovery and presence | Totally ordered by the log; applied by deterministic rules at times derived from the log, not from a node's clock. Every node holds the same directory after the same entries. Queries as above; an answer states the log position it reflects. |
| Catch-up reads | Exact up to the stated position `upto`, which never goes backwards across nodes or pages. |
| Peer copies | Best effort: delivered at most once per process, bounded by the hop limit and the seen set, and may be lost to a peer that is unreachable beyond the retention limits (counted). They are copies of committed results; the cloud stays the authority. |
| Offline changes | Writes are replayed under their original identifiers (idempotent). Updates that crossed a cloud change are detected and reported. The owner's change wins for its own resource. Speculative claims are accepted only as a visible `Reconciling` pair, or refused. |

Table: Table 9.1. Consistency model by kind of state.

## 9.2 Replicated State

Concurrent changes may occur when multiple clients become disconnected and independently modify information based on different local views of the system. The client middleware retains version information for offline changes so that the system can distinguish changes that are based on the same state from changes that occurred concurrently. During reconnection, the client retrieves committed cloud changes and replays its own operations. The resulting state is then reconciled with the local cache. When concurrent changes cannot be safely resolved automatically, the system must not silently replace one change with another. Instead, the conflict is made visible: as a reported `concurrent_update`, or for claims through the `Reconciling` state (Sections 9.5–9.6).

On the cloud side, the replicated state is one state machine on each of the three nodes, holding the incident state (incidents, resources, assignments and leases, with a per-zone change index) and the directory side by side. It changes only by applying committed log entries in order, so the three replicas are identical after the same entries, and a node that missed entries rebuilds the same state by applying them. The directory's hash at every 1,024 log positions makes this checkable at any time (Section 6.3).

## 9.3 Version Tracking

Three kinds of version are used, each for one job.

- **Log positions (the authority).** Every committed entry has a sequence number, a total order in the sense of Lamport [9]. Incidents, resources and leases carry the position of the entry that last changed them as their version, and these are what the coordinator checks: it commits a plan only if every such item the plan read is still at the version the plan saw (invariant I3); otherwise the executor plans the request again on fresh state. Assignments are written only together with their incident and resource, so they need no check of their own, and presence writes need none because their outcome is decided at apply time (Section 6.3). Every claim writes its item, so a claim planned before another claim on the same item committed is stale; a lease's own version serializes its renewal, release and resolution.
- **The client's position.** A client's cache records the position `upto` it is complete to. Catch-up reads ask for changes after it; a queued update records the cache's position when it was queued, so a target whose version is newer than that was changed concurrently (`concurrent_update`). A speculative claim carries the version of the item its client last saw (`seen_version`), so the cloud can tell whether a colliding lease was granted after it (`Lease::granted_at > seen_version`): one the client could not have seen.
- **Version vectors (peer copies)** [10]. A peer copy carries an `ItemVersion`: the cloud's log position plus a version vector over the clients that changed the item while offline (`client::offline::VersionVector`, plan decision 10). The final system publishes only copies of committed results, whose vector is empty; the vector is there so that speculative copies, which the format supports, could be compared safely. Two copies are compared by log position first, then by version vector: a copy dominated by one already held is obsolete; incomparable copies are concurrent, and both are kept so that the conflict is visible.

## 9.4 Duplicate and Out-of-Order Updates

- **Repeated requests to the cloud.** Every state-changing request has a unique identifier (client, incarnation, sequence number). The coordinator keeps a table of committed identifiers and their results; a repeat, whether a client retry, a replay from the outbox, or a request multicast to all three nodes, is answered with the original result and never applied twice (invariant I1).
- **Out-of-order presence operations.** A user's operations are sent one at a time, and within one run of a client a request older than the last one applied is ignored, so a late retry cannot undo a move. A restarted client is recognized by its incarnation and replaces its record only if its write was sent later (DL-080, DL-085).
- **Stale plans.** A plan computed on state that changed before it committed fails the version check and is planned again, so an update delayed in a node's queue cannot overwrite a newer one.
- **Peer messages.** On a link, numbered messages are acknowledged cumulatively and a retransmitted number already received is dropped. Across paths, the seen set drops a second copy of an update; a copy older than the seen set's memory is dropped as stale; a copy whose version is not newer than the one held is dropped as obsolete. A process that restarts numbers its updates from its start time, so its new updates are never mistaken for old ones (DL-091).
- **Out-of-order delivery.** The log totally orders cloud state, so the order in which a client hears about changes does not matter: the catch-up read and version checks put them in log order. Peer copies may arrive in any order; the version comparison keeps the newest and surfaces concurrent ones.

## 9.5 Lease and Reservation Management

A client claims one of two items: units of a resource offer (`ClaimResource`), or the response task of an open incident (`ClaimTask`). The answer is a lease carrying the holder, the item's owner, the units, and an expiry no later than the item's own. The holder may renew or release the lease; the resource owner resolves conflicts.

**Creation and expiration.** A claim takes the Phase 1 write path unchanged: multicast to all three nodes, MWBE election picks the executor, plan, version check at the coordinator, commit, apply on all nodes. A resource lease is stored as one more hold on the resource, so Phase 1's invariant `capacity == available + sum of holds` still holds, and leased units return at expiry exactly as an assignment's units do. The lease's expiry is the plan's time plus its `lease_ms`, never past the item's own expiry.

**Detection of conflicting reservations.** Every claim writes its item (the resource or the incident) through the log. The coordinator commits only if everything the plan read is still at the version it saw (invariant I3). Two concurrent claims therefore cannot both commit against the same state; the second is detected as stale, planned again by the executor, and sees the first. A speculative claim made offline carries the version of the item its client last saw, so the cloud can also tell whether an offline collision is one the client could have avoided, and route it to Section 9.6 instead of refusing it.

## 9.6 Conflict Detection and Reconciliation

The possible conflict scenarios between two claims on the same item are summarized below. The policy depends on what each client knew when it decided.

- **Both online:** the first committed claim wins; the second is refused at once. Both acted on current state, and the log orders them. No conflict state is needed.
- **One delayed (online but arrives second):** the same, by commit order. A claim planned before the other committed is stale at the coordinator and planned again, so delay only changes the order.
- **One offline, item still free:** granted, even if the item changed meanwhile. Nothing was promised twice, so the claim is reconciled automatically.
- **One offline, item taken by a lease the client could not have seen:** both leases move into `Reconciling`, each naming the other. Both clients acted in good faith on what they knew; the system cannot know who should hold the item.
- **One offline, item taken by what the client had seen, by its own lease, by assignments, or by a pair already in `Reconciling`:** refused on reconnection. It is not a conflict the client was unaware of; dispatch for an emergency keeps its units.
- **Both offline:** the first to reconnect is granted; the second forms a `Reconciling` pair with it.

**Reconciliation policy.** `Reconciling` is the clearly visible reconciliation state required by the project description [27] (p. 3). Both claimants are recorded and shown to any client that asks (`Query::Claims(item)`, `Query::Lease`). Pairs also appear in the catch-up read, so clients' caches show them. Nothing contradictory is accepted silently: the resource holds what the larger of the two claims needs, not both, so no unit is given twice. A pair ends when the item's owner decides (`ResolveReconciling`), when either claimant releases, or at expiry (the later lease never outlives the earlier one, and a lease in a pair cannot be renewed). Our owners keep the earlier claim, which acted on the state as it was.

**Example** (with the letters of demo step 9). Client B claims 3 units of a medic resource while online, and succeeds. Client A, which had been offline with a cache showing the resource free, submits a speculative claim for 3 of the same units on reconnection. The coordinator sees A could not have seen B's lease (A's cached version is older than B's commit), so both leases are stored with `reconciling_with` pointing to each other. A query returns both. When the resource's owner resolves the pair, it keeps B and deletes A; A's client sees the outcome in its next query or catch-up and may claim again.

## 9.7 Consistency Validation

Consistency is validated by tests that check the invariants directly and by measurements that check them under load.

- **Replication.** Three-node tests over real sockets (`crates/node/tests/runtime_localhost.rs`, `phase2_localhost.rs`) commit under load, silence the coordinator or a follower, and check that all nodes reach the same log and state; the rejoined node agrees on every entry.
- **Directory agreement.** Replica tests apply 6,000 random presence operations on three replicas and compare their directory hashes; a second test applies 5,000 with one replica silenced for 2,000 of them and compares the live, the caught-up and a rebuilt-from-the-log replica (`crates/directory/tests/cases.rs`). End to end, `rm-ctl directory` compares the three nodes' hashes at a shared position; in the demo all three held the same directory at log position 10,240.
- **Claims.** `crates/incident/tests/claims.rs` checks every ordering of two claims (both online, one delayed, one offline, both offline) for resources and tasks, and 60 random interleavings against a stand-in coordinator that rejects stale plans, asserting after every commit that no unit is given twice. Removing the claim's read of its item makes three of these tests fail, so they do detect the over-commit they guard against.
- **Reconciliation.** The end-to-end offline test creates a real concurrent update while a client is offline and checks that it is reported, that the replay is idempotent, and that the client's cache equals the nodes' state afterwards.
- **Under load.** Over 474,000 presence entries in the presence sweep and about 65,000 in the integrated runs, all three nodes applied every entry with the same outcome, including entries committed while the coordinator was silenced (Sections 14.3 and 14.8). Over 567 offline episodes no write was stranded (Section 14.5).

**Observed limitations.** Reads may trail the latest commit by one replication round, so a discovery answer can miss a registration committed a few milliseconds earlier; the end-to-end test observed this right after a burst of registrations, and the peer layer tolerates it. The claim sweeps do not check the nodes' state for double grants; that safety property rests on the tests above.

# 10. Communication Protocols and Message Formats

## 10.1 Communication Overview

RescueMesh components talk over two kinds of channel. The cloud channels (client to node, and node to node) are the Phase 1 channels: the same framing, connections and request/reply pattern. Phase 2 adds operations and queries to them (Section 10.2), which raised the cloud protocol version, `PROTOCOL_VERSION`, from 3 at the end of Phase 1 to 5 (4 for presence and the catch-up read, 5 for claims), so that a client and a node of different versions refuse each other rather than misread a message. The full cloud protocol is specified in `docs/protocol-v2.md` (§14 for Phase 2). The peer channel, between client processes, is new in Phase 2 and is described in detail below.

The peer protocol is a separate channel, versioned on its own: peer frames carry their own `PEER_PROTOCOL_VERSION = 1`; a frame with another version is dropped and counted as a decode error. Framing is that of the cloud channels (`proto::codec`): a 4-byte big-endian length, then the body, at most 16 MiB. Bodies are postcard by default, or JSON when `run.wire_format = "json"`.

## 10.2 Message Types and Structures

**Cloud channels: Phase 2 additions.** Each is a request from a client, multicast to the three nodes like every Phase 1 request, or a query answered by one node.

| Addition | Messages | Answer | Timeouts, retries, duplicates |
|---|---|---|---|
| Presence (C) | `Op::Presence`: `Register`, `Refresh`, `Move` (each with the record — role, zone, endpoint, capabilities — and the lease length) and `Deregister` | `Committed` | Phase 1 client retries with backoff; the request id suppresses duplicates; refresh every 10 s on a 30 s lease; a user registers again after a whole lease without a committed refresh |
| Discovery (C) | `Query::Presence`: `Find { filter, limit }` (online, in a zone, with a capability, both, one user), `Digest` | Records, number matched, log position; or a directory hash | Read from one node; cached by the client for 1 s |
| Catch-up (A) | `Query::ChangesSince { zones, after, limit }` | `Changes { incidents, resources, assignments, leases, upto, complete }` | Paged; `upto` never goes backwards, so answers from different nodes miss and repeat nothing |
| Claims (D) | `ClaimResource`, `ClaimTask`, `RenewLease`, `ReleaseLease`, `ResolveReconciling`; `Query::Lease`, `Query::Claims` | `Claimed`, `Reconciling`, `Lease`, `Leases`, `Released`, `Refused` | Phase 1 retries; a stale plan is planned again by the executor; a speculative claim carries `seen_version` |
| Operator (A) | `rm-ctl directory`, `rm-ctl find` on the operator channel | Text / JSON | Answered whatever the node's status |

Table: Table 10.1. Phase 2 additions to the cloud protocol (`PROTOCOL_VERSION` 5). Letters are the workstreams (Section 12.3).

**Peer channel.** Every peer message travels in one frame:

| Field | Type | Meaning |
|---|---|---|
| `version` | u16 | `PEER_PROTOCOL_VERSION` (1). |
| `from` | `ProcId {machine, process}` | Sending client process. |
| `stream` | u32 | Sender's stream incarnation towards this receiver; derived from the process's start time, +1 on every reset. |
| `n` | u64 | Position in the stream, from 1; 0 for a bare acknowledgment. |
| `ack_up_to` | u64 | Highest `n` received in order from the receiver's current stream (cumulative acknowledgment). |
| `body` | `PeerMsg` | One of the messages below. |

Table: Table 10.2. PeerFrame (`crates/proto/src/peer.rs`).

| PeerMsg | Fields | Purpose and handling |
|---|---|---|
| `Hello` | `proc`, `listen` (host:port), `users: [(ClientId, [ZoneId])]`, `reply` | First message of every stream and the probe of a Down peer. The receiver records address and subscriptions, replies once (`reply = true`), and delivers updates it held for the sender's users. A hello (not a reply) on a link that has waited a retransmission interval without progress makes the receiver resend at once. |
| `Subscribe` | `user`, `zones` | The user now follows exactly these zones (empty: none). Accepted only for a user of the sending process. |
| `Update` | `to: ClientId`, `update: Update` | An update for `to` and every other follower of the zone in the receiving process. May be forwarded (gossip). |
| `Pending` | `to: ClientId`, `updates: [Update]` (≤ 64) | Updates held while `to` was unreachable, delivered in order after its process said hello. Never forwarded. |
| `Ack` | — | With `n = 0`: carries only `ack_up_to`. With `n > 0`: a filler that keeps a number whose content was given up; never delivered. |

Table: Table 10.3. Peer message types.

| Update field | Type | Meaning |
|---|---|---|
| `id` | `UpdateId {origin: ClientId, seq: u64}` | Request identifier of the update: unique, never changes in transit; key of duplicate suppression. |
| `zone` | `ZoneId` | Zone whose followers the update is for. |
| `hop` / `hop_limit` | u8 / u8 | Transmissions so far (1 at the origin) / h. Not forwarded once `hop = hop_limit`. |
| `sent_at_ms` | u64 | Origin wall clock at publication (latency, staleness). |
| `expires_at_ms` | u64 | Item's TTL, lease or expiry; after it the update is obsolete everywhere. |
| `version` | `ItemVersion {seq: Seq, vv: map}` | Cloud log position of the copy, plus a version vector over clients that changed it offline (plan decision 10; layout of `client::offline::VersionVector`). |
| `speculative` | bool | A change not yet committed by the cloud; receivers must show it as such. |
| `payload` | `Payload` | `IncidentSummary(Incident)`, `IncidentUpdate(Incident)`, `ResourceOffer(ResourceOffer)`, `AssignmentUpdate(Assignment)`, `Acknowledgment {incident, by, note}`. Uses the Phase 1 domain types unchanged. |

Table: Table 10.4. Update (the disseminated unit).

## 10.3 Request and Response Formats

Every stream opens with the sender's own `Hello` (`reply = false`); the receiver answers a hello once with a `Hello` marked `reply = true`. An `Update` is answered by the receiver's cumulative acknowledgment, carried in `ack_up_to` of its next frame, or in a bare `Ack` frame (`n = 0`) after `ack_delay_ms`. The examples below are illustrative: they show the structure of the frames, not logged values.

```
Request (A to B, first frame of a new stream)
PeerFrame { version: 1, from: A, stream: <A's>, n: 1, ack_up_to: 0,
  body: Hello { proc: A, listen: "host:port",
                users: [(ClientId, [ZoneId, ...]), ...], reply: false } }

B's stream opens with its own hello; its reply to A's hello follows
PeerFrame { version: 1, from: B, stream: <B's>, n: 1, ack_up_to: 1,
  body: Hello { proc: B, listen: "host:port", users: [...], reply: false } }
PeerFrame { version: 1, from: B, stream: <B's>, n: 2, ack_up_to: 1,
  body: Hello { proc: B, listen: "host:port", users: [...], reply: true } }

Request (A to B)
PeerFrame { version: 1, from: A, stream: <A's>, n: 2, ack_up_to: 1,
  body: Update { to: ClientId,
                 update: { id: (origin, seq), zone, hop: 1, hop_limit: 3,
                           sent_at_ms, expires_at_ms, version,
                           speculative: false, payload } } }

Response (B to A, piggybacked or bare)
PeerFrame { version: 1, from: B, stream: <B's>, n: 0, ack_up_to: 2, body: Ack }
```

On the cloud channels, a Phase 2 request has the Phase 1 envelope: the request identifier, the client's timestamp and the operation; the answer carries the same identifier and the result. For example, a catch-up read is `Query::ChangesSince { zones: [3, 5], after: 41200, limit: 1000 }`, answered by `Changes { incidents: [...], resources: [...], assignments: [...], leases: [...], upto: 41750, complete: false }`; the client asks again with `after: 41750` until `complete` is true.

## 10.4 Request Identifiers and Message Tracking

Two identifiers work at two levels. At the transport level, each frame carries the sender's stream incarnation and its position `n` in that stream. The receiver acknowledges cumulatively with `ack_up_to`, drops a retransmitted `n` it already holds, and drops frames of an older stream (`stale_stream`). At the dissemination level, every `Update` carries `UpdateId = (origin ClientId, origin sequence number)`, the request identifier of the update. It is assigned once by the origin and never changes while the update travels, so each process can recognize a copy it has already processed (Section 7.4). Together with the hop counter and the events `p2p_send`, `p2p_recv` and `p2p_forward`, which are logged per update, the identifier lets an update be followed from its origin to every process that received it.

On the cloud channels, every state-changing request carries a `ReqId` (client, incarnation, sequence number), exactly as in Phase 1. It is kept on every retry and on replay from the offline outbox, so the coordinator's duplicate suppression (invariant I1) covers Phase 2 operations too, and every event about the request in every process's log carries it.

## 10.5 Timeouts and Retries

| `[p2p]` key | Default | Role |
|---|---|---|
| `retransmit_ms` | 200 | First retransmission; doubles to max(8×, 1 s) without progress. |
| `ack_delay_ms` | 20 | Longest wait before a bare acknowledgment. |
| `max_retries` | 5 | Resends of one message before the peer is Down. |
| `peer_timeout_ms` | 3,000 | No acknowledgment progress while messages wait → peer Down. |
| `reconnect_min_ms` / `reconnect_max_ms` | 500 / 5,000 | Probe interval of a Down peer, doubling. |
| `connect_timeout_ms` | 1,000 | TCP connect; a failed connect drops the frame, the link resends it. |
| `strategy` / `fanout` / `hops` | gossip / 3 / 3 | Dissemination switch, f, h. |
| `seen_ttl_ms` / `seen_max` | 60,000 / 200,000 | Seen-set memory; also the staleness limit of live copies. |
| `retention` | 32 | R: updates held per addressee of an offline process. |
| `pending_max_ms` / `pending_max_destinations` | 120,000 / 4,096 | Longest hold; addressees with held updates. |
| `discovery_refresh_ms` | 2,000 | Reuse of a zone's discovery answer. |

Table: Table 10.5. Peer protocol configuration (`proto::config::P2pCfg`), validated at start-up by `Config::validate`.

Retries: an unacknowledged message is resent after `retransmit_ms`, with the interval doubling up to max(8 × `retransmit_ms`, 1 s) while nothing is acknowledged. After `max_retries` (5) resends, or after `peer_timeout_ms` (3 s) without acknowledgment progress, the peer is declared Down and probed at `reconnect_min_ms`, doubling up to `reconnect_max_ms` (Section 7.6).

On the cloud side, Phase 2 requests use the Phase 1 client policy: a timeout adapted to the measured round trip, exponential backoff with jitter, and the same request identifier on every attempt. Presence uses a 30 s lease refreshed every 10 s (`[presence]`), the offline cache synchronizes every 2 s while online, and claims carry their own lease length (10 s in the experiments).

## 10.6 Error Handling

- A frame that cannot be decoded, or that carries a different protocol version, is dropped and counted (`decode_errors`). An oversized length prefix closes the connection.
- A failed TCP connect or write drops the frames concerned; the link's retransmission resends them on a new connection.
- A frame from an older stream of the same peer is dropped (`stale_stream`), so a delayed frame on an old connection cannot reset the receiver.
- An unreachable peer is handled as in Section 7.6. Its updates are held, never silently lost, unless a retention rule drops them, and every such drop is counted and logged.
- `publish` returns `PublishError::Offline` while the process is offline, and `PublishError::NotLocal` for a user of another process.
- On the cloud channels, a request the executor cannot accept gets a `Refused` result with a reason (for example an unknown zone, a lease out of bounds, "units not available", or the re-plan cap "resources kept changing; please retry"); while the client is offline, a write returns `QueuedOffline` and is queued, a presence operation returns `Offline` and is not sent, and a read returns `OfflineRead` with the cache's answer if it has one; a write in flight when the link drops is re-queued under its identifier and also returns `QueuedOffline`.

# 11. Implementation Details

## 11.1 Technology Stack

The whole system is written in Rust, in one Cargo workspace, as the project description requires. It uses a small set of libraries for plumbing only; every distributed-systems mechanism (election, replication, failure detection, load balancing, the directory, the peer protocols, offline reconciliation and the conflict policy) is the team's own.

| Layer | Technology | Used for |
|---|---|---|
| Language and build | Rust (2024 edition), Cargo workspace of 10 crates | All system code |
| Asynchronous I/O | `tokio` | Sockets, timers and tasks in clients, the peer layer and the node's network side |
| Serialization | `serde`, `postcard` (binary), `serde_json` (logs, optional wire format), `toml` (configuration) | Messages, event logs, configuration |
| Command line | `clap` | `rm-node`, `rm-loadgen`, `rm-ctl`, `rm-peer-bench` |
| System metrics | `sysinfo` | CPU and memory samples for MWBE and the analysis |
| Experiments | Python 3 (`run_sweep.py`, `demo_helper.py`), Bash (`demo.sh`), Docker for the emulated lab, Linux `tc netem` for the round trip | Running sweeps and the demo |
| Analysis | Python 3 with `numpy`, `scipy`, `pandas`, `matplotlib`, `pytest` | Per-run measures, Student-t intervals, figures, tests |

Table: Table 11.1. Technology stack.

The peer layer uses only the workspace's existing dependencies: `tokio` for sockets and timers, `serde` and `postcard` for encoding, and `clap` for the bench. The reliability, failure detection, dissemination and retention protocols are the team's own. Following the project's convention, the protocol modules (`link`, `seen`, `dissem`, `pending`) perform no I/O and read no clock, so they are unit-tested deterministically. Only `node.rs` touches sockets and time. The same convention holds across the system: the replication core, the directory rules, the claims code and the offline cache are pure state machines driven by their callers, which is what makes their behaviour testable and replayable.

## 11.2 Codebase Organization

The repository (`https://github.com/Abdallah-Afifi/RescueMesh`) is organized as follows.

| Path | Contents |
|---|---|
| `crates/proto` | Shared types: identifiers, domain types (incidents, resources, assignments, leases), operations, queries and results, the presence and peer message types, configuration, event kinds, framing (`codec`) and the traits between components (`Planner`, `StateMachine`, `Ranker`, `LoadSource`, `Transport`). |
| `crates/replication` | The replication core: the log, coordinator election, views, version checks (I3), duplicate suppression (I1), rejoin; pure, with no I/O. |
| `crates/selection` | MWBE: the load score, the rankers (MWBE and the baselines), the selector, and the CPU-burner load knob. |
| `crates/incident` | The incident service: state and apply rules, the change index, the planner (priority, Hungarian assignment, campus graph), and claims and leases (`claims.rs`). |
| `crates/directory` | The discovery and presence service: the directory table and its rules and indexes, the planner branch and node state, and the client agent. |
| `crates/node` | `rm-node`: the runtime that wires the core, the heartbeat thread and failure detector, links, the planning worker pool and the operator channel. |
| `crates/client` | The client middleware, the event log, the presence client, and the offline manager (switch, outbox, cache, reconciliation). |
| `crates/peer` | The peer layer: links, seen set, dissemination, pending store, versions, discovery glue, `PeerNode`, and `rm-peer-bench`. |
| `crates/loadgen` | `rm-loadgen`: the frontend and worker processes, the workload mix, presence churn, offline cycles, claims and owners, the peer layer in workers, and the scripted demo steps (`p2p-demo`, `conflict`). |
| `crates/ctl` | `rm-ctl`: status, failure injection, the load knob, `directory` and `find`. |
| `config/` | Cluster configurations: `lab.toml` (the university lab), `cluster.example.toml` (template for a local `cluster.toml`), `local.toml`, `docker.toml` (the emulated lab). |
| `experiments/` | `run_sweep.py`, sweep definitions (`sweeps/*.toml`), `demo.sh`, `lab_run.py`, the Docker lab (`docker/`). |
| `analysis/` | `analyze.py` and the Phase 2 analyses (`presence.py`, `phase2_p2p.py`, `phase2_offline.py`, `phase2_claims.py`) with their tests. |
| `results/summary/` | Committed summaries, tables and figures of every sweep; raw runs are kept in `results/raw/` (not committed). |
| `docs/` | The design log (`design-log.md`, DL-001 to DL-092), plans, protocol specification, deployment guide and workstream documents. |

Table: Table 11.2. Repository structure.

## 11.3 Major Implemented Components

| Component | Purpose | Main files | Important data structures | Important functions and interfaces |
|---|---|---|---|---|
| Replication core | Order and replicate committed results; elect the coordinator; rejoin | `replication/src/core.rs` | log entries (`Entry`), `View`, request table, versioned ids | `propose`, `on_message`, `tick`, `set_suspected`, `silence`, `versioned_ids` |
| MWBE selection | Pick the executor of each request by load | `selection/src/score.rs`, `rankers.rs`, `selector.rs` | load scores from heartbeats, claim keys | `Ranker::rank`, claim resolution |
| Incident service | Plan and apply incidents, resources, assignments, leases | `incident/src/planner.rs`, `state.rs`, `claims.rs`, `hungarian.rs`, `graph.rs` | `State`, `Lease`, `Hold`, change index | `Planner::plan`, `StateMachine::apply`, `claims::claim`, `renew`, `release`, `resolve`, `ChangesSince` answer |
| Directory | Replicated presence and discovery | `directory/src/table.rs`, `node.rs`, `agent.rs` | `Directory`, records, zone/capability/expiry indexes, clock sample, checkpoints | `on_entry`, `find`, `digest`, `WithPresence` planner branch, `PresenceState` |
| Node runtime | Run one cloud server | `node/src/runtime.rs`, `task.rs`, `workers.rs`, `fd.rs`, `heartbeat.rs`, `link.rs` | `NodeTask`, `WorkerPool`, φ-accrual detector, links | `runtime::start`, `PlanPool`, operator commands |
| Client middleware | Send requests to the cloud reliably | `client/src/middleware.rs`, `net.rs`, `eventlog.rs` | request contexts, adaptive timeouts, histograms | `submit`, `submit_as`, `reconnect` |
| Offline manager | Offline switch, outbox, cache, reconciliation | `client/src/offline.rs` | `Link` (Online, Offline, Reconnecting), `Queued`, `Cache`, `VersionVector`, `ReconcileStats` | `go_offline`, `queued`, `Cache::answer`; `Middleware::sync_cache` and `Middleware::reconnect` (in `middleware.rs`) |
| Presence client | Register, refresh, move, discover | `client/src/presence.rs` | `Presence`, discovery cache | `register`, `spawn_refresher`, `move_to`, `discover`, `leave` |
| Peer layer | Direct P2P exchange | `peer/src/node.rs`, `link.rs`, `dissem.rs`, `seen.rs`, `pending.rs`, `version.rs` | `PeerNode`, `Core`, `PeerLink`, `SeenSet`, `PendingStore`, `ItemVersion` | `PeerNode::start`, `publish`, `subscribe`, `learn_zone`, `attach_offline_gate`, `held_for`, `stats` |
| Load generator | Workloads, experiments and demo steps | `loadgen/src/worker.rs`, `workload.rs`, `presence.rs`, `p2p.rs`, `conflict.rs`, `p2p_demo.rs` | workload mix, targets, owners, summaries | `run_user`, `refresh_targets`, `resolve_loop`, `P2p::publish`, `shared`, `acknowledge` |

Table: Table 11.3. Major components.

**Interactions.** The node runtime drives the replication core and calls the planner through the `Planner` trait and applies entries through the `StateMachine` trait; the planner is `WithPresence(IncidentPlanner)`, which routes presence operations to the directory and everything else, claims included, to the incident service. The client middleware is used by the workers, the presence client and the offline manager; the peer layer is attached to the offline manager through the `OfflineGate` trait and to the directory through the presence client.

## 11.4 Integration Between Components

The components meet at a few explicit interfaces, most of them defined in `crates/proto`, so that no crate depends on another's internals.

- **`Op`, `Query`, `Write`, `OpResult`.** Every request is an `Op` or a `Query`; every plan proposes `Write`s; every answer is an `OpResult`. Phase 2 added variants (presence, claims, catch-up) rather than new paths, so the replication core, the middleware and the event log needed no change to carry them.
- **`Planner` and `StateMachine`.** The node runs any planner and state machine that implement these traits. Phase 2 composed them: `WithPresence` wraps the incident planner, and `PresenceState` holds the incident state and the directory. The replication core is unchanged.
- **`PlanPool`** (in `node`). The planning worker pool behind a trait, so the runtime and tests can run the real pool or a stand-in.
- **`OfflineGate`** (in `peer`). The peer layer asks it whether the process is online; the peer crate implements it for the client's `OfflineManager`, so the peer layer follows the offline switch without the offline layer depending on the peer layer.
- **`Presence::discover`.** The peer layer's only use of the directory.
- **The event log.** Every component writes JSON-lines events with common fields (run, machine, process, request id, time). The analysis joins them by request id and by update id, which is what lets one script measure a whole request path across processes.

**Dependencies.** `proto` depends on nothing of ours; `replication`, `selection`, `incident` and `directory` depend only on `proto`; `client` on `proto` and `directory` (the presence agent); `peer` on `proto` and `client` (presence and the event log); `loadgen` on `client`, `peer` and `directory`; `node` depends on the cloud crates and on `client` and `loadgen` (the event log and the samplers); `ctl` depends only on `proto`. There are no cycles, and the pure crates can be tested without a network.

## 11.5 Implementation Challenges

- **Keeping three directories identical when clocks disagree.** Expiry must be judged at a time, and a node's clock differs from the others'. The first design clamped the client's timestamp to a committed clock; review showed that two fast clocks could push it forward and prune everyone. The fix takes the time from the log: the lower median of the recent writers' claimed times, with each user counted once (DL-079, DL-085).
- **Comparing directories under churn.** Live directory hashes never match while users keep refreshing, because the nodes are at different log positions. Checkpoints at fixed positions (every 1,024 entries) made agreement checkable under load (DL-083).
- **Claims that do not over-commit.** The first claims design let two concurrent claims both commit; storing a resource lease as a hold and making every claim write its item lets the existing version check serialize them (DL-090, Section 13.5).
- **Fair speculative claims.** An offline claim should contest only a lease its client could not have seen. That needed the claim to carry the version it saw and the lease to record when it was granted, and several review rounds to close the corner cases (self-pairs, pairing a lease whose hold was gone, renewal while paired).
- **Reliable peer links.** TCP success does not mean delivery, because an offline process accepts and drops data, so the peer layer numbers and acknowledges messages itself; review then found and fixed several corner cases (DL-091, Section 13.5).
- **The order of reconnection.** Replaying before catching up would apply offline writes against an unknown state, and letting peers deliver before the replay would put peer copies under queued writes. The order catch-up, detect, replay, online, catch-up again (DL-087, DL-091) resolves both.
- **Measuring across processes.** Each measure (convergence, delivery to followers, reconciliation delay) joins events from many processes. The analysis scripts were each tested on synthetic logs, and review found and fixed several measurement biases before the final runs.
- **Integrating five workstreams.** Two pushes reached the main branch incomplete (a missing crate root, a missing document) and broke the build; integration added them, and every later merge went through a pull request with an independent review and continuous integration.

## 11.6 Design Decisions Changed During Phase 2

The project description asks for the decisions that changed during development and why. Table 11.4 lists them against the Phase 2 plan, numbered as in `docs/phase2-plan.md` (the "plan decisions" cited throughout this report); each is recorded in the design log.

| Plan decision | Planned | What we did, and why | Design log |
|---|---|---|---|
| 1 Directory writes | Through the log, with batching as a fallback | Through the log; batching was not needed (no measurable cost at 648 presence writes/s) | DL-078, DL-086 |
| 2 Presence expiry | Clamped committed clock | Lower median of the recent writers, after review found two fast clocks could prune everyone | DL-079, DL-085 |
| 3 Duplicate registrations | Newer incarnation replaces | The client's timestamp decides, because incarnations are random | DL-080, DL-085 |
| 4 Presence outside the planning snapshot | As planned | — | DL-078 |
| 5 One peer endpoint per process | As planned | — | DL-088 |
| 6 Dissemination | Gossip with a direct baseline | As planned; pending updates held once per process, not per user (review). At the lab's zone sizes direct fan-out was complete and cheaper than gossip of similar reach; gossip remains the default for larger zones | DL-088, DL-091, DL-092 |
| 8 Claims | Built on holds | Built on holds after the first design over-committed. Every claim writes its item, and speculative claims contest only leases they could not have seen | DL-089, DL-090 |
| 9 Offline reconnection order | Replay, catch up, then peers | Catch up, detect conflicts, replay, online (peers deliver), catch up again: conflicts are detected against current state | DL-087, DL-091 |
| 11 Offline switch | Per user or per process | Per process, taking all of its users' cloud and peer traffic down | DL-087 |
| Directory agreement (`rm-ctl directory`) | Compare live digests | Checkpoints at fixed log positions, because live digests never match under churn | DL-083 |
| 7 What goes through the cloud | Shared state committed; peers carry copies | As planned: every state change is a committed write; peers carry copies of committed results (the format can label speculative copies, but the final system publishes none) | DL-088, DL-091 |
| 10 Versions on peer copies | Log position plus version vectors | As planned in the message format (`ItemVersion`); the cloud's log position stays the authority | DL-087, DL-088 |
| Wire format | — | `PROTOCOL_VERSION` 3 (Phase 1), then 4 (presence, catch-up) and 5 (claims) | DL-082, DL-090 |

Table: Table 11.4. Design decisions changed during Phase 2.

# 12. Phase 1 Integration and End-to-End Workflows

## 12.1 Reuse of Phase 1 Components

Phase 2 builds on the client-side infrastructure developed during Phase 1 rather than replacing it. The Phase 1 client middleware already supported sending requests to all three cloud nodes, generating request identifiers, measuring RTT, retrying unsuccessful requests, and collecting latency measurements. These mechanisms remain part of the Phase 2 implementation. They provide the underlying request-handling and measurement infrastructure used by the new discovery, peer communication, and offline features. The Phase 2 implementation adds an offline switch, a local outbox, local-cache handling, and a reconnection procedure. These components extend the client middleware so that it can operate during temporary disconnection and recover when connectivity is restored. The Phase 1 workload generator and experiment runner are also extended to support Phase 2 workloads and measurements. This allows the integrated system to be evaluated using the same general experimental approach as Phase 1 while introducing new measurements for offline operation and peer communication.

On the cloud side the reuse is just as direct. The replication core, MWBE, the failure detector, views, rejoin and fault injection are unchanged. Presence operations and claims are new variants of the existing operation type, planned by the executor MWBE elects and committed through the same log; the directory and the leases are part of the replicated state, so every Phase 1 guarantee (no lost commit, no duplicate execution, recovery of a returning server) covers them without new code.

## 12.2 End-to-End Offline Workflow

The offline workflow begins when a client process becomes disconnected from the cloud and peer network. The middleware activates the offline mode and begins handling selected operations locally. New operations that cannot be sent to the cloud are retained in the outbox. Selected reads are answered from the local cache, while speculative operations retain the version information required for reconciliation. When connectivity is restored, the middleware retrieves committed changes from the cloud, detects concurrent updates, replays queued operations, goes online to receive pending peer updates, and catches up again, reconciling the local cache. The workflow demonstrates how the Phase 1 cloud coordination mechanism and the Phase 2 client-side offline mechanism operate together.

## 12.3 Integration of the Workstreams

Phase 2 was built in five workstreams (A: cloud side and integration; B: peer layer; C: discovery and presence; D: leases and conflicts; E: offline operation). Each letter is the same member in both phases (A Abdallah, B Hanna, C Joudy, D Youssef, E Sara), so in Phase 1 B was the node transport and heartbeats and C executor selection. The workstreams were built against interfaces fixed at the start in the Phase 2 plan (`docs/phase2-plan.md`). Each workstream was developed on its own branch and merged into the main branch through a pull request that was reviewed independently, tested in continuous integration (build, Clippy with warnings as errors, the Rust and Python test suites), and then exercised end to end.

Integration was not only merging. Each workstream needed changes to work with the others, recorded in the design log:

- **Directory (C, DL-085, DL-086).** Review fixes to the time and duplicate rules; the presence workload in the load generator; directory checkpoints and `rm-ctl directory`/`find` for the demo.
- **Offline operation (E, DL-087).** Completed end to end: the cache fed by the catch-up read, conflict detection, replay ordering, and the analysis of reconciliation.
- **Claims (D, DL-089, DL-090).** Redesigned on holds after the first version over-committed; task claims and speculative claims from the client; the claim workload with owners who resolve pairs; demo step 9.
- **Peer layer (B, DL-088, DL-091).** The missing crate root restored; review fixes (false Down after a short silence, holding once per process, restart identifiers, the offline gate); the peer layer run by the load generator with every committed report and offer published; demo step 7.

The final system was then measured as a whole: every Phase 2 sweep was rerun on the merged code, including an integrated sweep in which all Phase 2 workloads run at once while the coordinator is silenced (DL-092).

## 12.4 Incident, Claim and Failure Workflows

**Incident report to peers.** A user in zone 5 reports an incident.

1. The middleware multicasts `ReportIncident` to the three servers with a new request identifier.
2. MWBE ranks the servers by load; the first-ranked server claims the request and plans it: priority from severity and age, then a Hungarian assignment of free resources by distance, capability and availability.
3. The plan goes to the coordinator with the versions it read; the coordinator checks them, appends the result, replicates it to a majority and commits it; every server applies it.
4. The executor replies `Planned` with the assignments.
5. The user's process asks the directory who follows zone 5 (at most once every 2 s per zone) and publishes an incident summary and one assignment update per assignment to them, directly.
6. Each receiving process delivers the summary to all its users that follow zone 5; one in ten acknowledges it, and the acknowledgment travels back to the zone's followers the same way.

**Conflicting claim.** Two users claim the same medic.

1. User B claims 2 units online; the claim is planned, it writes the resource, and it commits: B holds a lease.
2. User C claims 1 unit online a moment later; its plan sees no free units, so it is refused at once ("units not available"): the first committed claim wins.
3. User A, offline, had claimed 1 unit from its cache; the claim is queued as speculative with the version A saw. On reconnection it is replayed; B's lease was granted after that version, so A could not have seen it, and both leases move into `Reconciling`, visible to every client that asks.
4. The resource's owner resolves the pair for the earlier claim, B's; A's lease is deleted, and A sees it in its next catch-up.

**Server failure under all of this.** If the coordinator is silenced while these workflows run, commits pause for about 0.6–0.7 s while a new coordinator is elected, clients retry what was caught in the pause, and the silenced server, on its return, catches up and rebuilds the directory and the leases with everything else before it takes work again.

## 12.5 Demonstration of the Required Scenarios

`experiments/demo.sh` runs nine steps against the live cluster, covering eight of the required scenarios live plus the cloud's automatic fault injection; the ninth required scenario, scale/stress, is the automated sweeps of Section 14. The demo narrates each step from the servers' status and the clients' event logs. Every step checks its own outcome and fails loudly if it is not met. The whole demo was run against the emulated lab on the final code; its transcript is `results/summary/demo/phase2-demo-lab.log`.

| Step | Scenario | What the demo shows | Outcome in the final run |
|---|---|---|---|
| 1 | Normal cloud operation | A base load of 150 ops/s and a burst to 750 ops/s; plans per second and share per server, once a second | The burst was spread over the three servers |
| 2 | Load imbalance | A CPU burner on node 2; MWBE moves work away, then back when it stops | Node 2's share fell while loaded and returned after |
| 3 | Server failure | The coordinator silenced for 15 s during load | A new coordinator and view in under a second; service continued on two servers |
| 4 | Server recovery | The silenced server returns | It caught up and rejoined in a new view with all three servers (view 4) before taking work again |
| 5 | Automatic fault injection | The cloud injects failures by itself | Two injected silences (node 1, then node 3), each followed by a new view and the node's recovery; service throughout |
| 6 | Peer discovery | 1,000 users per client machine register; queries by zone, capability and both, asked of each server; directory hashes | Every server gave the same answers; all held the same directory at log position 10,240 |
| 7 | Direct P2P exchange | Two processes discover each other and exchange summaries, an offer and an acknowledgment directly; one goes offline | All 20 summaries, the offer and the acknowledgment delivered; the held update delivered on return; 44 KB between peers, none to the cloud |
| 8 | Offline peer | Three processes offline for 15 s while others write | Each queued 48–68 writes, caught up, detected concurrent updates, replayed with none refused, and was online 0.5–2.4 s after its link returned |
| 9 | Conflicting claim | Two online claims and one offline claim on one resource | First online claim granted, second refused; offline claim moved into `Reconciling`; the owner resolved it 2 s later |
| — | Scale/stress | Automated sweeps (Section 14) | 150 runs, none failed |

Table: Table 12.1. Required demonstration scenarios and the final demo run.

# 13. Testing and Validation

## 13.1 Testing Strategy

RescueMesh is tested at three levels. Unit and model tests check each protocol module on its own, without sockets or clocks: the replication rules, the directory rules, the claim policy, the peer link, seen set, dissemination and pending store, and the offline outbox and cache. Multi-node tests run three real nodes and real clients over TCP and UDP sockets on one machine, built exactly as `rm-node` and `rm-loadgen` build them. End-to-end runs exercise the whole system: the demo scenarios and the automated sweeps in the emulated lab. Every test is automated (`cargo test --workspace` and `pytest analysis experiments`) and runs in continuous integration on every push.

The offline operation tests evaluate whether the client middleware can continue performing selected operations during disconnection and recover its local state after reconnection. The tests cover the offline switch, local outbox, cached reads, replay of queued operations, catch-up of committed changes, pending peer-update delivery, and reconciliation of local state. The test cases are designed to verify both normal offline operation and recovery under conditions where shared state changes while the client is disconnected, as shown in Table 13.1.

| Test case | Procedure | Expected result | Actual result |
|---|---|---|---|
| Offline switch | Disconnect a client process. | Cloud and peer traffic are dropped while offline. | Pass. `crates/peer/tests/cloud.rs::the_offline_switch_of_the_middleware_also_silences_the_peer_layer`: while the middleware is offline, the peer layer sends nothing and refuses to publish; `crates/client/src/offline.rs::nothing_is_queued_once_the_link_is_up_again`. |
| Offline outbox | Generate selected operations while disconnected. | Operations are retained locally. | Pass. `crates/client/tests/offline.rs::writes_made_offline_keep_their_ids_and_are_replayed_in_order` and `a_write_in_flight_when_the_link_goes_down_joins_the_outbox`; the outbox is also logged to a file (`offline.rs::the_outbox_is_logged_to_a_file_and_emptied_once_drained`). |
| Cached read | Read cached information while disconnected. | The read is handled according to the offline policy. | Pass. `crates/client/src/offline.rs::the_cache_answers_what_it_holds_and_only_for_its_zones`; against three real nodes in `crates/node/tests/phase2_localhost.rs::an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict`. In the offline sweep, 97–98% of reads made offline were answered from the cache. |
| Reconnection | Restore connectivity after an offline period. | The middleware begins the synchronization procedure. | Pass. `crates/client/tests/offline.rs::writes_made_while_reconnecting_wait_behind_the_outbox`, `going_offline_during_the_replay_is_respected_and_nothing_is_lost` and `two_reconnects_at_once_do_not_replay_or_drop_twice`. |
| Request replay | Replay queued operations. | Original request identifiers are retained. | Pass. `crates/client/tests/offline.rs::writes_made_offline_keep_their_ids_and_are_replayed_in_order`; an entry past its TTL is dropped as obsolete (`an_entry_whose_ttl_ran_out_is_dropped_and_its_number_completed`) and one too large to send as unsendable (`an_entry_that_cannot_be_encoded_is_dropped_not_kept_forever`). |
| Cloud catch-up | Make committed changes while the client is offline. | The client retrieves changes since its last observed sequence number. | Pass. `crates/node/tests/phase2_localhost.rs::a_reconnecting_client_catches_up_with_changes_since`: exactly the changes in the client's zone since its last answer are returned, and asking again from the new position returns nothing. |
| Pending peer updates | Generate peer updates while the recipient is disconnected. | Pending updates are delivered or discarded according to the retention policy. | Pass. `crates/peer/tests/pending.rs::updates_for_an_offline_peer_are_held_and_delivered_when_it_says_hello`, `obsolete_and_expired_updates_are_dropped_not_delivered`, `at_most_r_updates_are_held_per_offline_user`. Shown live in demo step 7. |
| Cache reconciliation | Reconnect after concurrent changes. | The local cache is reconciled with recovered state. | Pass. `phase2_localhost.rs::an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict`: while the client is offline, another client's report is given the resource the client is updating; on reconnection the client catches up, reports one `concurrent_update`, replays both writes under their original ids and catches up again. |

Table: Table 13.1. Offline operation tests.

## 13.2 Integrated End-to-End Tests

The offline operation tests are also evaluated as part of the integrated RescueMesh system. These tests combine the Phase 1 cloud coordination mechanism with the Phase 2 discovery, peer communication, and offline components. The integrated tests verify that client disconnection does not prevent the remaining clients from continuing to interact with the cloud and that the disconnected client can recover after reconnecting. The tests also verify that the system handles concurrent updates and that the final client state reflects the reconciliation policy rather than silently overwriting changes.

| Test case | Procedure | Expected result | Actual result |
|---|---|---|---|
| Offline peer | Disconnect a client, generate updates elsewhere, and reconnect it. | The client recovers the updates according to the offline policy. | Pass. Demo step 8 in the emulated lab (`results/summary/demo/phase2-demo-lab.log`): three processes offline for 15 s queued their writes, then replayed 48–68 writes each under their original ids and reconciled in 0.5–2.4 s, reporting their concurrent updates. Peer side: demo step 7, where the held update reached B 5 s after publication, when B came back. |
| Offline operation during cloud activity | Disconnect a client while other clients continue operating. | The cloud continues serving connected clients. | Pass. Demo step 8 runs with the load still on; in the offline sweep (30 runs) the other processes kept writing at 200–800 ops/s while each process in turn went offline for 5–20 s. |
| Offline claim | Generate a speculative claim while offline and reconnect. | The claim is reconciled with the current shared state. | Pass. `phase2_localhost.rs::a_conflicting_claim_made_offline_ends_in_reconciling_and_its_owner_resolves_it`, and demo step 9: the offline claim, labelled speculative, moved into `Reconciling` with the online claim that won, and the owner resolved the pair. |
| Concurrent offline changes | Generate conflicting changes during disconnection. | Conflicts are detected and resolved or surfaced according to the consistency model. | Pass. `phase2_localhost.rs::an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict` (one `concurrent_update` reported); `crates/incident/tests/claims.rs::both_speculative_the_first_is_granted_the_second_makes_the_pair`. The offline sweep logged 3,668 `concurrent_update` conflicts and 323 replays refused by the planner's re-plan cap. |
| Offline workload under stress | Run offline cycles while the integrated workload is active. | The system handles disconnection and reconnection without violating the defined policy. | Pass. Integrated sweep (`experiments/sweeps/integrated.toml`, 15 runs at 200, 500 and 1,000 ops/s with presence, peers, claims and a 10 s coordinator silence): all 36 offline episodes reconciled and 0 writes were stranded. |

Table: Table 13.2. Integrated end-to-end tests.

## 13.3 Measurement-Pipeline Validation

The measurement pipeline is validated separately from the performance experiments. The purpose of this validation is to ensure that the analysis scripts correctly interpret the event logs produced by the client middleware and the integrated system. The validation checks that offline episodes are identified correctly, queued operations are paired with their reconciliation outcomes, and the analysis distinguishes between replayed, obsolete, and unsendable operations. The pipeline also checks that reconciliation delays are measured using timestamps from the same client process and that the reported measurements correspond to the configured experiment window.

Every analysis script (`analysis/analyze.py`, `presence.py`, `phase2_offline.py`, `phase2_claims.py`, `phase2_p2p.py`) has tests that run it on synthetic logs with known answers (`analysis/test_*.py`; 89 Python tests, including the sweep-planning tests in `experiments/`). They include a test added in the final review: series labels containing commas must stay one field in the per-run CSV files, read back with a real CSV reader.

## 13.4 Distributed Systems Test Scenarios

| Scenario | How it is tested | Evidence | Result |
|---|---|---|---|
| Node failure | A node is silenced through the operator channel during load; the others detect it, remove it from the view and keep serving. | `crates/node/tests/runtime_localhost.rs::an_operator_silence_is_detected_the_others_keep_serving_and_the_node_rejoins`; `crates/replication/tests/scenarios.rs::a_short_silence_needs_no_view_change` | Pass |
| Leader failure and re-election | The coordinator is silenced; a new one is elected by majority vote and the old one is fenced by epoch. | `runtime_localhost.rs::silencing_the_coordinator_elects_a_new_one_and_fences_the_old`; `scenarios.rs::coordinator_failover_keeps_committing_and_the_old_coordinator_is_fenced`, `an_isolated_coordinator_steps_down_within_its_lease`, `a_returning_node_does_not_disrupt_a_healthy_coordinator`; `crates/replication/tests/rules.rs` (6 rule tests) | Pass |
| Replication | A proposal is committed by a majority and applied on every node; stale plans are rejected; random faults never break safety. | `scenarios.rs::a_proposal_is_committed_and_applied_on_every_node`, `a_plan_from_a_stale_snapshot_is_rejected`, `two_plans_writing_one_incident_cannot_both_commit`; `crates/replication/tests/simulation.rs::random_faults_never_break_safety_and_the_cluster_recovers`, `losing_the_majority_stalls_but_never_corrupts` | Pass |
| Directory agreement | Three replicas apply the same presence entries, one silenced during churn; directory hashes are compared. | `crates/directory/tests/cases.rs::every_node_that_applies_the_same_entries_holds_the_same_directory`, `a_node_silenced_during_churn_converges_after_catching_up`; `crates/directory/tests/checkpoints.rs`; `phase2_localhost.rs::users_register_through_the_log_and_every_node_holds_the_same_directory`, `a_node_silenced_during_presence_churn_rejoins_with_the_same_directory` | Pass |
| Network disconnection | A client process goes offline: its writes join the outbox, its peer layer stops, its peers hold updates for it. | `crates/client/tests/offline.rs` (7 tests); `crates/peer/tests/cloud.rs::the_offline_switch_of_the_middleware_also_silences_the_peer_layer`; `crates/peer/tests/transport.rs::a_peer_process_that_died_is_unreachable_and_its_updates_are_held` | Pass |
| Reconnection | A client reconnects: catch-up, replay under original ids, catch-up again; a woken node catches up before it plans. | `phase2_localhost.rs::a_reconnecting_client_catches_up_with_changes_since`; `offline.rs::two_reconnects_at_once_do_not_replay_or_drop_twice`; `scenarios.rs::a_woken_old_coordinator_is_sent_only_what_it_missed`, `no_injection_while_a_reconnected_node_is_still_catching_up` | Pass |
| Duplicate messages | Retransmitted requests, peer frames and gossip copies must take effect once. | `scenarios.rs::competing_executors_get_one_result`; `crates/peer/src/link.rs::many_messages_over_a_lossy_link_arrive_exactly_once`; `crates/peer/tests/transport.rs::a_missing_acknowledgment_causes_retransmission_and_exactly_once_delivery`; `crates/peer/tests/dissemination.rs::duplicates_are_suppressed_so_every_process_delivers_once`; `cases.rs::registering_twice_in_one_run_only_extends_the_lease` | Pass |
| Bounded forwarding | Gossip respects f and h; many peers never storm. | `dissemination.rs::the_hop_limit_bounds_how_far_an_update_travels`, `fan_out_limits_every_sender_to_f_endpoints`, `many_peers_exchanging_updates_never_storm`, `direct_fan_out_and_gossip_behave_as_designed` | Pass |
| Peer failure detection | A silent peer is declared Down by timeout and recovers; a peer back from a short silence is resent to at once. | `transport.rs::a_silent_peer_is_detected_by_timeout_and_recovers`, `a_peer_back_from_a_short_silence_is_resent_to_at_once_not_marked_down` | Pass |
| Conflict detection | Every ordering of two claims (both online, one delayed, one offline, both offline), for resources and tasks, including 60 random interleavings against a stand-in coordinator. | `crates/incident/tests/claims.rs` (29 tests), e.g. `two_online_claims_planned_together_cannot_both_commit`, `a_speculative_claim_on_a_taken_resource_moves_both_into_reconciling`, `no_interleaving_over_commits_a_resource_or_a_task`; `phase2_localhost.rs::a_conflicting_claim_made_offline_ends_in_reconciling_and_its_owner_resolves_it` | Pass |
| Synchronization | A reconnecting client and a rejoining node reach the cloud's committed state. | `phase2_localhost.rs::an_offline_client_reads_its_cache_replays_its_writes_and_reports_the_conflict`; `claims.rs::leases_reach_the_catch_up_read_with_their_pairs`; `scenarios.rs::entries_only_the_old_coordinator_held_are_replaced` | Pass |

Table: Table 13.3. Distributed-systems test scenarios.

## 13.5 Stress and Edge-Case Testing

**Workload intensity.** The automated sweeps (Section 14) drive the integrated system well past the demo's load:
- 0 to 6,000 registered users refreshing every 10 s on top of 400 incident ops/s (up to 648 presence writes and 1,027 log entries per second);
- offline episodes of 5–20 s at 200–800 ops/s, and claims on as few as 2 targets, so most claims contend;
- 12 and 24 client processes with 40 users each exchanging peer updates (about 609,000 updates in the P2P sweep);
- every Phase 2 workload at once at 200, 500 and 1,000 ops/s, with the coordinator silenced for 10 s in every run.

All 150 final runs completed; none failed or was rerun.

**Edge cases tested deliberately:**
- wrong client clocks: one client a day ahead, a third of the clients fast, everyone leaving followed by a long pause (`crates/directory/tests/clocks.rs`, 10 tests);
- late retries and restarted clients (`cases.rs::a_late_retry_of_an_older_request_cannot_undo_a_newer_move`, `a_newer_run_of_the_client_replaces_the_record`; `link.rs::a_restarted_peer_is_accepted_through_its_opening_hello`);
- a peer back from a silence shorter than the failure timeout (`transport.rs::a_peer_back_from_a_short_silence_is_resent_to_at_once_not_marked_down`);
- going offline during a replay, and two reconnects at once (`offline.rs`);
- the retention limit R and the destination cap of the pending store (`pending.rs`);
- leases judged while the committed clock lags, and a fast client clock trying to lengthen a lease (`claims.rs::queries_and_plans_agree_on_a_lease_while_the_committed_clock_lags`, `a_fast_client_clock_cannot_lengthen_a_lease`);
- a process still offline when the load ends: the peer layer stays up through the drain so held updates can still be delivered.

**Unexpected behaviour found and fixed.** Reviews and tests found the following before the final runs; each fix has a regression test and a design-log entry:
- **Directory clocks (DL-085).** A few clients with fast clocks could take honest users offline, and a late request from an old run could bring a user back. The directory now applies writes against the median of recent writers and ignores another run's older requests.
- **Offline races (DL-087).** A write could join the outbox just after reconnection put the link up and be stranded; link changes raced; an entry too large to send kept a process offline for good; replays with their original timestamps dragged the committed clock back. All fixed: link changes are compare-and-swap, unsendable entries are dropped and counted, and replays are stamped at replay time.
- **Over-committed claims (DL-090).** The first lease design wrote only the lease, so two concurrent claims on the same units could both commit, and the planner ignored leases. Leases became holds on the resource, and every claim writes its item, so the coordinator's version check serializes them. Removing the read set from a claim fails three tests.
- **Peer layer (DL-091).** A peer back from a short silence was marked Down; updates for an unreachable process were held once per user, not once per process; a restarted process reused its update ids, which its peers then dropped as seen; the offline switch let traffic through while reconnecting. All four are fixed and tested.
- **Tests and analysis.** A Phase 2 end-to-end test failed only in continuous integration: its node ports lay inside Linux's ephemeral range, where a parallel test's outgoing connection could take them. The ports were moved below that range. The per-run CSV files of four analysis scripts were written without quoting, so a series label with a comma shifted columns; they now use a CSV writer, with a test.

## 13.6 Test Results Summary

| Test name | Objective | Expected result | Actual result | Status | Relevant evidence |
|---|---|---|---|---|---|
| `replication` | Election, log, views, fencing, rejoin, fault injection | Safety under every fault; recovery after it | 29 passed, 1 ignored (a coverage report run on demand) | Pass | `crates/replication/tests/{rules,scenarios,simulation}.rs` |
| `node` | Three real nodes over sockets; Phase 2 end to end | Same directory on all nodes; catch-up, offline replay and conflicting claim work end to end | 46 passed | Pass | `crates/node/tests/{runtime_localhost,phase2_localhost,core_task}.rs` |
| `selection` | MWBE scoring, policies, claims of executors, load knob | All nodes agree on one executor per request | 37 passed | Pass | `crates/selection` unit tests |
| `incident` | Planner, change index, claims and leases | Deterministic plans; no unit given twice under any interleaving of claims | 82 passed, 2 ignored (planner timing benchmarks run on demand) | Pass | `crates/incident/tests/{planner,changes,claims}.rs` |
| `directory` | Presence rules, the six spec cases, wrong clocks, checkpoints, client agent | Identical directories on every replica; no user hidden by another's clock | 39 passed | Pass | `crates/directory/tests/{cases,clocks,checkpoints,agent}.rs` |
| `peer` | Links, seen set, dissemination, pending store, cloud bytes | Exactly-once delivery per process; bounded forwarding; held updates delivered; no peer payload at the nodes | 37 passed | Pass | `crates/peer/tests/{transport,dissemination,pending,cloud}.rs` |
| `client` | Middleware, offline outbox, cache | Writes keep their ids, replay in order, nothing stranded | 30 passed | Pass | `crates/client/tests/{middleware,offline}.rs` |
| `loadgen`, `proto`, `ctl` | Workload, P2P in the load generator, codec, operator tool | Workers exchange updates directly; messages round-trip | 18, 18 and 4 passed | Pass | `crates/loadgen/tests/{e2e,p2p}.rs` |
| All Rust tests | `cargo test --workspace` | All pass | 340 passed, 0 failed, 3 ignored | Pass | CI on `main`; run on 5 December 2026 |
| Analysis and sweep planning | Analysis scripts on synthetic logs; sweep plans | Known answers reproduced | 89 passed | Pass | `pytest analysis experiments` |
| Demo, steps 1–9 | The required scenarios: eight live, scale/stress by the sweeps | Each step completes and checks itself | All nine steps ran against the emulated lab and exited cleanly | Pass | `results/summary/demo/phase2-demo-lab.log` |
| Sweeps | Presence, offline, conflict, P2P, integrated | Every run completes with usable logs | 150 runs, none failed or rerun | Pass | `results/summary/*`, Section 14 |

Table: Table 13.4. Test results summary.

One Phase 1 test, `no_false_suspicion_while_planning_saturates_every_core`, oversubscribes the CPU threefold on purpose; it passes on an idle machine and can fail only when another CPU-heavy job shares it. It passed in the final run.

# 14. Experimental Evaluation and Performance Analysis

## 14.1 Experimental Objectives

The Phase 2 experiments answer one question per Phase 2 design decision, and together they cover the measurements the project description asks for: discovery query latency and presence-table convergence; P2P delivery latency, duplicate-message rate and forwarding overhead; offline reconciliation delay and the number and type of conflicts; and request latency, failover and recovery with the whole system running.

| Experiment | Question | Design decision it tests |
|---|---|---|
| Presence (`presence.toml`) | What does a replicated directory cost the cloud, how fast does it converge, and does it survive a coordinator failure? | Presence writes through the log, without batching (decision 1) |
| P2P (`p2p.toml`) | Do peers deliver to a zone's followers once each, within the hop limit, without the cloud? Direct fan-out or gossip? | Bounded dissemination (decision 6); one endpoint per process (decision 5) |
| Offline (`offline.toml`) | How long does reconciliation take, and what happens to what was queued? | The best-effort offline policy and the reconnection order (decision 9) |
| Conflict (`conflict.toml`) | How often do claims race, how many offline claims end in `Reconciling`, and how do pairs end? | Claims on holds and the conflict policy (decision 8) |
| Integrated (`integrated.toml`) | Does the whole system keep Phase 1's behaviour with every Phase 2 workload at once and a coordinator failure? | Integration of all of the above |

Table: Table 14.1. Experiments and the decisions they test.

For the offline experiments in particular, the Phase 2 experiments evaluate the behaviour of the client-side offline mechanism under different disconnection durations and update rates. The primary objective is to determine how the duration of disconnection and the rate of updates generated during disconnection affect the time required for a client to recover its state after reconnecting. The experiments also measure the number of operations replayed, the number of updates fetched during catch-up, and the number of updates that are discarded because they have become obsolete. These measurements evaluate the trade-off between supporting local operation during disconnection and the time and communication overhead required to reconcile the client after reconnection. The experiments use repeatable workloads and multiple seeds so that the results can be compared across configurations.

## 14.2 Experimental Setup

**Environment.** All Phase 2 sweeps ran in an emulated lab that reproduces the six-machine topology: three cloud and three client Linux containers with 3 CPUs each on one private network, with the lab's measured round trip (3.3 ms on average) added to every packet, driven by a controller exactly as on the physical machines (`experiments/machines.docker.toml`). The final runs used the merged code (commit `019682d`; later commits changed only documentation and analysis output) on 5 December 2026: 150 runs, all of which completed (DL-092).

**Method.** `experiments/run_sweep.py` runs every configuration with 5 seeds. Each run has a warm-up, a measured window, a drain and a settle period, and all client processes share one start time. Only requests sent in the measured window are counted. Every node and client process writes a JSON-lines event log; per-run measures are computed from the logs, averaged within a seed, and reported as means over seeds with Student-t 95% intervals. The tables below give the means; the intervals are in the summaries under `results/summary/` and are small relative to the effects discussed: for example about ±0.1 ms on median latencies, ±1–2 ms on p99 incident latency, ±0.3 ms on claim latency, under ±0.01 on delivery ratios, and ±0.1–0.3 s on median reconciliation delays (larger, ±2.3 s, after 20 s offline).



| Sweep | Configurations | Seeds | Runs | Load | Processes × users | Window |
|---|---|---|---|---|---|---|
| Presence | 0, 1,500, 3,000, 6,000 users; 3,000 users with the coordinator silenced 10 s | 5 | 25 | 400 ops/s incident mix | 4 × 125–500 per machine | 40 s |
| Offline | Table 14.3 | 5 | 30 | 200–800 ops/s | 4 × 125 | 60 s |
| Conflict | 2, 8, 32 claim targets with half the processes offline; 8 targets with 0, 25, 50, 100% offline | 5 | 35 | 400 ops/s, 20% claims | 4 × 125 | 60 s |
| P2P | direct; gossip f=2 h=2, f=3 h=3 (12 processes); direct, gossip f=3 h=3, f=4 h=3 (24 processes); 12 processes with a quarter offline (direct, gossip); no peer layer | 5 | 45 | 200 ops/s | 4 or 8 × 40 | 40 s |
| Integrated | 200, 500, 1,000 ops/s, every Phase 2 workload, coordinator silenced 10 s | 5 | 15 | 200–1,000 ops/s | 4 × 50 | 50 s |

Table: Table 14.2. The five Phase 2 sweeps (150 runs).

**The offline experiment.** The experiments are conducted using the integrated RescueMesh system. The Phase 2 workload generator is used to generate offline cycles and updates while the client is disconnected. The offline experiment varies the disconnection duration and the rate at which updates are generated during the offline period. The experiment runner collects the client event logs and the associated experiment configuration for each run. The analysis pipeline processes the raw logs to calculate reconciliation delay and the outcomes of pending updates.

| Parameter | Value |
|---|---|
| Execution environment | Emulated lab: 6 Linux containers (3 cloud, 3 client), 3 CPUs each, 3.3 ms round trip; plus a controller |
| Number of cloud nodes | 3 |
| Number of client machines | 3 |
| Client processes per machine | 4 |
| Simulated users per process | 125 |
| Offline duration | 5, 10 and 20 s (at 400 ops/s) |
| Update rate during offline period | 200, 400 and 800 ops/s over all clients (10 s offline) |
| Processes going offline | every client process, each on its own randomized schedule, about every 20 s |
| Number of seeds per configuration | 5 (30 runs) |
| Run duration | 103 s: 10 s warm-up, 60 s measured, 30 s drain, 3 s settle |
| Warm-up and measurement periods | 10 s warm-up, 60 s measured window |
| Workload mix | 60% incident reports, 20% resource offers, 15% resource updates, 5% queries; open loop |

Table: Table 14.3. Setup of the offline experiment.

## 14.3 Discovery and Presence

Presence ran on top of the Phase 1 incident mix at a fixed 400 ops/s, with 0 to 6,000 users registered, each refreshing every 10 s on a 30 s lease, moving zone about once a minute and asking a discovery question about every 30 s.

| Users | Presence writes/s | Log entries/s | Incident p50 / p99 (ms) | Presence write p50 / p99 (ms) | Convergence p50 / p99 (ms) | Discovery p50 / p99 (ms) | Node memory growth (MB/min) |
|---|---|---|---|---|---|---|---|
| 0 | 0 | – | 13.3 / 31.4 | – | – | – | 48 |
| 1,500 | 162 | 543 | 12.6 / 29.5 | 11.2 / 23.1 | 3.3 / 10.4 | 3.1 / 4.0 | 52 |
| 3,000 | 324 | 704 | 12.4 / 27.3 | 11.1 / 22.4 | 3.1 / 8.9 | 3.1 / 3.9 | 58 |
| 6,000 | 648 | 1,027 | 12.3 / 25.6 | 11.0 / 22.4 | 2.8 / 6.9 | 3.1 / 3.9 | 69 |
| 3,000, coordinator silenced | 324 | 704 | 12.3 / 63.8 | 11.0 / 36.5 | 3.7 / 9,628 | 3.2 / 4.0 | 85 |

Table: Table 14.4. Presence cost and convergence (means over 5 seeds). Convergence is the time from the first to the last node applying a committed presence entry; in the silence runs its p99 is the silenced node applying, once awake, the entries it missed.

![Figure 14.1. Incident and presence latency as users are added (results/summary/presence/presence-latency.png).](figs/fig14_presence.png)

- **Decision 1 is confirmed: presence through the log costs nothing measurable.** Up to 648 presence writes and 1,027 log entries a second, the incident median stayed at 12.3–13.3 ms and its p99 fell from 31.4 to 25.6 ms. A presence write costs what any committed write costs, 11 ms at the median, so batching refreshes, the planned fallback, was not built.
- **Convergence** takes one replication round in the 3.3 ms network (Table 14.4), and over 474,000 committed presence entries all three nodes applied every one with the same outcome: none missing, none applied differently, none ignored. **Discovery** takes one round trip to the answering node.
- **Under failure** (Section 6.4): about 3,200 presence writes committed during each 10 s silence (16,128 over the five runs); failover took 0.7 s (± 0.3 over the seeds); the woken node caught up about 7,100 entries in 0.25 s and then agreed on every entry; and no node was falsely suspected or wrongly removed in any of the 25 presence runs.
- **Limit.** The log is held in memory, so node memory grows 48–69 MB a minute at these rates. This bounds one run of the cluster to tens of minutes, enough for the experiments and the demo; a long-lived deployment would need log compaction.

## 14.4 P2P Dissemination

**Loopback** (`rm-peer-bench`, one machine, up to 64 processes with one user each, 3 seeds, `results/summary/p2p/`): no process delivered an update twice and no update travelled beyond h. Direct fan-out reached every follower, at a cost of one copy per follower. Gossip bounds the origin's cost at f, at the price of duplicates and, in large zones, completeness: in 64-process zones gossip with f = 3, h = 3 reached 45% of followers at 0.22 duplicates per copy; in 8-process zones it reached 99.3%.

**Emulated lab** (`results/summary/p2p-lab/`). Three client machines, 12 or 24 processes with 40 users each, 30 zones (so a zone is followed by about three quarters of the processes), the Phase 1 workload at 200 ops/s. Every committed report and offer is published to its zone's followers through the peer layer, and one summary in ten is acknowledged.

| Configuration | Delivered | Updates complete | Latency p50 / p99 | Copies per delivery | Peer traffic | Nodes received |
|---|---|---|---|---|---|---|
| Direct, 12 processes | 100% | 100% | 2 / 3 ms | 1.0 | 235 KB/s | 185 KB/s |
| Gossip f = 2, h = 2, 12 | 60% | 2% | 2 / 5 ms | 1.2 | 153 KB/s | 185 KB/s |
| Gossip f = 3, h = 3, 12 | 96% | 74% | 2 / 5 ms | 2.4 | 523 KB/s | 185 KB/s |
| Direct, 24 processes | 100% | 100% | 2 / 3 ms | 1.0 | 672 KB/s | 219 KB/s |
| Gossip f = 3, h = 3, 24 | 83% | 7% | 2 / 6 ms | 1.8 | 926 KB/s | 219 KB/s |
| Gossip f = 4, h = 3, 24 | 94% | 38% | 2 / 5 ms | 2.5 | 1.47 MB/s | 219 KB/s |
| No peer layer, 12 | – | – | – | – | 0 | 174 KB/s |

Table: Table 14.5. P2P dissemination in the emulated lab (means over 5 seeds). "Delivered" is the share of (update, following process) pairs that received the update; "complete" is the share of updates that reached every following process.

![Figure 14.2. Delivery ratio, copies received per delivery and p99 delivery latency for each configuration (results/summary/p2p-lab/p2p.png).](figs/fig14_p2p.png)

- **Correct in every configuration.** Of about 609,000 updates, no process delivered one twice, and none travelled beyond h: duplicate suppression and bounded forwarding hold under load.
- **Latency** is 2 ms at the median and 3–6 ms at p99, one or two TCP hops in the 3.3 ms network, compared with the 11–13 ms of a committed write through the cloud.
- **At these zone sizes, direct fan-out is complete, and cheaper than every gossip setting that comes close to it.** A zone here is followed by 9 of 12 processes, or 18 of 24. Gossip forwards mostly to processes that already have the update: with f = 3, h = 3, 59% of the copies it sends are duplicates with 12 processes and 45% with 24, and it still misses 4% and 17% of followers. Only f = 2, h = 2 sends fewer bytes than direct fan-out, and it reaches 60% of followers. Gossip bounds what the origin sends at f; that pays only when a zone holds many more processes than here, as the loopback sweep shows. Gossip stays the default because a real deployment's zones are not bounded by six machines; `p2p.strategy = "direct"` is the better setting for zones of a dozen processes.
- **Offline peers.** With one process in four going offline for 10 s about every 20 s, direct fan-out delivered all 64,499 updates held for them, a median of 6.1 s after they were published; gossip delivered 91,537 of 91,993, and the other 456 were dropped at the retention limit R = 32, the oldest first, and counted.
- **The cloud does not carry peer payloads.** The nodes received 174 KB/s without the peer layer and 185 KB/s with it, while 153 KB/s to 1.5 MB/s went between the peers. The small rise is the discovery reads, which also lower the nodes' bytes per client request from 240 to 190.

## 14.5 Offline Operation: Reconciliation Delay

Reconciliation delay measures the time required for a client to recover its state after reconnecting. The measurement begins when the client restores communication and ends when the synchronization procedure completes. It includes the time required for the client to retrieve committed changes from the cloud, replay queued operations, and reconcile the local cache. The reconciliation delay is evaluated against the duration of the offline period and the rate at which updates are generated while the client is disconnected. This measurement is used to evaluate whether longer offline periods and higher update rates increase the amount of work required during recovery.

| Configuration | Episodes | Delay p50 / p95 | Replayed / episode | Fetched / episode | Pages / episode |
|---|---|---|---|---|---|
| 5 s offline, 400 ops/s | 129 | 3.1 / 3.7 s | 235 | 5,611 | 6.7 |
| 10 s offline, 400 ops/s | 100 | 6.2 / 7.1 s | 458 | 10,211 | 11.2 |
| 20 s offline, 400 ops/s | 70 | 9.1 / 13.5 s | 712 | 16,248 | 17.3 |
| 10 s offline, 200 ops/s | 107 | 2.6 / 3.1 s | 185 | 4,335 | 5.5 |
| 10 s offline, 400 ops/s (rate series) | 100 | 6.2 / 7.1 s | 458 | 10,205 | 11.3 |
| 10 s offline, 800 ops/s | 61 | 19.0 / 32.1 s | 1,526 | 32,863 | 33.9 |

Table: Table 14.6. Reconciliation delay (`results/summary/offline/`, means over 5 seeds).

![Figure 14.3. Reconciliation delay against the time offline and the update rate (results/summary/offline/offline-delay.png).](figs/fig14_offline.png)

- **The delay grows with the time offline,** since there is more to fetch and replay: 3.1 s after 5 s offline, 6.2 s after 10 s, 9.1 s after 20 s at the median.
- **It grows steeply with the write rate,** from 2.6 s at 200 ops/s to 19.0 s at 800 ops/s for the same 10 s. The replay is serial, about one commit (11 ms in the lab) per write, so a process replays at most about 90 writes a second; at 800 ops/s it keeps writing about 63 a second while reconnecting, close to that bound, so the queue drains slowly.
- **The catch-up itself is cheap:** thousands of changes arrive in a few pages of up to 1,000 items each. The delay is set by the replay, not by the catch-up.
- **What this means for the design.** Replaying different users' writes in parallel, each user's in order, would remove most of the delay; it was not built, because the serial replay keeps the order guarantees simple and the policy is best effort.

## 14.6 Pending-Update Outcomes

This section concerns the client's own outbox, the writes it queued while offline; the updates that peers held for an offline process are reported in Sections 14.4 (456 dropped at the retention limit with gossip) and 14.8. The experiments also evaluate how updates retained during disconnection are handled after the client reconnects. The analysis distinguishes between updates that are successfully replayed or delivered, updates that are discarded because they have become obsolete, and updates that cannot be sent. This distinction is important because a low reconciliation delay alone does not establish that all relevant updates have been recovered. The outcomes of pending updates must also be considered.

| Metric | Result |
|---|---|
| Offline episodes | 567, all reconciled |
| Writes queued while offline | 283,795 |
| Mean updates replayed per offline episode | 185–1,526 depending on the configuration (458 at 10 s, 400 ops/s) |
| Mean updates fetched per offline episode | 4,335–32,863 (about 10,200 at 10 s, 400 ops/s) |
| Total obsolete updates dropped | 0 |
| Total unsendable updates | 0 |
| Total stranded updates | 0 |
| Mean number of catch-up pages | 5.5–33.9 per episode |
| Reads made offline answered from the cache | 97–98% |
| `concurrent_update` conflicts | 3,668 |
| Writes refused on replay | 323 (all the planner's re-plan cap) |

Table: Table 14.7. Pending-update outcomes over the 30 offline runs.

The results indicate how the offline policy handles updates accumulated during disconnection. Every queued write was accounted for: each was replayed under its original identifier, and none had to be dropped as obsolete or unsendable. With 0 stranded writes, the experiment found no queued update that was neither replayed nor accounted for through the documented discard policy. None became obsolete because the incident TTLs and resource leases in the workload outlast the longest offline period, so every queued write was still meaningful when it was replayed. The 3,668 `concurrent_update` conflicts are queued updates whose resource the cloud changed while the client was away; they are counted over a window with known false positives (a change committed just before the client went offline but fetched only on return counts too), so they are an upper bound. The 323 writes refused on replay (532 counting warm-up and drain) all failed with the planner's re-plan cap under contention ("resources kept changing; please retry"), which online clients also meet at these rates; none was a conflict with an offline change.

## 14.7 Claims and Conflicts

The conflict sweep adds claims (15% resource claims, 5% task claims) to the incident mix at 400 ops/s, with 10 s leases, a few claimable targets per zone to create contention, half (or 0–100%) of the processes going offline for 10 s about every 20 s, and owners who resolve `Reconciling` pairs every 2 s.

| Configuration | Online refused: item held | Online planned again (stale) | Speculative into `Reconciling` | Speculative granted though changed | Claim latency p50 / p95 |
|---|---|---|---|---|---|
| 2 targets, half offline | 76% | 0.9% | 12% | 3% | 12.9 / 20.6 ms |
| 8 targets, half offline | 61% | 1.0% | 26% | 8% | 12.9 / 20.7 ms |
| 32 targets, half offline | 34% | 0.7% | 30% | 18% | 13.0 / 20.6 ms |
| 8 targets, no process offline | 73% | 0.9% | – | – | 12.9 / 20.6 ms |
| 8 targets, a quarter of processes offline | 67% | 0.9% | 30% | 10% | 12.9 / 20.5 ms |
| 8 targets, all processes cycle offline | 51% | 0.8% | 23% | 8% | 13.0 / 20.6 ms |

Table: Table 14.8. Claims and conflicts (`results/summary/conflict/`, means over 5 seeds; 123,630 online and 31,144 speculative claims in all).

![Figure 14.4. Claim outcomes against contention and the share of processes offline (results/summary/conflict/conflict.png).](figs/fig14_conflict.png)

- **A claim costs one commit,** 13 ms at the median and 21 ms at p95, whatever the contention and however many claimants are offline.
- **The race is rare.** Two claims planned on the same version, with the second planned again by the executor, are about 1% of online claims. Most refusals are of items already held when the claim was planned, by an earlier lease or by dispatch: users claim what looked free in a cache up to 2 s old.
- **Speculative claims.** With more targets, contention is lower: fewer online claims are refused, and more offline claims are granted although their item changed (reconciled automatically). Between 12% and 30% of speculative claims met a lease they could not have seen and moved into `Reconciling`.
- **How the 7,463 pairs left `Reconciling`:** 65% by the owner's decision, at a median of 2.4–3.0 s (the owners' 2 s polling period plus the cache's 2 s sync, which a real owner would replace with a notification); 32% at expiry, at a median of 2.8–6.8 s, because the later lease ends with the earlier one (42% when every process went offline, since owners cannot decide while offline); 3% by a release.
- **Safety** (no unit given twice) is shown by the tests of Section 13, which check it after every commit; the sweep does not check the nodes' state.

## 14.8 The Integrated System

Every client process (4 per client machine, 50 users each) ran everything at once: the Phase 1 operations with claims on resources and tasks; presence registration, refreshes, moves and discovery; the peer layer (gossip f = 3, h = 3) publishing every committed report and offer; and offline episodes, with one process in four going offline for 10 s about every 30 s. The coordinator was silenced for 10 s, 15 s into the measured window.

| Offered (ops/s) | Completed (ops/s) | Latency p50 / p95 / p99 | p99 during the silence | Failover | Catch-up |
|---|---|---|---|---|---|
| 200 | 335 | 8.8 / 20.1 / 27.5 ms | 207 ms | 0.6 s | 2,550 entries in 0.28 s |
| 500 | 632 | 10.2 / 20.5 / 31.6 ms | 240 ms | 0.7 s | 5,400 entries in 0.24 s |
| 1,000 | 1,010 | 11.4 / 23.0 / 43.5 ms | 319 ms | 0.7 s | 10,300 entries in 0.30 s |

Table: Table 14.9. The integrated system (`results/summary/integrated*/`, means over 5 seeds).

"Completed" counts every request answered in the measured window, including presence registrations, refreshes and moves and the discovery reads, which come on top of the offered rate; latency is over the same requests. It leaves out the claim owners' decisions, which are logged as background work, and the writes a reconnecting process replays, which are logged as reconciliation. At 1,000 ops/s many replays fall outside the window (they take about 25 s, see below), so completed is close to offered.

![Figure 14.5. Throughput and windowed p99 latency around the coordinator's silence in one integrated run at 500 ops/s. The silence begins at 0 s; the throughput drop after about 35 s is the end of the measured window.](figs/fig14_integrated_timeline.png)

- **Phase 1's behaviour holds with every Phase 2 workload running.** Failover took 0.6–0.7 s, and no node was falsely suspected or wrongly removed in 15 runs. The p99 latency spikes for the half second of the commit pause and is back in its band within about a second; after the silence it returned to its level before it (24.7 and 25.1 ms at 200 ops/s; 35.1 and 36.1 ms at 1,000).
- **Load stays even.** Jain's index over busy time was 0.990–0.993.
- **Election overhead.** Each run had exactly one coordinator election after start-up, the one caused by the injected silence, lasting 10–23 ms and costing 4 election messages. MWBE cost 1.48–1.78 claim messages per request, with 3.9–6.8% of requests seeing competing claims (from 200 to 1,000 ops/s). Throughput against the number of concurrent clients was measured in Phase 1 (closed-loop sweep); per-node CPU, memory and queue plots for every run are in Appendix F.
- **The directory agrees.** Of about 65,000 presence entries, 8,700 of them committed during the silences, every one was applied by all three nodes with the same outcome. Discovery took 3.1 ms at the median.
- **Claims** took 12.0–12.8 ms at the median and 19.4–20.7 ms at p95; 1.2–1.5% of online claims were planned again on a stale version. Of 2,497 `Reconciling` pairs, 70% were resolved by the owner, 22% at expiry and 9% by a release (rounded).
- **Offline.** All 36 episodes reconciled, with 0 writes stranded. The delay was 2.3 s at the median at 200 ops/s and 7.4 s at 500. At 1,000 ops/s it was 25 s, over only 6 episodes: the serial replay of over 2,000 writes (Section 14.5).
- **Reads offline.** 29%, 54% and 71% were answered from the cache at the three loads. The misses are essentially discovery queries: the cache holds the zones' incidents, resources and leases, not the directory, and only the cloud can answer who is where. The answered shares are consistent with the workload's share of reads that are not discovery queries (33%, 56% and 71%); the event log does not name the query, so this is inferred from the rates.
- **Peers.** Gossip delivered 95% and 94% at 200 and 500 ops/s, and 81% at 1,000; no process delivered an update twice. The fall at 1,000 is the retention limit: R = 32 bounds what one peer holds for one addressee, and at 1,000 ops/s a peer has far more than 32 updates for a process within its 10 s absence, so 79% of those held were dropped, the oldest first, and counted (all but 0.4% at the limit, the rest expired); at 200 ops/s 0.2% were. A process that returns gets its state from the cloud's catch-up, so these drops lose peer copies, not committed state.
- **Memory** grows 50–113 MB a minute at these loads, so the bound of Section 14.3 (a run of tens of minutes) still holds.

## 14.9 Raw Data and Analysis

The raw data for the experiments consists of the event logs produced during the experiment runs, together with the experiment configuration and run metadata. For the offline experiments, the event logs contain the information required to reconstruct offline episodes and their reconciliation outcomes. These include the timestamps of offline transitions, queued operations, cached reads, conflicts, and reconciliation completion events. The analysis script processes these events to calculate reconciliation delay, offline duration, replayed operations, fetched updates, obsolete updates, and conflicts. The raw logs are retained separately from the processed summaries so that the reported results can be reproduced from the original experimental data.

Each run is a directory `results/raw/<sweep>/<run>/` with:

- `meta.json`: the sweep, configuration, seed, load, timing, injected failures with their times, the commit and the binaries' fingerprints, and the preflight checks;
- `config.toml`: the exact configuration every process ran;
- one JSON-lines event log per node (`cloud<n>-node.jsonl`) and per client process (`client<m>-<p>.jsonl`), and a summary per client process with its counters and latency histograms.

The analyses (`analysis/analyze.py` for latency, throughput, failover, elections, fairness and machine health; `presence.py`; `phase2_p2p.py`; `phase2_offline.py`; `phase2_claims.py`) each write a Markdown summary, a per-run CSV and figures to `results/summary/<sweep>/`, which are committed. Raw runs are not committed because of their size (about 19 GB for the 150 final runs); any summary can be regenerated from them with the command in Appendix G.

## 14.10 Experimental Limitations

The offline experiments evaluate the implemented best-effort policy under the conditions represented by the experimental environment. The results should therefore be interpreted within the limits of the workload, network conditions, and failure scenarios used in the experiments. The experiments do not establish that every possible offline operation can be reconciled automatically. Some operations may become obsolete, and some conflicts may require explicit reconciliation. The evaluation also depends on the correctness of the event logs and the analysis pipeline. The reported measurements are therefore interpreted alongside the validation results from Section 13.

More generally:

- **Environment.** The emulated lab reproduces the topology, CPU allocation and round trip of the six lab machines, but its containers share one host, so the absolute numbers are indicative of the real machines rather than identical to them.
- **Phase 2 was measured at one or a few incident rates per sweep;** the Phase 1 sweeps cover the cloud across the full range of loads.
- **The claim workload's owners poll every 2 s,** so the time to the owner's decision measures that period, not the cloud.
- **P2P latency** is the receiver's wall clock minus the origin's, measured from the publish, which comes after the commit and the discovery read. In the emulated lab the containers share one host clock; on machines with separate clocks it depends on NTP, whose offset is logged.
- **Peer and node bytes.** Runs with the peer layer also make discovery reads, which count as client requests at the nodes, so the nodes' bytes against the baseline show the direction, not an exact zero. The direct evidence that peer payloads never reach the nodes is in the tests: no node logs a peer event, and the nodes' counters are checked against three real nodes.
- **Zone sizes.** In the lab a zone is followed by most of the processes, which favours direct fan-out; gossip's advantage needs larger zones, which the loopback sweep covers up to 64 processes.

# 15. Discussion and Limitations

## 15.1 Overall Achievement of Project Objectives

Every Phase 2 deliverable of the project description is implemented, integrated with the Phase 1 cloud, tested and measured:

| Objective | Status | Evidence |
|---|---|---|
| Replicated discovery and presence, consistent on all cloud peers, handling the six named cases | Met | Section 6; 474,000 presence entries applied identically by all three nodes; demo step 6 |
| Direct P2P communication after discovery, without the cloud carrying the payload | Met | Section 7; node byte counters in tests; demo step 7 (44 KB between peers, none to the cloud) |
| Zone subscriptions, duplicate suppression and bounded forwarding | Met | Sections 7.3–7.5; no duplicate delivery and no hop-limit breach in about 609,000 updates |
| Pending updates for offline peers with retention limits and obsolescence | Met | Section 7.6; held updates delivered on return, drops counted with their reason |
| Disconnection and reconnection with a documented best-effort policy | Met | Section 8; 567 episodes reconciled, 0 writes stranded; demo step 8 |
| Leases and reservations with conflict detection and reconciliation | Met | Section 9; 1% races serialized by the version check; `Reconciling` pairs visible and resolved; demo step 9 |
| Integration with Phase 1, end to end | Met | Section 12; integrated sweep with a coordinator failure; all nine demo steps in one run, covering eight required scenarios live and scale/stress by the sweeps |
| Statistically meaningful measurements connected to design decisions | Met | Section 14; 150 runs, 5 seeds each, 95% intervals |

Table: Table 15.1. Phase 2 objectives.

The project also meets the engineering expectations: a shared design log of 92 entries recording alternatives, decisions and the decisions later changed with their reasons; a clear version-control history with every Phase 2 workstream merged through a reviewed pull request; message formats, timeouts, retries and state ownership defined explicitly (Section 10); and automated workloads, fault injection and analysis built before the final measurements.

## 15.2 Strengths of the System

- **One write path for everything shared.** Presence and leases are ordinary committed writes. The whole Phase 1 machinery (MWBE, version checks, duplicate suppression, failover, rejoin) protects them with no new protocol, and a returning server rebuilds the directory and the leases like everything else. The integrated runs show that this costs nothing in failover.
- **Determinism makes consistency checkable.** The directory's rules read only the log, so three servers that applied the same entries hold byte-identical directories, and the checkpoints prove it under load.
- **Safety by construction for claims.** Because a claim writes its item and a lease is a hold, the existing version check serializes concurrent claims; no unit can be given twice, and an offline collision is surfaced rather than resolved silently.
- **Honest delivery semantics.** The peer layer never trusts TCP success, counts every drop with its reason, and bounds every resource it uses: hops, fan-out, seen-set memory, held updates per addressee and per process.
- **Measured, not assumed.** Each design decision was tested by an experiment, and two of the results changed our understanding: presence batching was unnecessary, and at small zone sizes direct fan-out beats gossip.
- **Reviewed and tested.** 340 Rust tests and 89 Python tests, independent reviews of every workstream, and fixes for every issue the reviews found before the final runs.

## 15.3 Known Limitations

The offline policy provides best-effort operation rather than unrestricted offline access to all shared-state operations. Selected operations can be performed locally, but operations that modify shared state remain subject to the cloud's consistency rules. The client cache may contain outdated information while the client is disconnected. The system therefore relies on reconciliation after reconnection rather than assuming that the local cache remains current. The offline switch provides a controlled simulation of disconnection. Its results should be interpreted in the context of the network and workload conditions used during the experiments. The experiments also evaluate a finite set of offline durations, update rates, and conflict scenarios. They do not establish the behaviour of the system under every possible network partition or concurrent-update pattern.

Further limitations of the design:

- **The log is in memory and never truncated,** so node memory grows 48–113 MB a minute at the measured loads and a single run of the cluster is bounded to tens of minutes. Log compaction behind a snapshot would remove this.
- **The replay is serial,** so reconciliation after a long absence at a high write rate takes tens of seconds (Section 14.5).
- **The cloud tolerates one failed server.** With two unavailable it stops committing rather than diverge.
- **Discovery answers can be slightly stale** (up to the client's 1 s cache plus one replication round), so the peer layer must expect some listed peers not to answer.
- **Peer acknowledgments do not name their stream,** so an acknowledgment for an old stream still in flight could acknowledge messages of a new one after a reset; this needs a burst of retransmissions to be in flight exactly when the link is reset, and if it happens the peer timeout detects the stall and recovers the link.
- **A `Subscribe` replaces a user's zones and may be reordered** after a silence; the next discovery answer or move corrects it.
- **No speculative peer updates are published,** because the offline switch takes the whole process's peer traffic down while its changes are unconfirmed.
- **"Direct P2P" is per process:** two users of one client process exchange updates in memory, through their shared peer listener (plan decision 5).

## 15.4 Challenges and Lessons Learned

**Technical lessons.**

- **Put shared state in the log early.** Every time we were tempted to keep something as soft state on each server (presence tables, live digests), the three servers disagreed under churn. Making it part of the replicated state, applied by deterministic rules, removed whole classes of bugs.
- **Clocks are inputs, not truths.** The directory's expiry and the leases' timing both went through review rounds because a client's or a server's clock could move them. Taking time from the log (medians of writers, plan time) was the robust answer.
- **Measure the bound you claim.** The hop limit, the duplicate rate and the retention drops are all logged per update, so the report can show that the bounds held over hundreds of thousands of updates, not just in a unit test.
- **Review finds what tests do not.** Independent reviews found bugs that the tests had missed (Section 13.5); each became a regression test.
- **Simple beats clever at small scale.** Direct fan-out outperformed gossip at the lab's zone sizes, and on identical servers random load balancing is already close to ideal; the sophisticated mechanism earns its place only where its conditions hold.

**Teamwork lessons.**

- **Fix interfaces before splitting work.** The Phase 2 plan fixed the message types and the traits between components first, which let five workstreams proceed in parallel and merge cleanly.
- **Integrate continuously, through reviews.** Two pushes that reached the main branch without review broke the build; after that, every change went through a pull request, continuous integration and an independent review, and integration problems were found while they were still small.
- **Keep a design log.** Recording alternatives and reasons as we went made the decisions defensible, made changed decisions traceable, and made this report possible.


## 15.5 Future Improvements

- **Log compaction** behind a snapshot, so the cluster can run indefinitely and a rejoining server can catch up from the snapshot plus a short suffix.
- **Parallel replay** of different users' offline writes, each user's in order, to remove most of the reconciliation delay at high write rates.
- **Adaptive dissemination:** direct fan-out for small zones and gossip for large ones, chosen per zone from the discovery answer's size.
- **Owner notifications** for `Reconciling` pairs instead of polling, so the owner's decision takes milliseconds rather than seconds.
- **Caching the directory** for offline discovery of the last known peers, labelled as possibly stale.
- **Five servers** to tolerate two failures, which the majority-vote design supports without change.
- **A confirmation run on the six physical machines** of the full Phase 2 sweeps.

# 16. Conclusion and Future Work

## 16.1 Project Summary

RescueMesh Phase 2 turned a replicated cloud that users could only talk to into a cloud-P2P environment in which users find each other, communicate directly, keep working while disconnected, and contend for resources under an explicit conflict policy. It did so by building every new kind of shared state (the directory and the leases) on the Phase 1 write path, and every new kind of client behaviour (the peer layer and the offline manager) around one unit, the client process. The result is one integrated system, written in Rust, with a peer protocol of its own, a documented offline policy, a consistency model for every kind of state, and an automated evaluation.

## 16.2 Key Achievements

- A replicated directory whose three replicas applied 474,000 presence entries identically, at no measurable cost to incident processing, and that survives a coordinator failure with the same agreement.
- A peer layer that delivered about 609,000 updates with no duplicate delivery and no hop-limit breach, 2 ms at the median, without the cloud carrying the payload, and that holds and later delivers updates for offline peers within explicit limits.
- An offline policy under which 567 offline episodes all reconciled, with no write lost or applied twice and every conflict reported.
- Leases on which concurrent claims are serialized by the existing version check (about 1% of claims raced), with offline collisions made visible as `Reconciling` pairs and resolved by owners, release or expiry.
- An integrated system that kept Phase 1's failover (0.6–0.7 s) and recovery with every Phase 2 workload running at once, and one demonstration run covering the required scenarios (eight live, scale/stress through the sweeps).

## 16.3 Final Evaluation

The project meets its Phase 2 objectives (Table 15.1). Everything described in Sections 6–12 is implemented and runs in the final system; the measurements in Section 14 come from that system, on the merged code. The things we planned but did not build are stated as such: refresh batching (shown unnecessary), parallel replay, log compaction and speculative peer updates. The main limitation of the evaluation is that it ran in an emulated lab of the six machines rather than on the machines themselves; the demo and the sweeps run unchanged on the six physical machines (Appendix G), and the live demonstration uses them.

## 16.4 Future Work

Beyond the improvements in Section 15.5, the natural next steps are: making the system long-lived (log compaction and snapshots), making offline work scale (parallel replay, a directory cache for offline discovery), making dissemination adapt to zone size, and evaluating on larger deployments with more client machines and real network variability, where gossip's bounded origin cost should become the better choice.

# 17. Individual Team Contributions

Phase 2 was divided into five workstreams with fixed interfaces between them (Section 12.3). Every member understands and can explain the whole architecture. The subsections below give each member's role and concrete contribution, in both phases where relevant.

## 17.1 Abdallah Afifi (900225283)

**Assigned responsibilities.** Workstream A in both phases. Phase 1: the replication core, coordinator election, recovery and the integration of all workstreams. Phase 2: the cloud side of Phase 2 (the catch-up read, directory checkpoints, the operator commands for discovery), the presence workload and measurements, and the integration, review and completion of the five Phase 2 workstreams into one system.

**Components designed.**

- *Phase 1:* the coordinator-sequenced replicated log with majority commit, versioned commits (I3) and duplicate suppression (I1); coordinator election with pre-vote, epochs and leases; views, rejoin and recovery; fault injection; the timetable runner for the lab without ssh.
- *Phase 2:*
  - the Phase 2 plan and the interfaces between the workstreams;
  - the per-zone change index and the paged catch-up read `ChangesSince` with its never-decreasing `upto` (DL-082);
  - directory checkpoints at fixed log positions and the `rm-ctl directory` and `rm-ctl find` commands (DL-083);
  - the presence workload and its sweep (DL-084, DL-086);
  - in integration and review: the directory's time rules after the two-fast-clocks finding (DL-085); the end-to-end completion of offline operation, including the cache, conflict detection and the reconnection order (DL-087); the redesign of claims on holds with every claim writing its item, task claims and speculative claims (DL-090); the peer layer's review fixes (resend on hello, holding once per process, restart identifiers, the offline gate) and its integration in the load generator (DL-091).

**Components implemented.** `crates/replication`, `crates/proto` (shared types and the Phase 2 additions to them), `crates/node/src/task.rs`; in Phase 2, the change index and `ChangesSince` (`crates/incident/src/state.rs`), checkpoints and the operator commands (`crates/directory`, `crates/ctl`), the presence workload and peer layer in `crates/loadgen` (`presence.rs`, `p2p.rs`, `p2p_demo.rs`, `conflict.rs`), the claims redesign (`crates/incident/src/claims.rs` with Youssef's design), the offline completion (`crates/client/src/offline.rs`, `middleware.rs`, with Sara's design), the peer layer's crate root and fixes (`crates/peer`), and the Docker emulated lab (`experiments/docker`).

**Testing performed.** The three-node end-to-end tests of Phase 2 (`crates/node/tests/phase2_localhost.rs`), the claims model tests with random interleavings and the mutation check (`crates/incident/tests/claims.rs`, with Youssef), the peer regression tests for a short silence and holding per process, the load-generator P2P test against three real nodes (`crates/loadgen/tests/p2p.rs`), and the analysis tests for the presence, P2P, offline and claims analyses. Ran all the Phase 2 sweeps (150 final runs) and the full demonstration in the emulated lab.

**Documentation produced.** Design-log entries DL-082 to DL-087 and DL-090 to DL-092 (and DL-030 to DL-037, DL-052, DL-062, DL-063, DL-065 to DL-070, DL-073 to DL-077 in Phase 1); the Phase 2 plan; `docs/workstream-b-phase2.md`, `workstream-d-phase2.md` and `workstream-e-phase2.md` with their owners; the deployment guide's Phase 2 steps; and in this report Sections 1–3, 4.1, 4.2.3, 4.2.4, 4.4, 5, 8.5–8.7, 9.3, 9.4, 9.7, the cloud parts of 10, 11.2–11.6, 12.3–12.5, 14 (with Sara's text in 14.1, 14.2, 14.5, 14.6, 14.9 and 14.10), 15 (except 15.3), 16, 18 and 19, and the editing and assembly of the whole report.

**Specific deliverables.** Phase 1: the replication core and the integrated `rm-node`. Phase 2: pull requests #5 (claims, integrated and measured), #6 (the peer crate root), #7 (the peer layer integrated, demo step 7, P2P and integrated sweeps), #8 (a test port fix for continuous integration) and #9 (the final measurements and the demo run), and the analysis scripts `presence.py`, `phase2_p2p.py`, `phase2_offline.py` and `phase2_claims.py`.

## 17.2 Sara Faheem (900231240)

**Assigned responsibilities.** Workstream E in both phases. Phase 1: the client side and the measurement pipeline. Phase 2: offline operation and synchronization on the client.

**Components designed.**

- *Phase 1:* the client middleware (request multicast to the three cloud nodes, request identifiers with incarnation numbers, RTT measurement, adaptive timeouts with exponential backoff and jitter, acknowledgment tracking, latency histograms); the open-loop and closed-loop workload generator; the experiment runner and the measurement methodology.
- *Phase 2:* the best-effort offline policy; the offline switch on the middleware; the local outbox that keeps every queued write under its original request identifier; version vectors for offline copies (plan decision 10); the reconnection interface between the middleware and the offline layer; the measures of reconciliation (delay, replayed, fetched, obsolete, unsendable and stranded writes, conflicts by type).

**Components implemented.**

- *Phase 1:* `crates/client` (middleware, network, event log, histograms), `crates/loadgen` (frontend, workers, workload), `experiments/run_sweep.py` and the analysis pipeline (`analysis/analyze.py`).
- *Phase 2:* the first version of `crates/client/src/offline.rs` (offline switch, outbox, version vectors) and of the reconnect path in `crates/client/src/middleware.rs`; the offline events in `crates/proto/src/event.rs`; offline episodes in the load generator; the offline sweep (`experiments/sweeps/offline.toml`) and the first offline analysis (`analysis/phase2_offline.py`). These were completed end to end in integration (the cache fed by the catch-up read, conflict detection and the final reconnection order, DL-087).

**Testing performed.** *Phase 1:* the middleware and analysis tests. *Phase 2:* tests of the outbox and offline replay, a three-node offline test in `crates/node/tests/runtime_localhost.rs`, and the tests of the offline analysis on synthetic logs (`analysis/test_phase2_offline.py`).

**Documentation produced.** Design-log entries DL-018, DL-039 to DL-045, DL-048, DL-049 and DL-051 (Phase 1); `docs/workstream-e-phase2.md` (Phase 2). Phase 2 report: Sections 4.2.5, 4.3, 8.1–8.4, 9.1, 9.2, 12.1, 12.2, 13.1–13.3, the offline parts of 14 (objectives, setup, reconciliation delay, pending-update outcomes, raw data and limitations) and 15.3.

**Specific deliverables.** Phase 1: commit `1989da5` (client middleware, load generator, analysis, experiment runner). Phase 2: commit `0a8d1b4` (offline outbox, version vectors, reconnect interface, offline sweep and analysis), merged into main by the integration lead and completed in DL-087.

## 17.3 Joudy El Gayar (900222142)

**Assigned responsibilities.** Workstream C in both phases. Phase 1: executor selection (MWBE), the load metrics, the baseline policies and the load knob. Phase 2: discovery and presence.

**Components designed.**

- *Phase 1:*
  - the MWBE load score: queue, CPU, service time and client RTT, with capped terms, integer arithmetic, quantization and a hash tie-break;
  - claim keys and the resolution of competing claims;
  - the five baseline policies behind one switch;
  - the CPU-burner load knob.
- *Phase 2:*
  - the presence record and the four presence operations;
  - the log-applied directory rules for the six spec cases;
  - per-user ordering marks for duplicates and late requests;
  - the zone, capability and expiry indexes, and capped queries;
  - the client-side agent and discovery cache.

**Components implemented.**

- *Phase 1:* `crates/selection` (`score.rs`, `rankers.rs`, `selector.rs`, `knob.rs`).
- *Phase 2:*
  - `crates/proto/src/presence.rs`, with the presence configuration and event kinds;
  - `crates/directory` (`table.rs`, `node.rs`, `agent.rs`);
  - `crates/client/src/presence.rs`;
  - the wiring of the directory into `rm-node`.

**Testing performed.**

- *Phase 1:* unit tests for the score, every policy, the request table, claim timeouts, competing claims and takeover, plus a three-node simulation that checks all nodes agree on one executor per request.
- *Phase 2:* `crates/directory/tests/cases.rs` (the six spec cases, agreement across replicas, a silenced node converging, 5,000 users) and `tests/agent.rs` (registration timing and the discovery cache). The wrong-clock and checkpoint tests (`clocks.rs`, `checkpoints.rs`) were added by Abdallah in review.

**Documentation produced.**

- Design-log entries: DL-038 (Phase 1), DL-078 to DL-081 (Phase 2; amended in review by DL-085).
- Phase 1 report Sections 3 (election survey and rationale) and 4 (load balancing).
- Phase 2 report Sections 4.2.2 and 6.

**Specific deliverables.**

- Phase 1: commit `6611f2e` on branch `selection`.
- Phase 2: commits `9a34bca` to `8590f69` on branch `phase2-directory`, merged into main as PR #4 by the integration lead, with review fixes recorded in DL-085.

## 17.4 Hanna Mostafa (900222857)

**Assigned responsibilities.** Workstream B in both phases. Phase 1: the node runtime, its transport and failure detection. Phase 2: the peer-to-peer layer, its transport, failure detection, bounded dissemination and pending updates.

**Components designed.**

- *Phase 1:* the one-port connection scheme with two TCP connections per pair of nodes; application-level acknowledgment, retransmission with backoff and duplicate suppression on every link; the silence switch used for fault injection; the heartbeat thread, the φ-accrual failure detector and round-trip measurement from heartbeat echoes.
- *Phase 2:* one peer endpoint per client process; numbered, cumulatively acknowledged peer streams with retransmission; per-link peer failure detection and probing with backoff; zone subscriptions from hellos, subscribes and discovery answers; bounded gossip (fan-out f, hop limit h) and direct fan-out behind one switch; the seen set with its staleness rule; the pending store with its retention, expiry, obsolescence and destination limits; item versions with version vectors; the peer messages and the `[p2p]` configuration.

**Components implemented.**

- *Phase 1:* `crates/node/src/runtime.rs`, `net.rs`, `link.rs`, `heartbeat.rs`, `fd.rs`, and `crates/ctl` (`rm-ctl`).
- *Phase 2:* `crates/peer` (`node.rs`, `link.rs`, `dissem.rs`, `seen.rs`, `pending.rs`, `version.rs`, `discovery.rs`, `stats.rs`) and the bench `rm-peer-bench`; the peer message types in `crates/proto/src/peer.rs`; the `[p2p]` configuration and the peer event kinds.

**Testing performed.** The peer layer's unit tests (links, seen set, dissemination rules, pending store, versions) and its tests over real sockets (`tests/transport.rs`, `tests/dissemination.rs`, `tests/pending.rs`) and against three real cloud nodes (`tests/cloud.rs`); the loopback sweep with `rm-peer-bench` (up to 64 processes, direct against gossip at several f and h, 3 seeds).

**Documentation produced.** Design-log entries DL-053 to DL-055 and DL-064 (Phase 1) and DL-088 (Phase 2); Phase 2 report Sections 7, 10 and 11.1 (peer layer).

**Specific deliverables.** Phase 1: the node runtime and transport. Phase 2: the peer crate, messages, configuration and bench, merged into main and integrated through PRs #6 and #7, with review fixes recorded in DL-091.

## 17.5 Youssef Badawy (900214672)

**Assigned responsibilities.** Workstream D in both phases: in Phase 1, the incident service (data model, planner, campus graph, Hungarian solver, worker pool); in Phase 2, leases and reservations, task claims, and the conflict (reconciling) policy.

**Components designed.** Phase 1: the incident/resource/assignment data model, the campus zone graph with Dijkstra, the priority function (severity + age), the `pair_cost` function (distance + capability + availability), the Hungarian assignment solver with a "nobody" column, and the planning worker pool (bounded queue, backpressure, load metrics). Phase 2: the `Lease` type, five claim operations (`ClaimResource`, `ClaimTask`, `RenewLease`, `ReleaseLease`, `ResolveReconciling`), the first-committed-wins online policy, and the `reconciling_with` speculative-claim policy, recorded in DL-089 (drafted as DL-078 on the branch).

**Components implemented.** `crates/incident/src/planner.rs`, `hungarian.rs`, `state.rs`, `graph.rs`, `lib.rs`; `crates/incident/src/claims.rs` (Phase 2); `crates/node/src/workers.rs` (worker pool). Also contributed two bug fixes to shared code found during Phase 1 testing: versioned incident IDs on the coordinator (DL-057), and executor reply from the committed log entry rather than its local copy (DL-061).

**Testing performed.** `crates/incident/tests/planner.rs` (planner determinism, severity/age ordering, Hungarian vs brute force, resource version checks); `crates/incident/tests/claims.rs` (every ordering of two claims: both online, one delayed, one offline, both offline; owner-resolves-reconciling; renew/release only by the holder). During integration, contributed to the three-node failure-scenario tests with the real planner.

**Documentation produced.** Design-log entries DL-057 and DL-061 (Phase 1 bug fixes), DL-089 (Phase 2 D design, drafted as DL-078 on the branch and renumbered at integration), DL-090 (integration review). Report Sections: 4.2.1 Incident Processing and Coordination Service, 9.5 Lease and Reservation Management, 9.6 Conflict Detection and Reconciliation (Phase 2 D parts).

**Specific deliverables.** Phase 1 commit `85a1b2c` (incident crate upload); Phase 2 commit `0dc61ed` on branch `phase2-d-leases` (leases, claims, reconciling, 8 ordering-matrix tests), merged into main as PR #5 by the integration lead with DL-089 and DL-090 follow-ups.

## 17.6 Use of AI Tools

We used AI tools (Claude) to help with code reviews and with writing and running tests. They were used as an assistant to the team's own work: every design decision, the implementation and the analysis are the team's, recorded in the design log, and every finding from an AI-assisted review was checked against the code and the tests before it was acted on.

# 18. References

References are numbered in IEEE style. Design-log entries (DL-nnn) refer to `docs/design-log.md` in the project repository.

**Academic papers and algorithm references**

[1] H. Garcia-Molina, "Elections in a distributed computing system," *IEEE Transactions on Computers*, vol. C-31, no. 1, pp. 48–59, 1982.

[2] E. Chang and R. Roberts, "An improved algorithm for decentralized extrema-finding in circular configurations of processes," *Communications of the ACM*, vol. 22, no. 5, pp. 281–283, 1979.

[3] D. Ongaro and J. Ousterhout, "In search of an understandable consensus algorithm," in *Proc. USENIX Annual Technical Conference*, 2014, pp. 305–319.

[4] L. Lamport, "The part-time parliament," *ACM Transactions on Computer Systems*, vol. 16, no. 2, pp. 133–169, 1998.

[5] B. M. Oki and B. H. Liskov, "Viewstamped replication: A new primary copy method to support highly-available distributed systems," in *Proc. 7th ACM Symposium on Principles of Distributed Computing*, 1988, pp. 8–17.

[6] C. Gray and D. Cheriton, "Leases: An efficient fault-tolerant mechanism for distributed file cache consistency," in *Proc. 12th ACM Symposium on Operating Systems Principles*, 1989, pp. 202–210.

[7] N. Hayashibara, X. Défago, R. Yared, and T. Katayama, "The φ accrual failure detector," in *Proc. 23rd IEEE Symposium on Reliable Distributed Systems*, 2004, pp. 66–78.

[8] T. D. Chandra and S. Toueg, "Unreliable failure detectors for reliable distributed systems," *Journal of the ACM*, vol. 43, no. 2, pp. 225–267, 1996.

[9] L. Lamport, "Time, clocks, and the ordering of events in a distributed system," *Communications of the ACM*, vol. 21, no. 7, pp. 558–565, 1978.

[10] D. S. Parker et al., "Detection of mutual inconsistency in distributed systems," *IEEE Transactions on Software Engineering*, vol. SE-9, no. 3, pp. 240–247, 1983.

[11] A. Demers et al., "Epidemic algorithms for replicated database maintenance," in *Proc. 6th ACM Symposium on Principles of Distributed Computing*, 1987, pp. 1–12.

[12] D. B. Terry et al., "Managing update conflicts in Bayou, a weakly connected replicated storage system," in *Proc. 15th ACM Symposium on Operating Systems Principles*, 1995, pp. 172–182.

[13] J. J. Kistler and M. Satyanarayanan, "Disconnected operation in the Coda file system," *ACM Transactions on Computer Systems*, vol. 10, no. 1, pp. 3–25, 1992.

[14] M. Mitzenmacher, "The power of two choices in randomized load balancing," *IEEE Transactions on Parallel and Distributed Systems*, vol. 12, no. 10, pp. 1094–1104, 2001.

[15] R. Jain, D.-M. Chiu, and W. Hawe, "A quantitative measure of fairness and discrimination for resource allocation in shared computer systems," DEC Research Report TR-301, 1984.

[16] H. W. Kuhn, "The Hungarian method for the assignment problem," *Naval Research Logistics Quarterly*, vol. 2, no. 1–2, pp. 83–97, 1955.

[17] E. W. Dijkstra, "A note on two problems in connexion with graphs," *Numerische Mathematik*, vol. 1, pp. 269–271, 1959.

[18] A. S. Tanenbaum and M. van Steen, *Distributed Systems*, 4th ed. distributed-systems.net, 2023.

**Technical, library and framework documentation**

[19] The Rust Project, *The Rust Programming Language* and *The Cargo Book*. [Online]. Available: https://doc.rust-lang.org

[20] Tokio contributors, *Tokio: an asynchronous runtime for Rust*. [Online]. Available: https://tokio.rs

[21] Serde contributors, *Serde: serialization framework for Rust*. [Online]. Available: https://serde.rs

[22] J. Munns et al., *postcard: a no_std and serde compatible message library*. [Online]. Available: https://docs.rs/postcard

[23] *clap*, *toml* and *sysinfo* crate documentation. [Online]. Available: https://docs.rs

[24] Docker Inc., *Docker documentation*. [Online]. Available: https://docs.docker.com

[25] Linux man-pages project, *tc-netem(8): Network Emulator*. [Online]. Available: https://man7.org/linux/man-pages/man8/tc-netem.8.html

[26] NumPy, SciPy, pandas and Matplotlib documentation. [Online]. Available: https://numpy.org, https://scipy.org, https://pandas.pydata.org, https://matplotlib.org

**Other sources**

[27] CSCE 4411, *RescueMesh: A Cloud-P2P Environment for Smart-Campus Emergency Response and Resource Coordination*, term project description, Fall 2026 (cited as "spec" with its page numbers).

[28] Group 104, *Distributed Election Algorithms Survey* (Phase 0), version 2, and its errata (`docs/phase0/`).

[29] Group 104, *RescueMesh Phase 1 Report*, November 2026.

[30] Group 104, *RescueMesh design log*, *Phase 2 plan* and *protocol specification*, `docs/design-log.md`, `docs/phase2-plan.md`, `docs/protocol-v2.md`, in the project repository: https://github.com/Abdallah-Afifi/RescueMesh

**Where the references are used.** Election algorithms and their comparison (Section 5): [1]–[5], [8], [18], [28]. Coordinator leases and claim leases: [6]. The failure detector: [7], [8]. Log order and versions: [3], [9], [10]. Bounded gossip and pending updates: [11]. Offline operation and reconciliation: [12], [13]. Load-balancing baselines and fairness: [14], [15]. The planner: [16], [17]. Implementation and experiments: [19]–[26].

# 19. Appendices

## Appendix A – Architecture and Design Diagrams

The architecture and design diagrams are in the body of the report:

- Figure 4.1: high-level architecture (Section 4.1);
- Figure 4.2: component interaction for one committed write (Section 4.4);
- Figure 4.3: deployment and process/node model (Section 4.4);
- Figure 6.1: registration, discovery and direct contact (Section 6.5);
- Figure 7.1: tasks of one peer node (Section 7.1);
- Figure 8.1: offline-to-online workflow (Section 8.6).

The figures are in the repository under `docs/phase2/figs/`, and the diagrams' source, with the script that builds this report, under `docs/phase2/build/`.

## Appendix B – Protocol and Message Format Specifications

The complete protocol specification is `docs/protocol-v2.md` in the repository: framing, connection handshake, every cloud message and its fields, timeouts and retries, and (§14) the Phase 2 additions. The peer protocol is specified in Section 10 (Tables 10.2–10.5) and in `crates/proto/src/peer.rs`; the Phase 2 additions to the cloud protocol in Table 10.1. The message types are Rust types serialized with postcard, so the code is the authoritative definition: `crates/proto/src/domain.rs` (operations, queries, results), `presence.rs` (presence), `peer.rs` (peer frames and messages) and `msg.rs` (envelopes and `PROTOCOL_VERSION`).

## Appendix C – Important Configuration Files

`config/lab.toml` configures the university lab (`config/cluster.example.toml` is the template for a local `cluster.toml`); `config/docker.toml` the emulated lab; `config/local.toml` one machine. The Phase 2 sections and their defaults (`crates/proto/src/config.rs`):

```
[presence]
lease_ms   = 30000      # a registration lasts 30 s
refresh_ms = 10000      # refreshed every 10 s
# writes are timed by the lower median of recent writers (DL-085);
# prunes at every 1,024 log positions, 60 s after expiry

[p2p]
strategy  = "gossip"    # or "direct"
fanout    = 3           # f
hops      = 3           # h
seen_ttl_ms = 60000
seen_max    = 200000
retention   = 32        # R: updates held per addressee
pending_max_destinations = 4096
pending_max_ms   = 120000
retransmit_ms    = 200
ack_delay_ms     = 20
max_retries      = 5
peer_timeout_ms  = 3000
reconnect_min_ms = 500
reconnect_max_ms = 5000
connect_timeout_ms   = 1000
discovery_refresh_ms = 2000
```

Sweep definitions are in `experiments/sweeps/` (`presence.toml`, `offline.toml`, `conflict.toml`, `p2p.toml`, `integrated.toml`); each lists its configurations, seeds, timing, load and the analysis commands in its header.

## Appendix D – Additional Test Cases and Logs

The test suites are listed in Section 13 (Tables 13.1–13.4). The full transcript of the final demonstration run, all nine steps against the emulated lab, is committed as `results/summary/demo/phase2-demo-lab.log`. An excerpt from step 7:

```
[  0.0 s] A 1.920.1 and B 1.921.1 register in the directory, zone 5
[  1.0 s] A asks the directory who is in zone 5: 50 users, B among them
[  1.0 s] A publishes 20 incident summaries with a 2 KB photo each; B receives 20
          directly from A's process, median 1 ms after they were sent
[  1.0 s] A offers a medic (2 units); B receives the resource offer directly
[  1.0 s] B acknowledges the first one; A receives "on my way" from 1.921.1
[  1.0 s] B's process goes OFFLINE: it sends nothing and drops what arrives
[  4.1 s] A publishes another; B does not acknowledge, so A holds 1 update(s) for B
[  6.1 s] B comes back ONLINE and says hello to its peers
[  6.1 s] B receives the held update from A, 5033 ms after it was published
[  6.1 s] bytes since discovery: 44221 between the peers; 0 from these clients to the cloud
```

And from step 9:

```
[  0.0 s] owner 1.901.1 offers generator 1.901.1/490460b1/3 in zone 4 (2 units free)
[  0.5 s] A 1.900.1 has it in its cache at version 27266
[  0.5 s] A's link goes DOWN
[  0.5 s] A claims 1 unit offline: queued as speculative claim, labelled as such
[  0.5 s] B 1.901.2 claims 2 unit(s) online: GRANTED
[  0.6 s] C 1.901.3 claims 1 unit online: REFUSED (units not available)
[  5.6 s] A's link comes back UP: catch up, replay the outbox, catch up again
[  5.6 s] A reconciled in 18 ms: 1 replayed, 1 claim(s) moved into Reconciling, 0 refused
[  7.6 s] the owner resolves for the earlier claim, B's; it was in Reconciling for 2022 ms
```

## Appendix E – Raw Experimental Data

Raw runs are kept outside the repository because of their size (about 19 GB for the 150 final runs). Each run directory `results/raw/<sweep>/<run>/` holds `meta.json`, `config.toml`, one JSON-lines event log per node and per client process, and one summary per client process (Section 14.9). Every event has the run identifier, machine, process, a wall-clock and a monotonic timestamp, its kind, and kind-specific fields (for example the request identifier, the phase, the outcome, the latency). The committed summaries under `results/summary/` include per-run CSV files with every measure for every run, from which every table in Section 14 is computed:

| Summary | Sweep | Contents |
|---|---|---|
| `presence/`, `presence-phase1/` | Presence | `presence.md`, `presence-runs.csv`, `presence-latency.png`; failover, elections, fairness and machine tables |
| `p2p-lab/` | P2P | `p2p.md`, `p2p-runs.csv`, `p2p.png` |
| `offline/` | Offline | `offline.md`, `offline-runs.csv`, `offline-delay.png` |
| `conflict/` | Conflict | `conflict.md`, `conflict-runs.csv`, `conflict.png` |
| `integrated/`, `integrated-directory/`, `integrated-p2p/`, `integrated-offline/`, `integrated-claims/` | Integrated | each analysis applied to the integrated runs |
| `p2p/` | Loopback (`rm-peer-bench`) | the loopback sweep of DL-088 |
| `demo/` | Demo | `phase2-demo-lab.log` |

Table: Table E.1. Committed summaries.

## Appendix F – Additional Graphs and Results

Figures 14.1–14.5 in Section 14 are the main graphs. Further figures are committed with the summaries: per-run resource plots (CPU, memory, queue length per node) and failure timelines for every run with a silence (`results/summary/presence-phase1/figures/`, `results/summary/integrated/figures/`), the load curves of the integrated runs, and the loopback P2P plots (`results/summary/p2p/`). The summaries' Markdown files give every measure with its 95% interval.

## Appendix G – Execution Instructions and Commands

```
# Build and test
cargo build --release
cargo test --workspace
python3 -m pytest analysis experiments

# Run three nodes and the demo on one machine
experiments/demo.sh --local

# The six lab machines (machines file and cluster config), all nine steps
experiments/demo.sh --pause

# The emulated lab (Docker): build, start, run a sweep, analyse
experiments/docker/lab.sh build
CLOUD_CPUS=3 CLIENT_CPUS=3 experiments/docker/lab.sh up
experiments/docker/lab.sh ctl python3 experiments/run_sweep.py \
    experiments/sweeps/p2p.toml --machines experiments/machines.docker.toml \
    --base-config config/docker.toml --out results/raw/p2p
python3 analysis/phase2_p2p.py results/raw/p2p --out results/summary/p2p-lab

# The other analyses
python3 analysis/presence.py        results/raw/presence  --out results/summary/presence
python3 analysis/analyze.py         results/raw/presence  --out results/summary/presence-phase1
python3 analysis/phase2_offline.py  results/raw/offline   --out results/summary/offline
python3 analysis/phase2_claims.py   results/raw/conflict  --out results/summary/conflict
python3 analysis/analyze.py         results/raw/integrated --out results/summary/integrated

# Operator commands against a running cluster
rm-ctl --config config/lab.toml status
rm-ctl --config config/lab.toml silence coordinator --duration-ms 15000
rm-ctl --config config/lab.toml directory
rm-ctl --config config/lab.toml find --zone 3 --capability medic
```

The deployment guide (`docs/deployment.md`) gives the full procedure for the six lab machines, including the timetable runner for machines without ssh (`experiments/lab_run.py`).

## Appendix H – Repository Structure and Relevant Implementation Files

The repository is https://github.com/Abdallah-Afifi/RescueMesh; the submitted version is the `main` branch at the tag `phase2`. Its structure is given in Table 11.2 and the major components with their files in Table 11.3. The files most relevant to Phase 2:

| Area | Files |
|---|---|
| Presence and discovery | `crates/proto/src/presence.rs`, `crates/directory/src/{table,node,agent}.rs`, `crates/client/src/presence.rs` |
| Catch-up and checkpoints | `crates/incident/src/state.rs` (change index, `ChangesSince`), `crates/directory/src/node.rs` (checkpoints), `crates/ctl/src/main.rs` |
| Peer layer | `crates/proto/src/peer.rs`, `crates/peer/src/{node,link,dissem,seen,pending,version,discovery}.rs` |
| Offline operation | `crates/client/src/offline.rs`, `crates/client/src/middleware.rs` (`reconnect`) |
| Leases and conflicts | `crates/incident/src/claims.rs`, `crates/incident/src/state.rs`, `crates/replication/src/core.rs` (`versioned_ids`) |
| Workloads and demo | `crates/loadgen/src/{worker,workload,presence,p2p,p2p_demo,conflict}.rs`, `experiments/demo.sh` |
| Tests | `crates/*/tests/`, `analysis/test_*.py` |
| Experiments and analysis | `experiments/sweeps/*.toml`, `experiments/run_sweep.py`, `experiments/docker/`, `analysis/*.py` |
| Documentation | `docs/design-log.md`, `docs/phase2-plan.md`, `docs/protocol-v2.md`, `docs/deployment.md`, `docs/workstream-*-phase2.md` |

Table: Table H.1. Phase 2 implementation files.
