# The demo UI

A web page for the live demonstration: the three nodes, what the cluster does,
and one tab per required scenario, each with the buttons that run it. It is a
window on the system, not part of it: it reads the nodes with `rm-ctl status`
(every 0.5 s, every 0.1 s while a node is silenced or catching up), sends the
same commands as `experiments/demo.sh` (`rm-ctl`, `rm-loadgen`,
`demo_helper.py`), and shows what they report. Python 3.11+ standard library
and plain HTML/JS: no packages, no internet. `experiments/demo.sh` stays the
terminal fallback.

## Running it

Build the binaries first (`cargo build --release`), then on the presenting computer:

| Where | Command | Then open |
|---|---|---|
| One machine (rehearsal) | `python3 experiments/ui/server.py --local` | http://127.0.0.1:8088, press **Start cluster** |
| Six machines with ssh | `python3 experiments/ui/server.py --machines experiments/machines.toml --base-config config/cluster.toml --host 0.0.0.0` | http://<this host>:8088, **Start cluster** |
| The university lab (no ssh) | start the roles with `lab_run.py demo` on each machine (`docs/deployment.md` §10), then `python3 experiments/ui/server.py --attach --config config/lab.toml --host 0.0.0.0` | http://<this host>:8088 |
| The emulated lab | `experiments/docker/lab.sh ctl python3 experiments/ui/server.py --machines experiments/machines.docker.toml --base-config config/docker.toml --host 0.0.0.0` | http://localhost:8088 (the controller publishes it), **Start cluster** |

The interactive steps (the burst, the users in the directory, the P2P exchange,
the offline client, the conflicting claim) run on the presenting computer as
client machine 9 (`--ui-machine`), so it must reach the nodes (`nc -vz <cloud
ip> 7000`) and have the release binaries. In attach mode the nodes and the base
load are started on the lab machines, so **Start cluster** and the automatic
injection buttons are hidden; the page says what to restart instead.

## Runbook for the demo

| Tab | Scenario | Click | What to point at |
|---|---|---|---|
| 1–5 Cloud | 1 Normal operation | (base load running) **Burst +600 req/s for 10 s** | the three bars and the chart: work spread by MWBE, each request elected separately |
| | 2 Load imbalance | **Burner on** (node 2; threads ≈ the machine's cores), wait 10 s, **off** | node 2's CPU gauge rises, its share falls to ~0, and returns after |
| | 3 Server failure | **Silence** the coordinator, 15 s | red card, "suspects", the 👑 moves, "New view"; the other two keep the work |
| | 4 Server recovery | wait for the silence to end | yellow **SYNCING** card, then "ACTIVE … caught up N log entries … ms after waking" |
| | 5 Automatic injection | **Restart with auto-injection** (lab: restart cloud roles with `--auto-inject`) | silences picked by the cloud itself; then **Restart without** |
| 6 Discovery | 6 Peer discovery | **Register 1,000 users**, wait ~12 s, **Ask** (zone, capability), **Compare hashes** | three identical answers at the same log position; three identical hashes |
| 7 Direct P2P | 7 Direct P2P exchange | **Run the exchange** | dots go A→B directly; "bytes through the cloud: 0"; B offline, A holds, delivers on return |
| 8 Offline | 8 Offline peer | **Disconnect a client** (15 s) | OFFLINE, the outbox and cache counters; then the five reconciliation steps with their counts |
| 9 Conflict | 9 Conflicting claim | **Run the conflicting claim** | B granted, C refused (first committed wins); A's speculative claim → **RECONCILING** with both claimants; the owner resolves |
| ★ Results | Scale/stress | — | the 150-run sweep results and figures (report Section 14) |

Every command's output is under **Command output** / **Narration** on each tab.
If anything misbehaves, `experiments/demo.sh` runs the same scenarios in a terminal.

## How the animated tabs get their data

`rm-loadgen p2p-demo` and `rm-loadgen conflict` print, when `RM_UI_EVENTS` is
set, one `@ui {json}` line per narrated moment besides their usual narration
(`loadgen::ui_event`); the server turns those into events for the page. The
offline tab reads the offline client's own event log (`offline_start`,
`offline_queued`, `offline_read`, `offline_end`, `conflict`, `reconciled`). The
cloud tab derives everything from the nodes' status (role, status, view,
epoch, commit, plans, queue, CPU, load knob, suspicions).
