# Claims and conflicts (workstream D, DL-090)

Means over seeds with 95% Student-t intervals. Time in Reconciling is split by how
the pair ended: the owner's resolution (owners look every 2 s in a cache synced every 2 s, so this is
mostly those periods), a release by the online claimant (who does not know its lease
was paired), or expiry (the later lease ends no later than the earlier).

| series | x | seeds | online refused: item held (share) | online planned again: stale version (share) | speculative granted though changed (share) | speculative into Reconciling (share) | claim latency p50 (ms) | claim latency p95 (ms) | in Reconciling until the owner p50 (ms) | until expiry p50 (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 5 | 0.546 ± 0.027 | 0.012 ± 0.002 | 0.232 ± 0.098 | 0.276 ± 0.051 | 12.8 ± 0.2 | 20.7 ± 0.2 | 2747.9 ± 491.1 | 2946.9 ± 3175.3 |
| Phase 2 workload, coordinator silenced | 500 | 5 | 0.742 ± 0.026 | 0.013 ± 0.002 | 0.075 ± 0.036 | 0.289 ± 0.077 | 12.1 ± 0.0 | 19.8 ± 0.4 | 2709.5 ± 228.0 | 3071.4 ± 701.9 |
| Phase 2 workload, coordinator silenced | 1000 | 5 | 0.837 ± 0.021 | 0.015 ± 0.001 | 0.027 ± 0.024 | 0.255 ± 0.196 | 12.0 ± 0.1 | 19.4 ± 0.3 | 2487.0 ± 612.8 | 4557.7 ± 4821.8 |

Conflicts by type, summed over seeds:

| series | x | online | speculative | online_granted | online_refused_held | online_not_claimable | speculative_auto | speculative_unchanged | speculative_reconciling | speculative_refused_held | speculative_not_claimable | stale_rejections | pairs | pairs_by_owner | pairs_by_release | pairs_by_expiry |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 8467 | 815 | 3075 | 4623 | 769 | 172 | 24 | 220 | 246 | 153 | 110 | 220 | 184 | 12 | 24 |
| Phase 2 workload, coordinator silenced | 500 | 20519 | 2444 | 4198 | 15237 | 1084 | 177 | 59 | 692 | 1102 | 414 | 298 | 692 | 519 | 59 | 114 |
| Phase 2 workload, coordinator silenced | 1000 | 37118 | 6995 | 4563 | 31113 | 1442 | 160 | 385 | 1585 | 4051 | 814 | 659 | 1585 | 1034 | 142 | 409 |
