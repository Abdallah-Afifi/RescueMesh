# Offline operation: reconciliation (workstream E, DL-087)

Means over seeds with 95% Student-t intervals. Delay: from the link coming back
to online again (catch-up, replay of the outbox, catch-up).

| series | x | seeds | offline (ms) | reconciliation delay p50 (ms) | delay p95 (ms) | replayed / episode | fetched / episode | pages / episode |
|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 5 | 10000.7 ± 0.3 | 2253.6 ± 290.7 | 2577.4 ± 236.1 | 177.6 ± 34.7 | 3306.0 ± 507.6 | 4.1 ± 0.3 |
| Phase 2 workload, coordinator silenced | 500 | 5 | 10000.5 ± 0.4 | 7408.3 ± 1596.3 | 7867.6 ± 1172.2 | 600.2 ± 178.3 | 10581.6 ± 2761.2 | 11.5 ± 3.0 |
| Phase 2 workload, coordinator silenced | 1000 | 3 | 10000.8 ± 1.0 | 24728.0 ± 23003.5 | 34709.9 ± 12083.5 | 2213.8 ± 1266.1 | 36600.7 ± 18978.9 | 37.4 ± 18.9 |

| series | x | episodes | reconciled | unreconciled | queued | stranded | obsolete_dropped | unsendable | concurrent_updates | refused_on_replay | offline_reads | offline_reads_cached |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 16 | 16 | 0 | 2804 | 0 | 0 | 0 | 20 | 20 | 335 | 97 |
| Phase 2 workload, coordinator silenced | 500 | 14 | 14 | 0 | 8290 | 0 | 0 | 0 | 73 | 76 | 497 | 266 |
| Phase 2 workload, coordinator silenced | 1000 | 6 | 6 | 0 | 12358 | 0 | 0 | 0 | 49 | 70 | 349 | 249 |
