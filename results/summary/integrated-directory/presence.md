# Presence: cost, convergence and agreement (workstream A, DL-086)

Means over seeds with 95% Student-t intervals. Latencies are client-measured, in the
measured window. Convergence: first to last node applying a committed presence entry.

| series | users | seeds | incident p50 (ms) | incident p99 (ms) | presence writes/s | presence write p50 (ms) | presence write p99 (ms) | convergence p50 (ms) | convergence p99 (ms) | discovery p50 (ms) | discovery p99 (ms) | log entries/s | node RSS max (MB) | node RSS growth (MB/min) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 5 | 13.0 ± 0.2 | 38.4 ± 12.4 | 59.9 ± 1.5 | 11.6 ± 0.1 | 25.8 ± 4.3 | 5.8 ± 0.3 | 9472.8 ± 100.5 | 3.1 ± 0.0 | 4.1 ± 0.0 | 252.6 ± 5.4 | 80.7 ± 16.0 | 49.9 ± 19.8 |
| Phase 2 workload, coordinator silenced | 500 | 5 | 12.4 ± 0.1 | 40.7 ± 6.6 | 58.3 ± 1.9 | 11.0 ± 0.1 | 24.9 ± 2.1 | 3.9 ± 0.2 | 9548.5 ± 124.4 | 3.1 ± 0.0 | 4.0 ± 0.0 | 535.4 ± 10.8 | 114.8 ± 29.3 | 81.8 ± 36.0 |
| Phase 2 workload, coordinator silenced | 1000 | 5 | 12.5 ± 0.1 | 49.1 ± 3.0 | 52.8 ± 4.9 | 11.0 ± 0.1 | 33.6 ± 26.7 | 3.1 ± 0.1 | 9538.6 ± 71.1 | 3.1 ± 0.0 | 4.1 ± 0.1 | 988.2 ± 22.3 | 151.9 ± 3.5 | 113.4 ± 4.3 |

| series | users | incident replies | presence replies | entries on all three nodes | missing on a node | outcome mismatches | ignored writes | max convergence (ms) | committed during silences |
|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | 200 | 23187 | 14975 | 22649 | 0 | 0 | 0 | 9752 | 3028 |
| Phase 2 workload, coordinator silenced | 500 | 56101 | 14565 | 22049 | 0 | 0 | 0 | 9801 | 2997 |
| Phase 2 workload, coordinator silenced | 1000 | 101764 | 13192 | 20258 | 0 | 0 | 0 | 9839 | 2666 |
