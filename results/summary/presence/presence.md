# Presence: cost, convergence and agreement (workstream A, DL-086)

Means over seeds with 95% Student-t intervals. Latencies are client-measured, in the
measured window. Convergence: first to last node applying a committed presence entry.

| series | users | seeds | incident p50 (ms) | incident p99 (ms) | presence writes/s | presence write p50 (ms) | presence write p99 (ms) | convergence p50 (ms) | convergence p99 (ms) | discovery p50 (ms) | discovery p99 (ms) | log entries/s | node RSS max (MB) | node RSS growth (MB/min) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| presence | 0 | 5 | 13.4 ± 0.0 | 31.9 ± 1.2 | 0.0 ± 0.0 | - | - | - | - | - | - | - | 65.4 ± 1.4 | 43.0 ± 1.5 |
| presence | 1500 | 5 | 12.6 ± 0.1 | 29.4 ± 1.9 | 162.3 ± 0.7 | 11.2 ± 0.1 | 23.1 ± 0.1 | 3.3 ± 0.0 | 10.1 ± 0.3 | 3.1 ± 0.0 | 4.0 ± 0.0 | 542.8 ± 4.0 | 68.5 ± 0.5 | 45.5 ± 0.4 |
| presence | 3000 | 5 | 12.4 ± 0.1 | 26.9 ± 1.4 | 323.9 ± 1.1 | 11.1 ± 0.0 | 22.6 ± 0.1 | 3.1 ± 0.0 | 8.9 ± 0.1 | 3.1 ± 0.0 | 4.0 ± 0.0 | 704.1 ± 4.3 | 74.8 ± 1.4 | 50.4 ± 2.3 |
| presence | 6000 | 5 | 12.3 ± 0.1 | 25.3 ± 0.7 | 647.7 ± 2.3 | 11.0 ± 0.0 | 22.6 ± 0.4 | 2.8 ± 0.0 | 6.9 ± 0.1 | 3.1 ± 0.0 | 4.0 ± 0.0 | 1027.4 ± 4.2 | 84.8 ± 0.8 | 57.5 ± 1.3 |
| presence, coordinator silenced | 3000 | 5 | 12.3 ± 0.0 | 45.8 ± 24.8 | 323.9 ± 1.1 | 11.0 ± 0.1 | 26.1 ± 3.8 | 3.7 ± 0.0 | 9625.8 ± 51.5 | 3.2 ± 0.0 | 4.1 ± 0.0 | 704.2 ± 4.2 | 106.3 ± 27.2 | 100.6 ± 41.9 |

| series | users | incident replies | presence replies | entries on all three nodes | missing on a node | outcome mismatches | ignored writes | max convergence (ms) | committed during silences |
|---|---|---|---|---|---|---|---|---|---|
| presence | 0 | 47969 | 0 | 0 | 0 | 0 | 0 | nan | 0 |
| presence | 1500 | 47970 | 32456 | 52700 | 0 | 0 | 0 | 14 | 0 |
| presence | 3000 | 48041 | 64794 | 105314 | 0 | 0 | 0 | 13 | 0 |
| presence | 6000 | 47892 | 129549 | 210697 | 0 | 0 | 0 | 13 | 0 |
| presence, coordinator silenced | 3000 | 48038 | 64788 | 105309 | 0 | 0 | 0 | 9948 | 16125 |
