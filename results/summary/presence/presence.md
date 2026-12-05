# Presence: cost, convergence and agreement (workstream A, DL-086)

Means over seeds with 95% Student-t intervals. Latencies are client-measured, in the
measured window. Convergence: first to last node applying a committed presence entry.

| series | users | seeds | incident p50 (ms) | incident p99 (ms) | presence writes/s | presence write p50 (ms) | presence write p99 (ms) | convergence p50 (ms) | convergence p99 (ms) | discovery p50 (ms) | discovery p99 (ms) | log entries/s | node RSS max (MB) | node RSS growth (MB/min) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| presence | 0 | 5 | 13.3 ± 0.1 | 31.4 ± 2.2 | 0.0 ± 0.0 | - | - | - | - | - | - | - | 77.7 ± 1.4 | 47.6 ± 1.9 |
| presence | 1500 | 5 | 12.6 ± 0.1 | 29.5 ± 1.3 | 162.2 ± 0.7 | 11.2 ± 0.1 | 23.1 ± 0.4 | 3.3 ± 0.0 | 10.4 ± 0.4 | 3.1 ± 0.0 | 4.0 ± 0.1 | 542.7 ± 4.0 | 82.8 ± 0.6 | 52.4 ± 0.6 |
| presence | 3000 | 5 | 12.4 ± 0.1 | 27.3 ± 1.8 | 323.9 ± 1.1 | 11.1 ± 0.1 | 22.4 ± 0.2 | 3.1 ± 0.0 | 8.9 ± 0.2 | 3.1 ± 0.0 | 3.9 ± 0.0 | 704.2 ± 4.2 | 89.9 ± 0.9 | 58.1 ± 1.1 |
| presence | 6000 | 5 | 12.3 ± 0.1 | 25.6 ± 0.9 | 647.7 ± 2.3 | 11.0 ± 0.1 | 22.4 ± 0.1 | 2.8 ± 0.0 | 6.9 ± 0.1 | 3.1 ± 0.0 | 3.9 ± 0.0 | 1027.5 ± 4.2 | 103.5 ± 0.6 | 69.0 ± 0.8 |
| presence, coordinator silenced | 3000 | 5 | 12.3 ± 0.1 | 63.8 ± 47.1 | 323.9 ± 1.1 | 11.0 ± 0.0 | 36.5 ± 18.1 | 3.7 ± 0.1 | 9628.3 ± 68.7 | 3.2 ± 0.0 | 4.0 ± 0.0 | 704.3 ± 4.3 | 106.8 ± 27.3 | 84.7 ± 42.0 |

| series | users | incident replies | presence replies | entries on all three nodes | missing on a node | outcome mismatches | ignored writes | max convergence (ms) | committed during silences |
|---|---|---|---|---|---|---|---|---|---|
| presence | 0 | 47970 | 0 | 0 | 0 | 0 | 0 | nan | 0 |
| presence | 1500 | 47969 | 32455 | 52702 | 0 | 0 | 0 | 17 | 0 |
| presence | 3000 | 48041 | 64790 | 105323 | 0 | 0 | 0 | 15 | 0 |
| presence | 6000 | 47894 | 129541 | 210699 | 0 | 0 | 0 | 13 | 0 |
| presence, coordinator silenced | 3000 | 48041 | 64789 | 105311 | 0 | 0 | 0 | 9870 | 16128 |
