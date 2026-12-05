# Offline operation: reconciliation (workstream E, DL-087)

Means over seeds with 95% Student-t intervals. Delay: from the link coming back
to online again (catch-up, replay of the outbox, catch-up).

| series | x | seeds | offline (ms) | reconciliation delay p50 (ms) | delay p95 (ms) | replayed / episode | fetched / episode | pages / episode |
|---|---|---|---|---|---|---|---|---|
| offline duration, 400 ops/s | 5 | 5 | 5000.9 ± 0.2 | 3078.8 ± 211.7 | 3676.7 ± 180.7 | 234.9 ± 25.9 | 5610.7 ± 404.9 | 6.7 ± 0.4 |
| offline duration, 400 ops/s | 10 | 5 | 10000.9 ± 0.3 | 6211.7 ± 319.0 | 7092.0 ± 259.7 | 457.9 ± 24.1 | 10211.0 ± 456.4 | 11.2 ± 0.5 |
| offline duration, 400 ops/s | 20 | 5 | 20001.1 ± 0.4 | 9101.8 ± 2282.3 | 13480.2 ± 305.8 | 712.4 ± 60.8 | 16248.2 ± 1789.6 | 17.3 ± 1.8 |
| update rate, 10 s offline | 200 | 5 | 10001.1 ± 0.3 | 2625.5 ± 141.4 | 3086.3 ± 130.9 | 184.7 ± 15.9 | 4334.8 ± 320.6 | 5.5 ± 0.3 |
| update rate, 10 s offline | 400 | 5 | 10001.0 ± 0.6 | 6187.8 ± 246.3 | 7080.9 ± 135.1 | 457.6 ± 23.3 | 10204.6 ± 425.4 | 11.3 ± 0.4 |
| update rate, 10 s offline | 800 | 5 | 10000.7 ± 0.2 | 18956.9 ± 7330.6 | 32118.0 ± 5057.0 | 1526.4 ± 199.6 | 32862.7 ± 3558.0 | 33.9 ± 3.5 |

| series | x | episodes | reconciled | unreconciled | queued | stranded | obsolete_dropped | unsendable | concurrent_updates | refused_on_replay | offline_reads | offline_reads_cached |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| offline duration, 400 ops/s | 5 | 129 | 129 | 0 | 30075 | 0 | 0 | 0 | 295 | 12 | 994 | 977 |
| offline duration, 400 ops/s | 10 | 100 | 100 | 0 | 45705 | 0 | 0 | 0 | 615 | 14 | 1444 | 1404 |
| offline duration, 400 ops/s | 20 | 70 | 70 | 0 | 49394 | 0 | 0 | 0 | 1035 | 13 | 1912 | 1852 |
| update rate, 10 s offline | 200 | 107 | 107 | 0 | 19818 | 0 | 0 | 0 | 278 | 0 | 805 | 788 |
| update rate, 10 s offline | 400 | 100 | 100 | 0 | 45692 | 0 | 0 | 0 | 608 | 21 | 1445 | 1409 |
| update rate, 10 s offline | 800 | 61 | 61 | 0 | 93111 | 0 | 0 | 0 | 837 | 263 | 1825 | 1771 |
