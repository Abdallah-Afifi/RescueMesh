# Offline operation: reconciliation (workstream E, DL-087)

Means over seeds with 95% Student-t intervals. Delay: from the link coming back
to online again (catch-up, replay of the outbox, catch-up).

| series | x | seeds | offline (ms) | reconciliation delay p50 (ms) | delay p95 (ms) | replayed / episode | fetched / episode | pages / episode |
|---|---|---|---|---|---|---|---|---|
| offline duration, 400 ops/s | 5 | 5 | 5000.8 ± 0.3 | 3104.7 ± 264.0 | 3664.2 ± 238.3 | 232.6 ± 31.6 | 5562.7 ± 472.8 | 6.7 ± 0.4 |
| offline duration, 400 ops/s | 10 | 5 | 10000.9 ± 0.2 | 6255.4 ± 227.3 | 7129.0 ± 185.6 | 457.7 ± 23.3 | 10202.1 ± 426.1 | 11.2 ± 0.4 |
| offline duration, 400 ops/s | 20 | 5 | 20000.9 ± 0.2 | 9069.7 ± 2381.6 | 13344.1 ± 519.6 | 712.8 ± 60.0 | 16248.8 ± 1748.0 | 17.4 ± 1.9 |
| update rate, 10 s offline | 200 | 5 | 10001.0 ± 0.1 | 2612.1 ± 126.0 | 3103.6 ± 72.1 | 182.6 ± 15.1 | 4294.3 ± 298.0 | 5.5 ± 0.3 |
| update rate, 10 s offline | 400 | 5 | 10000.9 ± 0.2 | 6163.0 ± 324.4 | 7065.3 ± 337.8 | 458.8 ± 24.8 | 10229.0 ± 455.9 | 11.3 ± 0.5 |
| update rate, 10 s offline | 800 | 5 | 10000.7 ± 0.3 | 17662.6 ± 5291.5 | 31872.5 ± 4431.2 | 1512.4 ± 197.3 | 32524.9 ± 3568.6 | 33.6 ± 3.5 |

| series | x | episodes | reconciled | unreconciled | queued | stranded | obsolete_dropped | unsendable | concurrent_updates | refused_on_replay | offline_reads | offline_reads_cached |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| offline duration, 400 ops/s | 5 | 131 | 131 | 0 | 30174 | 0 | 0 | 0 | 291 | 18 | 979 | 962 |
| offline duration, 400 ops/s | 10 | 100 | 100 | 0 | 45682 | 0 | 0 | 0 | 588 | 16 | 1439 | 1400 |
| offline duration, 400 ops/s | 20 | 70 | 70 | 0 | 49417 | 0 | 0 | 0 | 1050 | 12 | 1919 | 1864 |
| update rate, 10 s offline | 200 | 108 | 108 | 0 | 19770 | 0 | 0 | 0 | 270 | 1 | 801 | 781 |
| update rate, 10 s offline | 400 | 100 | 100 | 0 | 45791 | 0 | 0 | 0 | 613 | 23 | 1433 | 1390 |
| update rate, 10 s offline | 800 | 62 | 62 | 0 | 93515 | 0 | 0 | 0 | 873 | 286 | 1870 | 1805 |
