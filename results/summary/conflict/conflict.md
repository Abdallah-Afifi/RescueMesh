# Claims and conflicts (workstream D, DL-090)

Means over seeds with 95% Student-t intervals. Time in Reconciling is split by how
the pair ended: the owner's resolution (owners look every 2 s in a cache synced every 2 s, so this is
mostly those periods), a release by the online claimant (who does not know its lease
was paired), or expiry (the later lease ends no later than the earlier).

| series | x | seeds | online refused: item held (share) | online planned again: stale version (share) | speculative granted though changed (share) | speculative into Reconciling (share) | claim latency p50 (ms) | claim latency p95 (ms) | in Reconciling until the owner p50 (ms) | until expiry p50 (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| claim contention, half offline | 2 | 5 | 0.765 ± 0.025 | 0.009 ± 0.004 | 0.032 ± 0.011 | 0.124 ± 0.053 | 12.9 ± 0.2 | 20.6 ± 0.4 | 2991.0 ± 454.9 | 4032.4 ± 1920.3 |
| claim contention, half offline | 8 | 5 | 0.613 ± 0.049 | 0.010 ± 0.003 | 0.081 ± 0.025 | 0.258 ± 0.040 | 12.9 ± 0.3 | 20.7 ± 0.4 | 2821.1 ± 177.7 | 5543.4 ± 895.7 |
| claim contention, half offline | 32 | 5 | 0.343 ± 0.027 | 0.007 ± 0.002 | 0.183 ± 0.030 | 0.305 ± 0.023 | 13.0 ± 0.2 | 20.6 ± 0.4 | 2797.8 ± 176.2 | 4247.5 ± 1312.7 |
| offline claimants, 8 targets | 0 | 5 | 0.726 ± 0.020 | 0.009 ± 0.001 | - | - | 12.9 ± 0.2 | 20.6 ± 0.4 | - | - |
| offline claimants, 8 targets | 25 | 5 | 0.673 ± 0.016 | 0.009 ± 0.002 | 0.097 ± 0.031 | 0.305 ± 0.035 | 12.9 ± 0.2 | 20.5 ± 0.3 | 2854.3 ± 184.7 | 2760.0 ± 1895.6 |
| offline claimants, 8 targets | 50 | 5 | 0.616 ± 0.045 | 0.009 ± 0.001 | 0.089 ± 0.023 | 0.265 ± 0.057 | 12.9 ± 0.2 | 20.4 ± 0.5 | 2653.7 ± 365.0 | 5221.9 ± 1310.2 |
| offline claimants, 8 targets | 100 | 5 | 0.507 ± 0.052 | 0.008 ± 0.002 | 0.083 ± 0.022 | 0.234 ± 0.054 | 13.0 ± 0.3 | 20.6 ± 0.3 | 2447.5 ± 629.3 | 6793.4 ± 595.9 |

Conflicts by type, summed over seeds:

| series | x | online | speculative | online_granted | online_refused_held | online_not_claimable | speculative_auto | speculative_unchanged | speculative_reconciling | speculative_refused_held | speculative_not_claimable | stale_rejections | pairs | pairs_by_owner | pairs_by_release | pairs_by_expiry |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| claim contention, half offline | 2 | 17868 | 4745 | 2040 | 13678 | 2150 | 153 | 28 | 593 | 3061 | 910 | 174 | 593 | 446 | 17 | 130 |
| claim contention, half offline | 8 | 17303 | 4730 | 4822 | 10631 | 1850 | 382 | 82 | 1211 | 2249 | 806 | 181 | 1211 | 852 | 26 | 333 |
| claim contention, half offline | 32 | 16584 | 4667 | 9231 | 5713 | 1640 | 856 | 316 | 1428 | 1270 | 797 | 118 | 1428 | 898 | 49 | 481 |
| offline claimants, 8 targets | 0 | 23068 | 0 | 4110 | 16752 | 2206 | 0 | 0 | 0 | 0 | 0 | 212 | 0 | 0 | 0 | 0 |
| offline claimants, 8 targets | 25 | 20084 | 2532 | 4698 | 13523 | 1863 | 249 | 70 | 777 | 983 | 453 | 193 | 777 | 605 | 28 | 144 |
| offline claimants, 8 targets | 50 | 17343 | 4787 | 4760 | 10711 | 1872 | 430 | 83 | 1238 | 2123 | 913 | 154 | 1238 | 838 | 44 | 356 |
| offline claimants, 8 targets | 100 | 11380 | 9683 | 4148 | 5813 | 1419 | 795 | 198 | 2216 | 4880 | 1594 | 96 | 2216 | 1237 | 56 | 923 |
