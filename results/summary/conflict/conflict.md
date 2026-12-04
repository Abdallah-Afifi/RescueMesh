# Claims and conflicts (workstream D, DL-089)

Means over seeds with 95% Student-t intervals. Time in Reconciling is split by how
the pair ended: the owner's resolution (owners look every 2 s in a cache synced every 2 s, so this is
mostly those periods), a release by the online claimant (who does not know its lease
was paired), or expiry (the later lease ends no later than the earlier).

| series | x | seeds | online refused: item held (share) | online planned again: stale version (share) | speculative granted though changed (share) | speculative into Reconciling (share) | claim latency p50 (ms) | claim latency p95 (ms) | in Reconciling until the owner p50 (ms) | until expiry p50 (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| claim contention, half offline | 2 | 5 | 0.771 ± 0.041 | 0.009 ± 0.005 | 0.035 ± 0.018 | 0.144 ± 0.051 | 13.0 ± 0.2 | 20.7 ± 0.5 | 2605.9 ± 455.4 | 6581.6 ± 2334.2 |
| claim contention, half offline | 8 | 5 | 0.605 ± 0.041 | 0.010 ± 0.004 | 0.084 ± 0.021 | 0.262 ± 0.056 | 13.0 ± 0.2 | 20.7 ± 0.4 | 2767.3 ± 223.2 | 5790.3 ± 575.7 |
| claim contention, half offline | 32 | 5 | 0.337 ± 0.020 | 0.008 ± 0.004 | 0.183 ± 0.024 | 0.306 ± 0.041 | 13.0 ± 0.2 | 20.7 ± 0.1 | 2711.3 ± 176.8 | 4142.2 ± 1644.5 |
| offline claimants, 8 targets | 0 | 5 | 0.727 ± 0.017 | 0.009 ± 0.001 | - | - | 12.9 ± 0.2 | 20.7 ± 0.5 | - | - |
| offline claimants, 8 targets | 25 | 5 | 0.681 ± 0.031 | 0.008 ± 0.002 | 0.085 ± 0.022 | 0.286 ± 0.079 | 12.9 ± 0.2 | 20.6 ± 0.5 | 2859.7 ± 147.9 | 4090.0 ± 2435.7 |
| offline claimants, 8 targets | 50 | 5 | 0.616 ± 0.027 | 0.008 ± 0.003 | 0.088 ± 0.021 | 0.270 ± 0.037 | 13.0 ± 0.2 | 20.7 ± 0.7 | 2681.6 ± 314.3 | 5366.5 ± 1381.8 |
| offline claimants, 8 targets | 100 | 5 | 0.505 ± 0.045 | 0.008 ± 0.003 | 0.090 ± 0.014 | 0.240 ± 0.056 | 13.1 ± 0.2 | 20.6 ± 0.6 | 2333.3 ± 306.7 | 6737.0 ± 449.2 |

Conflicts by type, summed over seeds:

| series | x | online | speculative | online_granted | online_refused_held | online_not_claimable | speculative_auto | speculative_unchanged | speculative_reconciling | speculative_refused_held | speculative_not_claimable | stale_rejections | pairs | pairs_by_owner | pairs_by_release | pairs_by_expiry |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| claim contention, half offline | 2 | 17841 | 4830 | 2188 | 13776 | 1877 | 176 | 31 | 667 | 3103 | 853 | 190 | 667 | 460 | 18 | 189 |
| claim contention, half offline | 8 | 17249 | 4756 | 4927 | 10451 | 1871 | 410 | 115 | 1232 | 2090 | 909 | 184 | 1232 | 834 | 33 | 365 |
| claim contention, half offline | 32 | 16694 | 4738 | 9306 | 5654 | 1734 | 886 | 367 | 1456 | 1184 | 845 | 134 | 1456 | 930 | 42 | 484 |
| offline claimants, 8 targets | 0 | 22965 | 0 | 4192 | 16691 | 2082 | 0 | 0 | 0 | 0 | 0 | 221 | 0 | 0 | 0 | 0 |
| offline claimants, 8 targets | 25 | 20010 | 2485 | 4682 | 13623 | 1705 | 213 | 71 | 716 | 1096 | 389 | 159 | 716 | 554 | 15 | 147 |
| offline claimants, 8 targets | 50 | 17367 | 4802 | 4824 | 10717 | 1826 | 429 | 98 | 1307 | 2095 | 873 | 158 | 1307 | 894 | 25 | 388 |
| offline claimants, 8 targets | 100 | 11446 | 9733 | 4253 | 5827 | 1366 | 869 | 174 | 2272 | 4863 | 1555 | 101 | 2272 | 1298 | 61 | 913 |
