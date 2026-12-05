# Peer dissemination in the emulated lab (workstream B, DL-088, DL-091)

Means over seeds with 95% Student-t intervals. Delivery is measured against the
processes that followed the update's zone when it was published, the origin's left out.

| series | configuration | processes | seeds | delivery ratio | updates fully delivered | live latency p50 (ms) | live latency p99 (ms) | held latency p50 (ms) | copies / delivery | duplicate rate | mean hops | peer bytes/s | node rx bytes/s | node rx bytes / client request |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 12 processes | p12-direct | 12 | 5 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.800 ± 0.555 | 3.000 ± 0.000 | - | 1.000 ± 0.000 | 0.000 ± 0.000 | 1.000 ± 0.000 | 235223.1 ± 6771.4 | 185251.3 ± 5927.8 | 190.1 ± 4.6 |
| 12 processes | p12-gossip-f2-h2 | 12 | 5 | 0.603 ± 0.006 | 0.021 ± 0.016 | 2.000 ± 0.000 | 4.600 ± 0.680 | - | 1.216 ± 0.005 | 0.178 ± 0.004 | 1.603 ± 0.002 | 152802.0 ± 5990.9 | 185465.3 ± 5792.4 | 190.0 ± 4.4 |
| 12 processes | p12-gossip-f3-h3 | 12 | 5 | 0.964 ± 0.001 | 0.741 ± 0.005 | 2.000 ± 0.000 | 5.000 ± 0.000 | - | 2.429 ± 0.009 | 0.588 ± 0.002 | 2.023 ± 0.006 | 523485.0 ± 17304.0 | 185348.4 ± 6343.2 | 189.9 ± 4.7 |
| 12 processes, a quarter going offline | p12-direct-offline | 12 | 5 | 1.000 ± 0.000 | 1.000 ± 0.001 | 2.000 ± 0.000 | 3.000 ± 0.000 | 6134.9 ± 1172.1 | 1.001 ± 0.002 | 0.001 ± 0.002 | 1.000 ± 0.000 | 239765.8 ± 12732.4 | 184917.1 ± 6878.6 | 192.7 ± 4.4 |
| 12 processes, a quarter going offline | p12-gossip-f3-h3-offline | 12 | 5 | 0.968 ± 0.001 | 0.772 ± 0.006 | 2.000 ± 0.000 | 5.000 ± 0.000 | 6045.0 ± 1146.3 | 2.354 ± 0.019 | 0.575 ± 0.003 | 1.926 ± 0.018 | 508176.6 ± 25031.6 | 184054.9 ± 7771.6 | 191.7 ± 4.1 |
| 24 processes | p24-direct | 24 | 5 | 1.000 ± 0.000 | 1.000 ± 0.000 | 2.000 ± 0.000 | 3.000 ± 0.000 | - | 1.000 ± 0.000 | 0.000 ± 0.000 | 1.000 ± 0.000 | 671798.6 ± 22174.0 | 219455.4 ± 4624.9 | 183.7 ± 3.0 |
| 24 processes | p24-gossip-f3-h3 | 24 | 5 | 0.827 ± 0.004 | 0.070 ± 0.013 | 2.000 ± 0.000 | 6.000 ± 0.000 | - | 1.826 ± 0.012 | 0.452 ± 0.004 | 2.275 ± 0.005 | 926297.6 ± 30067.7 | 219383.5 ± 5235.9 | 183.6 ± 3.6 |
| 24 processes | p24-gossip-f4-h3 | 24 | 5 | 0.938 ± 0.002 | 0.384 ± 0.022 | 2.000 ± 0.000 | 5.000 ± 0.000 | - | 2.492 ± 0.025 | 0.599 ± 0.004 | 2.243 ± 0.008 | 1474544.0 ± 52860.8 | 219099.6 ± 5390.8 | 183.3 ± 3.7 |
| baseline, no peer layer | p12-no-p2p | 12 | 5 | - | - | - | - | - | - | - | - | 0.000 ± 0.000 | 174411.3 ± 4957.5 | 240.3 ± 4.7 |

Totals over seeds:

| series | configuration | updates | incident_summaries | resource_offers | assignment_updates | acknowledgments | delivered_twice | max_hop | forwards | pending_deliveries | pending_held | pending_delivered | pending_dropped |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 12 processes | p12-direct | 70879 | 24195 | 8008 | 17096 | 21580 | 0 | 1 | 0 | 0 | 0 | 0 | 0 |
| 12 processes | p12-gossip-f2-h2 | 62719 | 24197 | 8006 | 17057 | 13459 | 0 | 2 | 165418 | 0 | 0 | 0 | 0 |
| 12 processes | p12-gossip-f3-h3 | 69967 | 24198 | 8006 | 16991 | 20772 | 0 | 3 | 517676 | 0 | 0 | 0 | 0 |
| 12 processes, a quarter going offline | p12-direct-offline | 64726 | 21908 | 7286 | 15760 | 19772 | 0 | 1 | 0 | 48317 | 64499 | 64499 | 0 |
| 12 processes, a quarter going offline | p12-gossip-f3-h3-offline | 64110 | 21917 | 7283 | 15740 | 19170 | 0 | 3 | 442997 | 46606 | 91993 | 91537 | 456 |
| 24 processes | p24-direct | 95251 | 23951 | 8675 | 20273 | 42352 | 0 | 1 | 0 | 0 | 0 | 0 | 0 |
| 24 processes | p24-gossip-f3-h3 | 88189 | 23951 | 8676 | 20263 | 35299 | 0 | 3 | 907706 | 0 | 0 | 0 | 0 |
| 24 processes | p24-gossip-f4-h3 | 92690 | 23941 | 8674 | 20245 | 39830 | 0 | 3 | 1132146 | 0 | 0 | 0 | 0 |
| baseline, no peer layer | p12-no-p2p | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
