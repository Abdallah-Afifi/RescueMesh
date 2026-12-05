# Peer dissemination in the emulated lab (workstream B, DL-088, DL-091)

Means over seeds with 95% Student-t intervals. Delivery is measured against the
processes that followed the update's zone when it was published, the origin's left out.

| series | configuration | processes | seeds | delivery ratio | updates fully delivered | live latency p50 (ms) | live latency p99 (ms) | held latency p50 (ms) | copies / delivery | duplicate rate | mean hops | peer bytes/s | node rx bytes/s | node rx bytes / client request |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | r1000 | 12 | 5 | 0.811 ± 0.069 | 0.160 ± 0.072 | 2.000 ± 0.000 | 4.600 ± 0.680 | 12373.9 ± 1580.3 | 2.463 ± 0.130 | 0.593 ± 0.021 | 1.913 ± 0.067 | 1481710.7 ± 255709.9 | 785710.7 ± 19872.4 | 240.4 ± 4.0 |
| Phase 2 workload, coordinator silenced | r200 | 12 | 5 | 0.945 ± 0.003 | 0.611 ± 0.021 | 2.000 ± 0.000 | 5.000 ± 0.000 | 5798.7 ± 745.1 | 2.261 ± 0.023 | 0.558 ± 0.005 | 1.990 ± 0.028 | 466362.8 ± 25165.0 | 285969.5 ± 70519.0 | 291.8 ± 73.4 |
| Phase 2 workload, coordinator silenced | r500 | 12 | 5 | 0.937 ± 0.003 | 0.567 ± 0.023 | 2.000 ± 0.000 | 5.000 ± 0.000 | 8028.4 ± 1385.2 | 2.282 ± 0.027 | 0.562 ± 0.005 | 1.947 ± 0.035 | 999772.3 ± 45434.2 | 508811.2 ± 137318.2 | 266.4 ± 69.8 |

Totals over seeds:

| series | configuration | updates | incident_summaries | resource_offers | assignment_updates | acknowledgments | delivered_twice | max_hop | forwards | pending_deliveries | pending_held | pending_delivered | pending_dropped |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Phase 2 workload, coordinator silenced | r1000 | 265776 | 100578 | 30193 | 55284 | 79721 | 0 | 3 | 1945246 | 106013 | 593344 | 126316 | 467028 |
| Phase 2 workload, coordinator silenced | r200 | 68719 | 23171 | 7291 | 15862 | 22395 | 0 | 3 | 498300 | 44762 | 77785 | 77635 | 150 |
| Phase 2 workload, coordinator silenced | r500 | 157363 | 55955 | 16829 | 31874 | 52705 | 0 | 3 | 1145973 | 129470 | 274181 | 216476 | 57705 |
