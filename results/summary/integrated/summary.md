# Phase 1 results summary
15 runs, 493442 measured operations. Every `_ci95` is the 95% t-interval half-width over seeds; values are averaged within a seed first.

## Data-quality warnings
- integrated-r1000-s1: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r1000-s2: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r1000-s3: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r1000-s4: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r1000-s5: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r200-s1: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r200-s2: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r200-s3: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r200-s4: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r200-s5: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r500-s1: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r500-s2: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r500-s3: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r500-s4: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.
- integrated-r500-s5: no usable clock offset from client1 (unavailable), client2 (unavailable), client3 (unavailable), cloud1 (unavailable), cloud2 (unavailable), cloud3 (unavailable): their timestamps are not corrected, so cross-machine timelines (failover, detection, elections) carry their clock error. Harmless if every process ran on one machine; on the lab machines check chrony (or timesyncd) and that chronyc is on the PATH of a non-interactive ssh shell.

## Latency and throughput
Throughput and latency are over requests with an `ok` reply. Requests that never got a final reply (`unresolved_frac`) are EXCLUDED from both, so check that column: above 0.1% the run was past saturation and these numbers flatter it.

| sweep | series | label | x | seeds | x_name | mode | concurrent_users | throughput | throughput_ci95 | mean_ms | mean_ms_ci95 | p50_ms | p50_ms_ci95 | p95_ms | p95_ms_ci95 | p99_ms | p99_ms_ci95 | retried_frac | retried_frac_ci95 | gave_up_frac | gave_up_frac_ci95 | unresolved_frac | unresolved_frac_ci95 | service_mean_us | service_mean_us_ci95 | service_p50_us | service_p50_us_ci95 | service_p99_us | service_p99_us_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | Phase 2 workload, coordinator silenced | r1000 | 1000 | 5 | offered load, Phase 2 workload, during a 10 s silence (ops/s) | open | 600 | 1.01e+03 | 84.7 | 12.8 | 0.774 | 11.4 | 0.0233 | 23 | 0.145 | 43.5 | 3.35 | 0.00565 | 0.00188 | 0 | 0 | 0 | 0 | 60.9 | 7.06 | 43 | 6.33 | 259 | 36.4 |
| integrated | Phase 2 workload, coordinator silenced | r200 | 200 | 5 | offered load, Phase 2 workload, during a 10 s silence (ops/s) | open | 600 | 335 | 11.3 | 10.9 | 0.551 | 8.82 | 0.0886 | 20.1 | 0.24 | 27.5 | 1.6 | 0.00365 | 0.00129 | 0 | 0 | 1.16e-05 | 3.22e-05 | 24.1 | 5.82 | 5.2 | 1.36 | 111 | 19.4 |
| integrated | Phase 2 workload, coordinator silenced | r500 | 500 | 5 | offered load, Phase 2 workload, during a 10 s silence (ops/s) | open | 600 | 632 | 22.4 | 11.3 | 0.485 | 10.2 | 0.098 | 20.5 | 0.152 | 31.6 | 1.8 | 0.00422 | 0.00159 | 0 | 0 | 1.3e-05 | 3.6e-05 | 34.6 | 1.43 | 18.6 | 1.42 | 150 | 10.1 |

## Injected failures (only silences inside the measured window; failover definition in analyze.failures; a censored failover counts as its horizon, a lower bound)
| sweep | label | victim_role | seeds | failover_s | failover_s_ci95 | detect_s | detect_s_ci95 | view_removal_s | view_removal_s_ci95 | recovery_s | recovery_s_ci95 | sync_s | sync_s_ci95 | catch_up_entries | catch_up_entries_ci95 | peak_p99_ms | peak_p99_ms_ci95 | retries_during | retries_during_ci95 | injections | censored | no_baseline | worked_before_active |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | coordinator | 5 | 0.7 | 0.34 | 0.274 | 0.0455 | 0.398 | 0.112 | 0.299 | 0.0653 | 0.298 | 0.0653 | 1.03e+04 | 638 | 437 | 122 | 286 | 95.8 | 5 | 0 | 0 | 0 |
| integrated | r200 | coordinator | 5 | 0.6 | 0.278 | 0.236 | 0.0475 | 0.325 | 0.105 | 0.278 | 0.109 | 0.278 | 0.109 | 2.55e+03 | 205 | 335 | 103 | 60.6 | 23.6 | 5 | 0 | 0 | 0 |
| integrated | r500 | coordinator | 5 | 0.7 | 0.34 | 0.251 | 0.0471 | 0.351 | 0.0853 | 0.244 | 0.0956 | 0.244 | 0.0956 | 5.4e+03 | 439 | 370 | 88.7 | 133 | 48.3 | 5 | 0 | 0 | 0 |

## Before / during / after each silence
| sweep | label | phase | seeds | throughput | throughput_ci95 | mean_ms | mean_ms_ci95 | p50_ms | p50_ms_ci95 | p99_ms | p99_ms_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | before | 5 | 1.04e+03 | 123 | 11.3 | 0.106 | 11.5 | 0.0933 | 35.1 | 1.28 |
| integrated | r1000 | during | 5 | 1.02e+03 | 103 | 18.5 | 4.11 | 9.54 | 0.122 | 319 | 113 |
| integrated | r1000 | after | 5 | 977 | 57.4 | 11.4 | 0.0582 | 11.6 | 0.05 | 36.1 | 0.808 |
| integrated | r200 | before | 5 | 339 | 19.1 | 10 | 0.157 | 8.98 | 0.157 | 24.7 | 1.38 |
| integrated | r200 | during | 5 | 340 | 28.7 | 13.8 | 3.01 | 8.42 | 0.0967 | 207 | 91.9 |
| integrated | r200 | after | 5 | 332 | 17.9 | 10.2 | 0.0875 | 9.09 | 0.0571 | 25.1 | 0.75 |
| integrated | r500 | before | 5 | 627 | 61.7 | 10.4 | 0.136 | 10.9 | 0.137 | 27.5 | 1.12 |
| integrated | r500 | during | 5 | 650 | 37.6 | 14.9 | 2.64 | 8.76 | 0.0862 | 240 | 99.7 |
| integrated | r500 | after | 5 | 628 | 24.7 | 10.4 | 0.0994 | 10.9 | 0.086 | 27.5 | 0.999 |

## Coordinator elections after start-up
| sweep | label | seeds | duration_s | duration_s_ci95 | from_suspect_s | from_suspect_s_ci95 | from_inject_s | from_inject_s_ci95 |
|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 5 | 0.0228 | 0.012 | 0.12 | 0.0752 | 0.394 | 0.112 |
| integrated | r200 | 5 | 0.00996 | 0.00102 | 0.0863 | 0.0609 | 0.322 | 0.105 |
| integrated | r500 | 5 | 0.0123 | 0.000521 | 0.0959 | 0.0708 | 0.347 | 0.0846 |

## False suspicions and wrongful removals (pooled: total count / total node-hours)
| sweep | label | node_hours | suspects | false_suspects | view_removals | wrongful_removals | false_suspects_per_node_hour | wrongful_removals_per_node_hour |
|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 0.341 | 10 | 0 | 5 | 0 | 0 | 0 |
| integrated | r200 | 0.323 | 10 | 0 | 5 | 0 | 0 | 0 |
| integrated | r500 | 0.323 | 10 | 0 | 5 | 0 | 0 | 0 |

## Load distribution (jain_busy_per_core: fairness against capacity)
| sweep | label | seeds | jain_busy | jain_busy_ci95 | jain_busy_per_core | jain_busy_per_core_ci95 | jain_count | jain_count_ci95 | busy_share_n1 | busy_share_n1_ci95 | busy_share_n2 | busy_share_n2_ci95 | busy_share_n3 | busy_share_n3_ci95 | capacity_share_n1 | capacity_share_n1_ci95 | capacity_share_n2 | capacity_share_n2_ci95 | capacity_share_n3 | capacity_share_n3_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 5 | 0.993 | 0.0031 | 0.993 | 0.0031 | 0.977 | 0.00204 | 0.333 | 0.0421 | 0.337 | 0.0505 | 0.331 | 0.00868 | 0.333 | 0 | 0.333 | 0 | 0.333 | 0 |
| integrated | r200 | 5 | 0.99 | 0.00471 | 0.99 | 0.00471 | 0.979 | 0.00391 | 0.319 | 0.0489 | 0.336 | 0.0561 | 0.345 | 0.011 | 0.333 | 0 | 0.333 | 0 | 0.333 | 0 |
| integrated | r500 | 5 | 0.993 | 0.00242 | 0.993 | 0.00242 | 0.979 | 0.00327 | 0.323 | 0.0453 | 0.336 | 0.0444 | 0.341 | 0.00543 | 0.333 | 0 | 0.333 | 0 | 0.333 | 0 |

## Planner service time (plans finished in the measured window)
| sweep | label | seeds | plans | plans_ci95 | service_mean_us | service_mean_us_ci95 | service_p50_us | service_p50_us_ci95 | service_p99_us | service_p99_us_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 5 | 6.2e+04 | 1.54e+03 | 60.9 | 7.06 | 43 | 6.33 | 259 | 36.4 |
| integrated | r200 | 5 | 1.35e+04 | 295 | 24.1 | 5.82 | 5.2 | 1.36 | 111 | 19.4 |
| integrated | r500 | 5 | 3.08e+04 | 675 | 34.6 | 1.43 | 18.6 | 1.42 | 150 | 10.1 |

## Heartbeat and protocol overhead per node (rates over the whole run)
| sweep | label | node | seeds | heartbeats_per_s | heartbeats_per_s_ci95 | heartbeat_bytes_per_s | heartbeat_bytes_per_s_ci95 | net_tx_bytes_per_s | net_tx_bytes_per_s_ci95 | net_rx_bytes_per_s | net_rx_bytes_per_s_ci95 | peer_msgs_per_s | peer_msgs_per_s_ci95 | retransmits_per_s | retransmits_per_s_ci95 | bare_acks_per_s | bare_acks_per_s_ci95 | msgs_tx_election_per_s | msgs_tx_election_per_s_ci95 | msgs_tx_replication_per_s | msgs_tx_replication_per_s_ci95 | msgs_tx_claim_per_s | msgs_tx_claim_per_s_ci95 | msgs_tx_commit_per_s | msgs_tx_commit_per_s_ci95 | msgs_tx_other_per_s | msgs_tx_other_per_s_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 1 | 5 | 18.9 | 1.23 | 641 | 43.7 | 6.36e+05 | 3.78e+04 | 1.63e+05 | 1.3e+04 | 1.41e+03 | 79.7 | 27.6 | 46.5 | 7.12 | 0.742 | 0.00721 | 0.0123 | 702 | 118 | 399 | 72.3 | 309 | 33 | 0.0162 | 0.0184 |
| integrated | r1000 | 2 | 5 | 19.3 | 1.24 | 650 | 40.9 | 6.5e+05 | 3.47e+04 | 1.59e+05 | 1.29e+04 | 1.39e+03 | 75.3 | 43.1 | 48.7 | 6.26 | 0.575 | 0.0108 | 0.0123 | 668 | 116 | 421 | 76.3 | 298 | 30.6 | 0.00901 | 0.0158 |
| integrated | r1000 | 3 | 5 | 20 | 0.0122 | 676 | 11.5 | 7.5e+05 | 1.8e+04 | 1.57e+05 | 1.84e+03 | 1.68e+03 | 4.66 | 75.2 | 1 | 7.57 | 0.433 | 0.054 | 1.99e-06 | 849 | 4.52 | 449 | 2.3 | 382 | 2.25 | 0 | 0 |
| integrated | r200 | 1 | 5 | 18.9 | 1.22 | 623 | 41.4 | 1.53e+05 | 9.02e+03 | 6.33e+04 | 3.7e+04 | 367 | 25.4 | 12.1 | 19.7 | 5.67 | 0.788 | 0.00724 | 0.0123 | 200 | 34.9 | 100 | 17.2 | 66.7 | 7.53 | 0.0144 | 0.0203 |
| integrated | r200 | 2 | 5 | 19.3 | 1.23 | 636 | 41.2 | 1.55e+05 | 8.48e+03 | 5.94e+04 | 3.78e+04 | 358 | 27 | 18 | 19.1 | 5.59 | 0.529 | 0.0108 | 0.0122 | 189 | 35.8 | 105 | 17.4 | 64.2 | 7.34 | 0.0108 | 0.02 |
| integrated | r200 | 3 | 5 | 20 | 0.0129 | 661 | 0.395 | 2.22e+05 | 2.87e+04 | 3.8e+04 | 787 | 436 | 7.02 | 32.9 | 1.17 | 8.58 | 0.518 | 0.054 | 6.99e-06 | 240 | 4.15 | 113 | 1.48 | 82.4 | 1.91 | 0 | 0 |
| integrated | r500 | 1 | 5 | 18.9 | 1.23 | 634 | 41.9 | 3.26e+05 | 2.32e+04 | 1.09e+05 | 5.07e+04 | 750 | 48.9 | 18.2 | 29.4 | 5.27 | 0.593 | 0.0072 | 0.0123 | 386 | 67.5 | 213 | 37 | 151 | 17.7 | 0.0144 | 0.0187 |
| integrated | r500 | 2 | 5 | 19.3 | 1.22 | 648 | 43.8 | 3.34e+05 | 1.6e+04 | 1.04e+05 | 5.86e+04 | 740 | 54.9 | 27.3 | 30.9 | 4.92 | 0.899 | 0.0108 | 0.0123 | 367 | 71.3 | 226 | 35.8 | 146 | 18.6 | 0.0072 | 0.0122 |
| integrated | r500 | 3 | 5 | 20 | 0.0125 | 674 | 0.815 | 4.3e+05 | 6.23e+04 | 8.11e+04 | 875 | 889 | 7.84 | 48.2 | 2.27 | 7.47 | 0.51 | 0.054 | 3.11e-06 | 461 | 4 | 243 | 2.42 | 185 | 2.3 | 0 | 0 |

## Counters
| sweep | label | seeds | elections_per_min | elections_per_min_ci95 | election_mean_s | election_mean_s_ci95 | election_max_s | election_max_s_ci95 | elections_after_startup | elections_after_startup_ci95 | view_changes | view_changes_ci95 | election_msgs_per_election | election_msgs_per_election_ci95 | election_msgs_per_s | election_msgs_per_s_ci95 | claim_msgs_per_req | claim_msgs_per_req_ci95 | commit_msgs_per_req | commit_msgs_per_req_ci95 | competing_claim_rate | competing_claim_rate_ci95 | replan_rate | replan_rate_ci95 | injections | injections_ci95 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 5 | 1.2 | 3.85e-05 | 0.0228 | 0.012 | 0.0228 | 0.012 | 1 | 0 | 2 | 0 | 4 | 0 | 0.0718 | 4.22e-06 | 1.78 | 0.0124 | 1.38 | 0.00783 | 0.0672 | 0.00233 | 0.171 | 0.0059 | 1 | 0 |
| integrated | r200 | 5 | 1.2 | 0.00012 | 0.00996 | 0.00102 | 0.00996 | 0.00102 | 1 | 0 | 2 | 0 | 4 | 0 | 0.0718 | 7.63e-06 | 1.48 | 0.0104 | 0.994 | 0.0118 | 0.0394 | 0.00443 | 0.0259 | 0.00166 | 1 | 0 |
| integrated | r500 | 5 | 1.2 | 0.000123 | 0.0123 | 0.000521 | 0.0123 | 0.000521 | 1 | 0 | 2 | 0 | 4 | 0 | 0.0718 | 5.38e-06 | 1.65 | 0.00988 | 1.17 | 0.0135 | 0.0677 | 0.00108 | 0.0766 | 0.00343 | 1 | 0 |

## Health (worst run: events dropped, core-loop lag)
| sweep | label | core_lag_max_ms_n1 | core_lag_p99_ms_n1 | core_lag_max_ms_n2 | core_lag_p99_ms_n2 | core_lag_max_ms_n3 | core_lag_p99_ms_n3 | node_events_dropped | client_events_dropped | client_dropped_arrivals | unresolved | unresolved_frac | busy_replies | overload_dropped_n1 | client_backlog_p50_n1 | overload_dropped_n2 | client_backlog_p50_n2 | overload_dropped_n3 | client_backlog_p50_n3 | client_cpu_pct_client1 | client_cpu_pct_client2 | client_cpu_pct_client3 | client_cpu_pct_max | client_send_dropped |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| integrated | r1000 | 45 | 14 | 13 | 11 | 31 | 18.6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 14.3 | 14.3 | 14.3 | 14.3 | 0 |
| integrated | r200 | 29 | 7.78 | 29 | 6.78 | 28 | 12.2 | 0 | 0 | 0 | 1 | 5.8e-05 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 5.07 | 5.07 | 5.07 | 5.07 | 0 |
| integrated | r500 | 25 | 6.89 | 26 | 7.78 | 36 | 23.1 | 0 | 0 | 0 | 2 | 6.48e-05 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 8.17 | 8.17 | 8.18 | 8.18 | 0 |
