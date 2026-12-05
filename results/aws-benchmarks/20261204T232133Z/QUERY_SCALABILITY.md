# AWS active-skier query scalability

All cases use the same SQL function, read-only post-drain psql measurement, warmup call, seven full-window timings, and a separate EXPLAIN (ANALYZE, BUFFERS) of the equivalent exact DISTINCT query. The full window follows the case's first-send and last-response boundaries and includes its warmup. The narrow comparison uses the final 60 seconds.

| AWS case / window | Matching swipes | p50 / p95 / p99 ms | Plan exec ms | Shared hit / read blocks | Temp read / write blocks |
| --- | --- | --- | --- | --- | --- |
| 500K baseline full | 500,000 | 275.25 / 313.81 / 313.81 | 412.81 | 30,453 / 0 | 606 / 610 |
| 500K baseline 60 s | 34,127 | 20.95 / 26.10 / 26.10 | 34.13 | 11,368 / 0 | 0 / 0 |
| 1M stress full | 1,000,000 | 578.91 / 654.63 / 654.63 | 682.66 | 73,232 / 0 | 1,211 / 1,219 |
| 1M stress 60 s | 56,171 | 39.52 / 49.10 / 49.10 | 46.55 | 26,274 / 0 | 0 / 0 |
| Endurance full | 1,369,400 | 851.06 / 954.99 / 954.99 | 922.50 | 712,344 / 15,022 | 0 / 0 |
| Endurance 60 s | 40,040 | 23.55 / 27.75 / 27.75 | 32.17 | 16,076 / 0 | 0 / 0 |

| AWS case / window | Leaf plan | Saved execution plan |
| --- | --- | --- |
| 500K baseline full | Index Only Scan swipe_events_time_skier_idx | [Plan](baseline-retry/queries/active_skiers_full-plan.json) |
| 500K baseline 60 s | Index Only Scan swipe_events_time_skier_idx | [Plan](baseline-retry/queries/active_skiers_60s-plan.json) |
| 1M stress full | Index Only Scan swipe_events_time_skier_idx | [Plan](stress-retry-2/queries/active_skiers_full-plan.json) |
| 1M stress 60 s | Index Only Scan swipe_events_time_skier_idx | [Plan](stress-retry-2/queries/active_skiers_60s-plan.json) |
| Endurance full | Index Only Scan swipe_events_skier_resort_idx | [Plan](endurance/queries/active_skiers_full-plan.json) |
| Endurance 60 s | Index Only Scan swipe_events_time_skier_idx | [Plan](endurance/queries/active_skiers_60s-plan.json) |

The full-window matching count comes from Metrics for the same time bounds where available. The narrow-window counts use the actual scan output. Buffer fields are PostgreSQL block counts. The saved EXPLAIN execution is its own observation.

The full-window rows have different durations, counts, and cache and plan conditions. Each AWS case also ran on the same database with earlier days retained, and the three trials ran at different times in a fixed order. This comparison measures the specific windows and plan choices. It does not isolate physical relation size or establish a general scaling curve.
