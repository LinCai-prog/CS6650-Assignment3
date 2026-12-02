# PostgreSQL query plans at 500,000 swipes

The eight query functions passed all 36 correctness cases before the plan run. The plan workload used a separate synthetic dataset with 500,000 swipes, 428,219 daily totals, 99,312 distinct skiers, 10 resorts, and five days. The busiest day contained 400,000 swipes. Its resort 1 leaderboard contained 33,001 skiers. The SQL seeded the production tables and ran `ANALYZE` before measuring reads.

The plans ran once per statement in local PostgreSQL 17.12 via Docker on macOS arm64. PostgreSQL reported `work_mem=4MB`, `shared_buffers=128MB`, and 8 KiB blocks. The load and preceding queries had already touched data, so this is a mixed-cache run. The times are PostgreSQL execution times from this dataset. API latency, concurrent-ingest behavior, and production throughput require separate measurements. [Raw EXPLAIN output](query-plans.txt) · [Workload and queries](../../../database/tests/query-plans.sql)

| Query | Execution | Scan and index use | Estimated → actual rows | Shared buffers hit / read / written | Temp blocks read / written |
|---|---:|---|---|---:|---:|
| Skier stats | 0.088 ms | Bitmap heap scan via `swipe_events_skier_resort_idx`, then nested loop with primary-key lookups | 6 → 9 swipes, 1 → 7 results | 30 / 10 / 10 | 0 / 0 |
| Resort leaderboard, top 100 | 0.058 ms | `Limit` over `skier_daily_totals_rank_idx` index-only scan, with 100 heap visibility fetches | 100 → 100 at `Limit`. Index estimate 31,802 for the partition, scan stopped after 100. | 101 / 2 / 2 | 0 / 0 |
| Visited resorts | 0.020 ms | Bitmap heap scan via `swipe_events_skier_resort_idx`, group and sort | 6 → 9 swipes, 5 → 7 resorts | 12 / 0 / 0 | 0 / 0 |
| Active skiers, five minutes, function call | 4.876 ms | Scalar `Result` node exposes execution time and buffers | 1 → 1 aggregate result | 6,096 / 97 / 97 | 0 / 0 |
| Active skiers, five minutes, underlying SELECT | 4.749 ms | Bitmap heap scan via `swipe_events_time_skier_idx`, then sort and distinct count | 17,692 → 16,549 swipes | 6,190 / 0 / 0 | 0 / 0 |
| Active skiers, busy day, underlying SELECT | 101.078 ms | `swipe_events_skier_resort_idx` index-only scan with 400,000 heap visibility fetches | 400,868 → 400,000 swipes | 402,395 / 113 / 113 | 0 / 0 |
| Swipes per minute, five minutes | 4.131 ms | Bitmap heap scan via `swipe_events_time_skier_idx`, then hash aggregate | 17,692 → 16,549 swipes, 10,465 → 5 buckets | 6,190 / 0 / 0 | 0 / 0 |
| Top skiers, busy day | 66.063 ms | Sequential scan, hash aggregate with five batches, then top-N heapsort | 400,868 → 400,000 swipes, 85,696 → 98,123 skier groups | 8,197 / 0 / 0 | 272 / 624 |
| Top resorts, busy day | 44.869 ms | Sequential scan, hash aggregate, then in-memory sort | 400,868 → 400,000 swipes, 10 → 10 resort groups | 8,197 / 0 / 0 | 0 / 0 |
| Skier participation, five days | 323.418 ms | Sequential scan, external merge sort, then grouped distinct count | 500,000 → 500,000 swipes, 50,000 → 50 groups | 8,200 / 0 / 0 | 1,350 / 1,356 |

Buffer counts come from the root execution node. They count block accesses and exclude the separate planning section. The scalar active-skier function hides its internal nodes in `EXPLAIN`, so the underlying SELECT was also profiled with the same predicate and distinct count.

## Index assessment

- **Skier-first index.** Both skier stats and resort history used the `skier_id` prefix and examined only nine matching swipes. The daily totals primary key supported the stats join. The broad active-skier window also used the skier-first index to feed the distinct aggregate, with a visibility check for each of 400,000 matching rows. Repeat that query after steady-state vacuum and under active writes if broad windows become important.
- **Leaderboard index.** The index matches the resort and day filters and already supplies ranking order. PostgreSQL returned the first 100 from a partition of 33,001 skiers without an explicit sort. Freshly loaded rows still needed heap checks.
- **Time-first index.** Both five-minute queries used `swipe_events_time_skier_idx`. The window matched about 3.3% of raw rows but touched 6,093 heap blocks because qualifying events were spread across the table. The wide top-resort, top-skier, and participation queries touched 80–100% of events and used sequential scans.
- **Main bottlenecks.** Top skiers reported about 3.3 MiB of temporary disk space for the hash aggregate. Participation sorted 500,000 rows and reported about 10.5 MiB of external-sort space. The estimated date and bucket group counts were much higher than actual. If these costs recur under a representative workload, compare per-session aggregation memory and persisted summaries before considering an extra index.

**Recommendation:** keep the current indexes. Each supports an observed access pattern and the broad scans are dominated by processing many qualifying rows. The plan run provides no evidence that adding an index would improve the workload enough to justify its write cost.
