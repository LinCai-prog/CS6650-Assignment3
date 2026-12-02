# SkiTrak database validation report

**Result: PASS.** The full suite ran on November 29, 2026, Pacific time, using PostgreSQL 17.12 in a disposable Docker container. It passed the write contract tests and all 36 query correctness cases, then collected ten execution plans on 500,000 synthetic swipes. The runner created two databases from `template0`, applied the schema, writer, and query functions in that order, and removed the container and its anonymous volume at the end. [Execution log](20261130T043948Z-778987377058/run.log) · [Query assertions](20261130T043948Z-778987377058/query-results.md) · [Raw execution plans](20261130T043948Z-778987377058/query-plans.txt)

## Schema compatibility and implementation

The PostgreSQL writer accepts an array of the nine fields in the A2 swipe message. Both fixtures use the A2 lift lookup and are marked with synthetic server IDs.

| A2 field | Wire type | PostgreSQL column and type |
|---|---|---|
| `eventId` | UUID string | `event_id`, text primary key |
| `resortID`, `dayID`, `skierID` | Strings | `resort_id`, `day_id`, `skier_id`, text |
| `liftID` | String | `lift_id`, integer |
| `vertical`, `time` | Integers | `vertical`, `ride_time`, integers |
| `timestamp` | ISO 8601 string | `event_time`, `timestamptz` |
| `serverId` | String | `server_id`, text |

`jsonb_to_record()` converted all nine fields. The test preserved leading zeroes in identifiers and verified that `2099-01-17T10:00:05.500+01:00` represents `2099-01-17T09:00:05.500Z`. It also reproduced PostgreSQL's numeric-string coercion and missing-field `NULL` behavior. The existing A3 writer validates required values and JSON types before deduplication, rejects invalid messages with a field name and array position, and updates daily totals only for newly inserted IDs. The raw insert and aggregate update share a transaction. [Schema](../../database/sql/schema.sql) · [Batch writer](../../database/sql/write.sql)

This run changed the test harness, fixture placement, and evidence capture. It required no changes to the schema, indexes, SQL functions, or A2 application code. The earlier plan measurements remain available in the [prior query run](prior-query-run/query-plans.txt).

## Tests and results

| Test executed | Expected | Observed | Result |
|---|---|---|---|
| Independent JSON parsing | Nine values and types match, timezone offset resolves correctly, and a missing parser field becomes `NULL` | All nine matched and the missing value was `NULL` | PASS |
| Whole batch of eight messages | Seven inserted IDs and seven raw rows | Seven inserted IDs and seven raw rows | PASS |
| Duplicate within batch, separate committed batch, and mixed batch | Four, zero, and three new rows respectively | Four, zero, and three new rows | PASS |
| Committed batch and complete fixture replay | Zero new rows for each replay. Seven raw rows and four totals remain. | Zero new rows for both. All raw and totals counts matched. | PASS |
| Invalid JSON types and values, nine missing fields, and malformed JSON | Reject the bad input. Seven raw and four totals rows remain. | All rejected and state matched. | PASS |
| Forced aggregate constraint failure | Roll back the associated raw insert | Zero raw rows for the failed event | PASS |
| Invalid input after a staged insert in the same transaction | Return `22023` and roll back the staged raw row and daily total | Expected `22023` appears in the log. A separate connection verified zero committed rows for the staged event. | PASS |
| Concurrent writers with the same ID | Second writer waits, first inserts once, second inserts zero. Final result is one event, one run, 74 ft. | Blocking observed, insert counts matched, and a third connection verified one event, one run, 74 ft. | PASS |
| Functional query calls | Exact values and ordering for eight functions, including empty results, ties, cutoffs, and time boundaries | 36 of 36 expected results matched | PASS |
| Query execution plans | Collect ten `EXPLAIN (ANALYZE, BUFFERS)` plans after correctness passes | Ten plans captured on 500,000 raw rows | PASS |

The base swipe fixture produced these daily totals. The query suite adds three separate fixture events for ties and UTC midnight, bringing that suite's input to ten unique events.

| Resort / day / skier | Expected runs / vertical | Actual runs / vertical |
|---|---:|---:|
| `1 / 017 / 00042` | 4 / 482 ft | 4 / 482 ft |
| `1 / 017 / 00073` | 1 / 200 ft | 1 / 200 ft |
| `1 / 018 / 00042` | 1 / 104 ft | 1 / 104 ft |
| `2 / 017 / 00042` | 1 / 344 ft | 1 / 344 ft |

## Execution-plan observations

The separate plan workload had 500,000 swipes, 428,219 daily totals, 99,312 skiers, 10 resorts, and five days. Its busy day contained 400,000 swipes. The figures below are individual local SQL executions after loading and analyzing synthetic data. Shared and temporary buffers are execution-node block counts.

| Query | Time | Scan and index | Estimated → actual rows | Shared hit / read / written | Temp read / written |
|---|---:|---|---|---:|---:|
| Skier stats | 0.086 ms | Skier-first bitmap scan and totals primary-key lookups | 6 → 9 raw swipes | 33 / 7 / 7 | 0 / 0 |
| Resort leaderboard, top 100 | 0.062 ms | Ranking index-only scan with 100 heap fetches | 100 → 100 at `Limit` | 100 / 3 / 3 | 0 / 0 |
| Visited resorts | 0.018 ms | Skier-first bitmap scan | 6 → 9 raw swipes | 12 / 0 / 0 | 0 / 0 |
| Active skiers, five-minute function | 4.803 ms | Scalar `Result` hides the internal scan | 1 → 1 result | 6,096 / 97 / 97 | 0 / 0 |
| Active skiers, five-minute underlying SELECT | 4.839 ms | Time-first bitmap scan and sort | 16,677 → 16,549 raw swipes | 6,190 / 0 / 0 | 0 / 0 |
| Active skiers, busy-day underlying SELECT | 103.460 ms | Skier-first index-only scan with 400,000 heap fetches | 400,865 → 400,000 raw swipes | 402,395 / 113 / 113 | 0 / 0 |
| Swipes per minute, five minutes | 4.107 ms | Time-first bitmap scan and hash aggregation | 10,229 → 5 buckets | 6,190 / 0 / 0 | 0 / 0 |
| Top skiers, busy day | 69.441 ms | Sequential scan, spilled hash aggregate, and top-N sort | 84,338 → 98,123 skier groups | 8,197 / 0 / 0 | 272 / 624 |
| Top resorts, busy day | 45.706 ms | Sequential scan and in-memory aggregation | 400,865 → 400,000 raw swipes | 8,197 / 0 / 0 | 0 / 0 |
| Participation, five days | 334.585 ms | Sequential scan and external merge sort | 50,000 → 50 date/resort groups | 8,200 / 0 / 0 | 1,350 / 1,356 |

Keep the current indexes. The leaderboard index serves the requested order and stops at 100 within a partition of 33,001 skiers. The skier-first and time-first indexes both supported the targeted filters. The main plan bottlenecks were aggregation and sorting over broad windows. Participation sorted all 500,000 rows and used 10,800 kB of temporary sort space. A new index would add write work, and these plans provide no evidence that it would fix those costs.

## Remaining limitations

- The fixture validates the nine-field A2 contract and PostgreSQL behavior. It uses fabricated messages and exercises no RabbitMQ transport, delivery guarantees, acknowledgements, or retries.
- The writer checks the vertical range. The A2 producer supplies the exact lift-to-vertical mapping, which the fixtures independently verify against the A2 lookup. The event omits the season ID, so persistence follows the A2 resort/day key.
- The 500,000-row workload measures read plans. Consumer throughput, latency percentiles, API behavior, and read performance during concurrent ingestion require their own runs.

## Next steps for Consumer v3

1. Bind the existing A2 message array as JSON through JDBC and call `skitrak.record_swipes` in a bounded batch transaction. Acknowledge valid deliveries, including duplicates, after commit.
2. Separate transient database failures from malformed messages. Test restart or disconnect between commit and acknowledgement, redelivery, retry/backoff, and dead-letter handling against an isolated RabbitMQ broker.
3. Connect the Stats and Metrics APIs to the tested queries. Then run the assignment load tests with the consumer, broker, and database together and record queue depth, persistence latency, and read latency under load.

Reproduce the full run with `python3 database/tests/run-swipe-contract.py --all` from the Assignment3 root. [Testing instructions](../../database/tests/README.md)
