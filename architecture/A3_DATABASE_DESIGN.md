# SkiTrak Assignment 3 database design

## Why PostgreSQL

The same workload needs atomic event ingestion, point reads, ranking and cross-skier analytics. PostgreSQL provides exact event identity and an atomic write to history and daily totals, plus SQL for time buckets, favorite lifts and distinct skiers. A key-value store could serve precomputed skier profiles efficiently but would require secondary projections and reconciliation for the other queries. SQLite remains the reproducible A2 baseline. PostgreSQL allows independent ingest nodes to read shared data and several workers to write concurrently.

## Schema and query access paths

| Relation | Columns and purpose |
| --- | --- |
| swipe_events | event_id TEXT COLLATE C primary key. resort_id, day_id and skier_id TEXT COLLATE C. lift_id, ride_time and vertical INTEGER. event_time TIMESTAMPTZ. server_id TEXT. Stores the original durable event and preserves exact case-sensitive ID equality. |
| skier_daily_totals | resort_id, day_id and skier_id TEXT COLLATE C form the primary key. run_count and total_vertical BIGINT. Stores committed totals per resort, day and skier. |
| consumer_owner | One row with a true singleton key and BIGINT generation. Used to fence writer transactions and protect restart hydration. |
| consumer_recovery_probe | One row with a true singleton key and BIGINT last_generation and nullable checked_at TIMESTAMPTZ. A fenced transaction updates it to verify write recovery without adding a swipe. |

The skier-first index on (skier_id, resort_id, event_time DESC) narrows the events read for favorite lift and last activity. The time-first index on (event_time, skier_id) helps selective windows and can cover active-skier counts. Broad windows can scan much of history and require distinct or grouped aggregation. The ranking index on (resort_id, day_id, total_vertical DESC, skier_id ASC) matches the equality filters and ordered top-N range. Skier ID breaks ranking ties, and the lowest lift ID breaks favorite-lift ties. Season remains implicit because the A2 event schema has no season field.

Each new event maintains the raw primary key and both secondary indexes. Updated totals maintain the ranking key because vertical changes. The prepared record_swipes(jsonb) function validates all nine fields, inserts only new event IDs, groups the inserted rows by resort/day/skier, and increments totals once per group in the same transaction. This makes replay safe and reduces redundant aggregate updates within a batch. Clear index benefits and their storage overhead are documented using loaded query plans and index sizes in the performance report. The report records write performance with the full schema.

<!-- page -->

## Consistency and runtime

HTTP 201 confirms RabbitMQ acceptance. The Stats API reads committed PostgreSQL rows and can briefly omit the skier's newest event. It labels this view committed and uses Cache-Control no-store. A client requiring its latest swipe can poll after persistence. The WebSocket leaderboard stays hot by applying admitted events in memory before PostgreSQL writes. Pending changes can be corrected after confirmed permanent failure. The Metrics API uses a single read-only repeatable-read snapshot across all eight functions.

Consumer v3 has independent intake, aggregation and writer pools. Lifecycle credits bound outstanding work through retries and completion. Writers share a bounded HikariCP pool. Each ingest process has a small separate read-only pool. Parameters and window sizes are bounded. Queries use prepared statements and compute current results from the relevant rows.

## Scaling, backup and recovery

Start with one PostgreSQL writer instance and scale based on transaction latency, pool waits, commits, database I/O and index maintenance. Add a read replica when query traffic warrants it and account for replica lag. Consider time partitioning and retained analytics rollups only when history scans or retention cost justify their write and operational overhead.

Back up established data before migration. For long-lived deployment, use a PostgreSQL base backup and WAL archiving with separate restore tests. Track broker persistence independently. Ownership transfer waits for shared FOR SHARE locks held through fenced writes. Restore committed IDs and daily totals from one read-only repeatable-read snapshot before consuming. RabbitMQ can replay unresolved deliveries after a crash. Backoff, circuit breaking and confirmed dead-letter handoff handle failures while exact ID deduplication preserves aggregate correctness.

**Implementation references** · [Schema](../database/sql/schema.sql) · [Queries](../database/sql/queries.sql) · [Write function](../database/sql/write.sql) · [Pipeline decisions](adr/0002-consumer-v3-pipeline.md) · [Consumer v3 operation](../consumer-v3/README.md)
