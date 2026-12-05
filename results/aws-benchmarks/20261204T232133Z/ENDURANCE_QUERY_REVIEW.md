# AWS endurance post-drain query review

These are warm PostgreSQL psql timings on the live AWS PostgreSQL 17.12 host after 1,369,400 endurance swipes drained. HTTP measurements include the trip from the Mac through the AWS ALB. The run reused the AWS database, which also retained earlier benchmark days. The endurance analytics window selected only its 1,369,400 swipes.

| Required core SQL query | Samples | p50 / p95 / p99 ms | A3 target | Measured comparison |
| --- | ---: | ---: | ---: | --- |
| Skier stats | 20 | 0.949 / 1.083 / 1.313 | <200 ms | Met in the tested probes |
| Resort top 100 | 12 | 0.578 / 0.996 / 0.996 | <100 ms | Met in the tested probes |
| Visited resorts | 20 | 0.238 / 0.312 / 0.334 | <50 ms | Met in the tested probes |
| Active skiers, last 60 seconds | 12 | 23.551 / 27.745 / 27.745 | <500 ms | Met at the narrow window |
| Active skiers, full endurance window | 7 | 851.057 / 954.988 / 954.988 | <500 ms | Missed for this window |

Standalone Stats HTTP p50, p95 and p99 were 34.21, 98.86 and 101.93 ms over 20 probes. The full-window active-skier plan scanned 1,369,400 matching rows in skier index order and took 922.5 ms. The 60-second plan used the time/skier index, processed 40,040 matching rows and took 32.2 ms.

## Combined Metrics API

The absolute HTTP round trips for five full-window requests produced p50 7.287 s and p95 7.785 s. The nearest-rank p95 and p99 are both the maximum of this five-observation sample. The system did not log a per-subquery span for each HTTP response. These standalone psql measurements and separately executed plans identify the costly SQL parts. Their percentiles cannot be added to reconstruct the HTTP percentile.

| AWS analytics query | SQL p50 / p95 / p99 ms | One EXPLAIN execution | Plan evidence |
| --- | ---: | ---: | --- |
| Swipe rate by minute | 409.45 / 418.66 / 418.66 | 679.78 ms | Time-leading index-only scan processed 1,369,400 rows. The sort wrote 2,021 temp blocks. |
| Top skiers | 998.47 / 1,018.91 / 1,018.91 | 1,102.70 ms | Sequential scan and grouped aggregation processed 1,369,400 events. The plan wrote 2,437 temp blocks. |
| Top resorts | 508.09 / 555.36 / 555.36 | 620.36 ms | Sequential scan grouped 1,369,400 swipes into ten resorts. No temp blocks were reported. |
| Skier participation | 4,081.74 / 4,578.68 / 4,578.68 | 4,343.40 ms | A sequential scan fed a sort over 1,369,400 events. It wrote 7,397 temp blocks. The final aggregation returned ten groups, compared with an estimate of 1,275,959. |

The participation sort was the largest measured standalone SQL cost. Broad active count also crossed its target. No API settings or index changes were made during the benchmarks. [Corrected query timings and plans](endurance/queries/summary.json) · [Initial query attempt](endurance/queries-first-attempt/summary.json)

## HTTP 400 diagnosis

The first post-drain query harness emitted UTC offsets as the valid URL encoding `%2B00%3A00`, which decodes to `+00:00`. The deployed endpoint reported `startTime must be an ISO-8601 instant`. Its Java 11 parser rejected the decoded offset at character 19. The same request ending in `Z` returned HTTP 200 in the AWS A/B check. Local Corretto 11 independently decoded both inputs, rejected the offset form and parsed the `Z` form. The corrected query harness sends `Z` without modifying the API. An unrelated reset interrupted two read-only SSH commands in the first attempt. The corrected run used a multiplexed read-only SSH session and completed all queries. [Rejected HTTP response](metrics-timestamp-%252B00%253A00.txt) · [Successful HTTP response](metrics-timestamp-Z.txt) · [Local Java probe](timestamp-parser-jdk11.log)

## Query window size and optimization trade-offs

The 60-second active-skier query processed 40,040 actual rows through the time/skier index, compared with 11,180 estimated rows. It sorted the matching skier IDs without spilling in the saved plan. The full-window query visited 1,369,400 matching rows in skier order and produced a p95 of 954.99 ms. The skier-first index avoided an explicit sort in that plan, but the query still traversed the broad matching range and read 15,022 shared blocks. The observed trade-off is about selectivity and how much data must be read and deduplicated. Narrow query performance does not imply that the full-window target is satisfied. [60-second plan](endurance/queries/active_skiers_60s-plan.json) · [Full-window plan](endurance/queries/active_skiers_full-plan.json)

- **Session-level work_mem.** A later read-only comparison could measure an analytics session with a higher work_mem and compare temporary I/O, query time and row estimates. A higher setting can reduce the participation sort spill. PostgreSQL can allocate that amount separately for multiple operations and concurrent sessions, which can compete with writes and the OS cache. The prior local session experiment is separate evidence and does not establish the AWS effect. [PostgreSQL 17 memory settings](https://www.postgresql.org/docs/17/runtime-config-resource.html)
- **Targeted indexing.** The deployed time-leading index helped the 60-second analysis, and the skier-leading index let the full window scan in skier order. An ordering index for UTC activity date, resort and skier could reduce sort work for participation. Its ordering may be a poor fit for arbitrary timestamp filters, and full-range analysis still needs to visit a broad result set. Maintaining another index would add storage, WAL and write work. Test the candidate with comparable EXPLAIN plans and write-load measurements before adoption. [PostgreSQL 17 indexing](https://www.postgresql.org/docs/17/indexes-intro.html)
- **Incremental pre-aggregation.** A UTC activity-date, resort and skier rollup can make complete-day participation read fewer rows and can retain exact counts. For partial-day or multi-day distinct counts, combine exact membership or the correct boundary events. Adding daily distinct counts would count repeat skiers more than once. Existing ski day IDs are not the same field as UTC calendar dates. Synchronous rollups add write amplification and must stay idempotent. Asynchronous rollups trade freshness for a smaller write transaction. [Participation query](../../../database/sql/queries.sql)
- **Materialized views.** A materialized UTC participation summary would improve repeat reads over stable windows. Refresh work consumes database I/O, and results can lag between refreshes. PostgreSQL concurrent refresh permits reads during refresh and requires a suitable unique index on a populated view. Filter arbitrary time windows with explicit semantics or use the raw events at partial-day boundaries. [PostgreSQL 17 concurrent refresh requirements](https://www.postgresql.org/docs/17/sql-refreshmaterializedview.html)

These are design alternatives for review after the benchmark suite. No SQL, database index, server setting, or tested application configuration was changed in response to the query timings.
