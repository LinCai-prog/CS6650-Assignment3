# SkiTrak local performance report

December 1, 2026 · CS6650 Assignment 3

## Results

Selected mixed-resort **100 events / 100 ms** and used it throughout the progressive suite. The three main workloads persisted **3,404,000** distinct swipes across their isolated databases. The highest demonstrated sustained rate was **1,300.2 unique commits/s** at an offered 1,300/s. The endurance main phase ran **30.00 minutes** at **1,040.0 unique commits/s**.

| Main workload | All persisted | Main time | HTTP/s | Commits/s | Peak queue² |
| --- | --- | --- | --- | --- | --- |
| Baseline | 500,000 | 13.00 min | 600.0 | 600.1 | 71 |
| Stress | 1,000,000 | 16.14 min | 999.6 | 999.6 | 125 |
| Endurance | 1,904,000 | 30.00 min | 1,040.0 | 1,040.0 | 130 |

² Sum of ready and unacknowledged swipes across ten resort queues at the highest sampled total. All persisted counts include 32,000 warmup swipes. Rate and main duration exclude warmup, post-send drain and verification.

## Hardware and topology

MacBook Pro Apple M6 (Mac18,1), 12 cores, 16 GB RAM, macOS 27.0 build 26A8425, arm64. A Corretto 11.0.32.1 client ran on macOS. NGINX routed HTTP and WebSockets to two Tomcat 9 ingest containers. Consumer v3 ran in its own Temurin 17.0.21 JVM. PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1) and RabbitMQ 4.4.0 used fresh, separate Docker volumes per run. Docker Desktop gave the Linux guest 12 CPUs and 7.75 GiB RAM.

The laptop shared CPU and storage among the load generator, proxy and services. Measurements use local network paths, warm filesystem caches, and independent uniform choices of skier, lift, resort and ride time. They characterize this configuration and are a lower bound on capacity established by the offered rates. Cloud latency, loss, broker failover, and seasonal or skewed production demand remain unmeasured.

## Configuration held fixed

| Component | Settings |
| --- | --- |
| Load client | 32 warmup workers at 300/s, 96 main workers, HTTP/1.1, 16 s WebSocket drain |
| Consumer | 4 intake, 4 aggregation, 4 writer workers, 12,000 global lifecycle, 1,200 per resort and prefetch, 24,000 publication credits |
| Pool and ACK | 6 writer connections, 4 read connections per ingest, 2 s checkout, cumulative ACK up to 64 tags or 50 ms |
| Retry and breaker | 6 total attempts or 30 s, exponential 100 ms to a 5 s cap, 3 failure threshold, 2 s cooldown |
| PostgreSQL | 128 MiB shared_buffers, 4 MiB work_mem, 100 max connections, fsync and synchronous_commit on, pg_stat_statements and track_io_timing |

<!-- page -->

## Batch size and timer comparison

| Target events / ms | Commits/s | Actual mean / max | Time / size flushes | Buffer mean ms | JDBC p95 ≤ ms |
| --- | --- | --- | --- | --- | --- |
| 100 / 100 | 599.8 | 61.3 / 72 | 1,076 / 0 | 50.52 | 8.19 |
| 500 / 100 | 599.7 | 61.3 / 82 | 1,076 / 0 | 50.61 | 8.19 |
| 1,000 / 500 | 599.5 | 301.3 / 306 | 219 / 0 | 250.61 | 32.77 |
| 5,000 / 500 | 600.4 | 301.7 / 315 | 219 / 0 | 250.78 | 32.77 |
| 5,000 / 1,000 | 601.1 | 601.6 / 606 | 110 / 0 | 500.96 | 32.77 |

Each profile ran 100,000 swipes, with 32,000 warmup swipes at 300/s and 68,000 measured swipes at 600/s. Eligible runs sustained at least 98% of the offered rate without meaningful queue growth, retries, or breaker activation. Among runs within 2% of the fastest commit rate, the lowest sum of mean buffer wait and the JDBC p95 upper bound won. Each profile ran once.

The chosen profile averaged 61.3 events per realized batch and 50.52 ms in the buffer. At 600/s, a 500 ms timer collects roughly 300 events, so batches flush well below the 5,000-event target.

![Figure 1. Same offered rate, measured commits, buffer wait, JDBC bounds and batch sizes. Green denotes the selected profile.](graphs/batch-comparison.png)

<!-- page -->

## Baseline, stress, and capacity probe

| Target / suite | Commits/s | HTTP p50 / p95 / p99 ms | JDBC p50 / p95 / p99 ≤ ms | Queue p95 / max |
| --- | --- | --- | --- | --- |
| 600 / baseline | 600.1 | 1.09 / 2.12 / 3.08 | 4.10 / 8.19 / 16.38 | 64 / 71 |
| 1,000 / stress | 999.6 | 1.01 / 1.80 / 2.75 | 8.19 / 16.38 / 16.38 | 103 / 125 |
| 1,040 / endurance | 1,040.0 | 0.96 / 1.88 / 3.31 | 8.19 / 16.38 / 32.77 | 109 / 130 |
| 1,300 / step | 1,300.2 | 0.97 / 1.68 / 2.60 | 4.10 / 4.10 / 8.19 | 110 / 116 |

![Figure 2. Main-phase load steps. Rate and tail latency show where performance changed under the tested load.](graphs/degradation.png)

HTTP samples cover successful swipes including any retry delay. JDBC histograms report upper bounds per batch transaction. The buffer and writer timing metrics are kept separately. These distributions cover different parts of the pipeline.

| Workload | Buffer mean ms | Writer mean ms | Checkout mean ms | WS p95 push ms | WS source p95 ms |
| --- | --- | --- | --- | --- | --- |
| Baseline | 50.89 | 0.78 | 0.00 | 2.00 | 3.00 |
| Stress | 48.88 | 0.26 | 0.00 | 1.00 | 2.00 |
| Endurance | 47.38 | 0.12 | 0.00 | 1.00 | 3.00 |

<!-- page -->

## Resources and stability

| Workload | PG CPU mean / p95¹ | PG memory peak MiB | Calls/s | Buffer hit % | PG I/O read / write MiB |
| --- | --- | --- | --- | --- | --- |
| Baseline | 5.3 / 7.9 | 180.5 | 41.0 | 99.932 | 62.2 / 185.5 |
| Stress | 5.5 / 9.4 | 202.2 | 42.6 | 97.754 | 4,217.0 / 4,083.5 |
| Endurance | 8.6 / 15.9 | 218.1 | 44.0 | 94.067 | 22,162.6 / 21,406.3 |

¹ CPU percentages use 100% per core. PostgreSQL I/O uses instance read/write counters. Buffered writes and WAL also appear in Docker block I/O and the disk samples. A zero in one counter can coexist with storage activity in another. Top-level PostgreSQL statement-call totals include the monitoring overhead.

| Workload | PG active / total | Hikari active / waiting | Lock waiters peak | Long lock waits |
| --- | --- | --- | --- | --- |
| Baseline | 1 / 6 | 1 / 0 | 0 | None ≥200 ms logged |
| Stress | 1 / 7 | 1 / 0 | 0 | None ≥200 ms logged |
| Endurance | 1 / 6 | 1 / 0 | 0 | None ≥200 ms logged |

500,000 persisted payloads matched the accepted event IDs, and 393,388 daily totals matched independently calculated values. Both ingest hosts returned the expected standings for all ten resorts. RabbitMQ drained all ten queues. Sampled total peak depth was 71 (19 at one resort). An average ACK frame covered 5.81 deliveries, and the largest resolved ACK gap was 0.00 ms. Peak sampled local prefetch use was 1.4%. Database write retries: 0. Confirmed DLQ handoffs: 0. Reported WebSocket gaps: 0 across 1,644 delivered changes.

1,000,000 persisted payloads matched the accepted event IDs, and 632,311 daily totals matched independently calculated values. Both ingest hosts returned the expected standings for all ten resorts. RabbitMQ drained all ten queues. Sampled total peak depth was 125 (26 at one resort). An average ACK frame covered 9.18 deliveries, and the largest resolved ACK gap was 0.00 ms. Peak sampled local prefetch use was 2.1%. Database write retries: 0. Confirmed DLQ handoffs: 0. Reported WebSocket gaps: 0 across 1,953 delivered changes.

1,904,000 persisted payloads matched the accepted event IDs, and 851,309 daily totals matched independently calculated values. Both ingest hosts returned the expected standings for all ten resorts. RabbitMQ drained all ten queues. Sampled total peak depth was 130 (25 at one resort). An average ACK frame covered 9.51 deliveries, and the largest resolved ACK gap was 0.00 ms. Peak sampled local prefetch use was 2.2%. Database write retries: 0. Confirmed DLQ handoffs: 0. Reported WebSocket gaps: 0 across 2,413 delivered changes.

Consumer working set moved from a first-decile median of 369.3 MiB to a last-decile median of 1054.7 MiB during endurance. The warmup and main phase consumed 1,904,000 distinct event IDs, which the exact HashSet retains. JVM runtime and caches also contribute. This finite run can show drift and exhaustion under the measured workload. It does not establish a heap leak or prove that retained heap is bounded over longer runs.

<!-- page -->

## Baseline write-path evidence

![Two-second consumer samples and one-second broker management samples. The vertical line marks the start of the main phase.](graphs/baseline-write-path.png)

Main depth p95 64 events, median first and last quarters 51 and 50. Maximum sampled completed but unacknowledged deliveries in one resort 14. Final outstanding and unresolved event counts were zero.

<!-- page -->

## Baseline database and process evidence

![Five-second container/client samples, two-second PostgreSQL samples, and 30-second disk samples. CPU values are one-core percentages. The host JVM uses RSS.](graphs/baseline-resources.png)

The largest sampled client RSS was 319.2 MiB. Database block-hit ratio over the main phase was 99.932%.

<!-- page -->

## Stress write-path evidence

![Two-second consumer samples and one-second broker management samples. The vertical line marks the start of the main phase.](graphs/stress-write-path.png)

Main depth p95 103 events, median first and last quarters 79 and 82. Maximum sampled completed but unacknowledged deliveries in one resort 20. Final outstanding and unresolved event counts were zero.

<!-- page -->

## Stress database and process evidence

![Five-second container/client samples, two-second PostgreSQL samples, and 30-second disk samples. CPU values are one-core percentages. The host JVM uses RSS.](graphs/stress-resources.png)

The largest sampled client RSS was 377.4 MiB. Database block-hit ratio over the main phase was 97.754%.

<!-- page -->

## Endurance write-path evidence

![Two-second consumer samples and one-second broker management samples. The vertical line marks the start of the main phase.](graphs/endurance-write-path.png)

Main depth p95 109 events, median first and last quarters 79 and 90. Maximum sampled completed but unacknowledged deliveries in one resort 20. Final outstanding and unresolved event counts were zero.

<!-- page -->

## Endurance database and process evidence

![Five-second container/client samples, two-second PostgreSQL samples, and 30-second disk samples. CPU values are one-core percentages. The host JVM uses RSS.](graphs/endurance-resources.png)

The largest sampled client RSS was 558.1 MiB. Database block-hit ratio over the main phase was 94.067%.

<!-- page -->

## Core and analytics query latency

| Query | Target | Baseline p50 / p95 / p99 ms | Stress p50 / p95 / p99 ms | Endurance p50 / p95 / p99 ms |
| --- | --- | --- | --- | --- |
| Skier stats | <200 ms | 0.29 / 0.34 / 0.35 | 0.39 / 0.45 / 0.66 | 0.55 / 0.84 / 0.96 |
| Resort leaderboard, top 100 | <100 ms | 0.16 / 0.20 / 0.21 | 0.34 / 0.48 / 0.61 | 0.13 / 0.28 / 0.38 |
| Visited resorts | <50 ms | 0.08 / 0.10 / 0.13 | 0.09 / 0.12 / 0.13 | 0.10 / 0.13 / 0.15 |
| Active skiers, last 60s | <500 ms | 5.71 / 5.96 / 6.03 | 10.06 / 10.47 / 11.38 | 8.32 / 10.02 / 10.04 |
| Active skiers, full window | <500 ms | 72.77 / 75.33 / 76.06 | 153.86 / 158.33 / 161.50 | 329.60 / 363.77 / 370.72 |
| Swipe rate, per minute | — | 37.67 / 39.03 / 40.97 | 82.98 / 87.35 / 91.59 | 173.73 / 189.79 / 211.03 |
| Top skiers | — | 120.73 / 130.79 / 134.83 | 286.98 / 304.23 / 312.04 | 1469.71 / 1642.14 / 1737.71 |
| Top resorts | — | 34.19 / 35.26 / 36.22 | 68.84 / 70.37 / 71.27 | 143.34 / 153.95 / 167.79 |
| Skier participation | — | 310.37 / 314.26 / 316.13 | 693.94 / 712.33 / 716.68 | 1405.86 / 1515.50 / 1589.51 |

![Warm post-drain SQL latency. Each query ran 25 times after one warm call. Short and full active-skier windows use the same SQL function and cover different data volumes.](graphs/query-latency.png)

<!-- page -->

## Stats and Metrics API round trips

| Workload | HTTP Stats p50/p95/p99 ms | HTTP Metrics p50/p95/p99 ms |
| --- | --- | --- |
| Baseline | 2.05 / 3.26 / 3.33 | 597.27 / 705.51 / 705.51 |
| Stress | 2.03 / 5.69 / 87.29 | 1331.61 / 1414.75 / 1414.75 |
| Endurance | 2.24 / 4.34 / 7.48 | 3564.35 / 3759.39 / 3759.39 |

The Stats API timing used 25 calls and the Metrics API used 12. The combined endpoint serially runs the core and analytics queries inside one snapshot. These warm round trips include local transport and response decoding after writes drained.

## Stats API functional validation and consistency

In the deterministic Stage 7 integration test, the ingest server accepted a new swipe for skier 42 while the consumer was stopped. With the swipe still queued, the Stats API returned the last committed totals of **4 runs and 752 total vertical**.

```http
GET /server-v2/skiers/42/stats
```

```json
{
  "skierId": "42",
  "consistency": "committed",
  "totalRuns": 4,
  "totalVertical": 752,
  "perResortDay": [
    {
      "resortId": "1",
      "dayId": "17",
      "totalRuns": 3,
      "totalVertical": 408,
      "favoriteLift": 1
    },
    {
      "resortId": "2",
      "dayId": "18",
      "totalRuns": 1,
      "totalVertical": 344,
      "favoriteLift": 3
    }
  ]
}
```

After the consumer restarted and the queue drained, the same standalone route returned **5 runs and 1,025 total vertical**. The integration test verified that the entire response matched the Metrics API `skierStats` object saved for both second and minute buckets.

**Read-your-own-writes trade-off.** The Stats API reads committed PostgreSQL data. With write-behind, a skier's immediate read can still show the previous totals after ingest accepts a swipe. The swipe appears in Stats after its batch commits.

[Saved response while stopped](../../stage7/runs/20261201T202526Z-17b149/deterministic/live-and-recovery.json#L140) · [Saved Metrics API responses](../../stage7/runs/20261201T202526Z-17b149/deterministic/metrics.json#L9) · [Integration assertions](../../../load-tests/integration.py#L258-L288)

<!-- page -->

## Query plans and index tradeoffs

| Query | Plan evidence | Exec ms |
| --- | --- | --- |
| Skier stats | Bitmap Heap Scan, swipe_events_skier_resort_idx, skier_daily_totals_pkey | 0.35 |
| Resort leaderboard, top 100 | skier_daily_totals_rank_idx | 0.05 |
| Visited resorts | swipe_events_skier_resort_idx | 0.05 |
| Active skiers, last 60s | swipe_events_time_skier_idx | 13.38 |
| Active skiers, full window | swipe_events_skier_resort_idx | 169.84 |

Full EXPLAIN JSON retains scan type, actual and planned rows, buffer hits, reads, temp I/O, planning and execution time. The hot skier probes use the skier-first index. The top-100 query's composite index matches its equality and sort keys. Selectivity and visibility map state affect when a time-leading index pays off. The active-skier plan is the direct SQL equivalent of the scalar function, to expose its inner node.

<!-- page -->

## Index size and write cost

Index statistics after the largest workload, before timed reads:

| Index | Recorded scans | Index MiB |
| --- | --- | --- |
| consumer_owner_pkey | 21,848 | 0.0 |
| consumer_recovery_probe_pkey | 1 | 0.0 |
| skier_daily_totals_pkey | 1,903,917 | 37.6 |
| skier_daily_totals_rank_idx | 1 | 57.1 |
| swipe_events_pkey | 1,904,001 | 138.6 |
| swipe_events_skier_resort_idx | 3 | 74.9 |
| swipe_events_time_skier_idx | 9 | 55.3 |

Every unique insert updates the raw primary key and secondary indexes. Changes to vertical also update the ranking index. The measured write profile includes this maintenance. Index bytes measure storage, while a paired run with indexes removed would be needed to isolate their throughput cost.

## Optimization scope

The benchmarks used prepared queries, indexes, and connection pools. The APIs query committed data directly, with no result cache or materialized analytics view. The load client paced requests to configured rates. Broker queue limits and consumer admission bound outstanding work. The ingest HTTP path has no request-rate limiter.

## Benchmark evidence

The repository includes the measured summaries, SQL plans, logs, and exact payload hash comparisons. The full per-swipe CSV exports and archived binaries remain in the local evidence directory.

[Stage 7 integration results](../../stage7/README.md) · [Final integration log](../../stage7/12-final-local-integration.log) · [Benchmark evidence index](README.md) · [Run and plot commands](../../../load-tests/README.md)

[Baseline summary](baseline-b100-f100-003245-7b8f/summary.json) · [Stress summary](stress-b100-f100-004833-c25b/summary.json) · [Endurance summary](endurance-b100-f100-011201-51a9/summary.json)

[Compose settings](../../../deployment/assignment3.compose.yaml) · [PostgreSQL benchmark settings](../../../monitoring/postgres-benchmark.compose.yaml) · [Batch profiles](../../../load-tests/profiles.json) · [Circuit breaker defaults](../../../consumer-v3/src/main/java/skitrak/consumer/v3/ConsumerApplication.java#L52-L54) · [AI usage](../../../AI_USAGE.md)

1 failed benchmark attempt(s) are included in the [session notes](README.md).

## AWS scope

The supplied A3 brief and rubric specify workloads and evidence without requiring EC2, RDS, or an ALB. A2 explicitly required EC2 and ALB evidence. A3 calls for preserving the A2 leaderboard behavior. No additional cloud experiment is required by the supplied A3 text. No AWS resource was accessed or changed.

<!-- page -->

## Baseline Metrics API client log

![Screenshot of the Java load client's actual HTTP 200 response, displayed as an excerpt.](baseline-b100-f100-003245-7b8f/metrics-api-log.png)

[Full client log](baseline-b100-f100-003245-7b8f/client.log) · [Metrics API JSON](baseline-b100-f100-003245-7b8f/persisted_metrics_full.json) · [Benchmark configuration](baseline-b100-f100-003245-7b8f/environment.json)

<!-- page -->

## Stress Metrics API client log

![Screenshot of the Java load client's actual HTTP 200 response, displayed as an excerpt.](stress-b100-f100-004833-c25b/metrics-api-log.png)

[Full client log](stress-b100-f100-004833-c25b/client.log) · [Metrics API JSON](stress-b100-f100-004833-c25b/persisted_metrics_full.json) · [Benchmark configuration](stress-b100-f100-004833-c25b/environment.json)

<!-- page -->

## Endurance Metrics API client log

![Screenshot of the Java load client's actual HTTP 200 response, displayed as an excerpt.](endurance-b100-f100-011201-51a9/metrics-api-log.png)

[Full client log](endurance-b100-f100-011201-51a9/client.log) · [Metrics API JSON](endurance-b100-f100-011201-51a9/persisted_metrics_full.json) · [Benchmark configuration](endurance-b100-f100-011201-51a9/environment.json)

<!-- page -->

## Bottleneck investigation

The write path kept pace through the 1M stress run without growing RabbitMQ backlog, sampled Hikari waiters, or sustained PostgreSQL lock waits. The size-100 and size-500 profiles at a 100 ms timer were practically tied at 600/s. Their selection scores differed by under 0.1 ms in a single trial. The strongest evidence favors a 100 ms timer. The smaller batch is the selected configuration for this workload, rather than a claim that it will win a repeated test at every rate.

The broad participation query was the main observed read bottleneck. Warm p95 increased from 314.3 ms at 500K to 712.3 ms at 1M. At 1M, its scan returned 1,000,000 rows against 1,000,085 estimated. The aggregate returned ten resort/date groups against 979,156 estimated, and the sort wrote 2,716 temporary PostgreSQL blocks. A separate read-only EXPLAIN with session-local 32 MiB work_mem removed the baseline spill, but the 1M run still wrote 2,692 blocks. This suggests the input volume and ordering work remain important. The deployed 4 MiB work_mem stayed unchanged. Increasing it globally would increase possible memory use across concurrent sorts and sessions.

The core lookups stayed selective. At 1M the top-100 plan fetched 100 ordered rows via the ranking index. The recent active-skier plan used the time-first index for 59,998 matching events versus 36,193 estimated. The full-window active count instead scanned the skier-first index in skier order without the explicit sort found in the recent-window plan. These access paths justify keeping the indexes. Broad participation and top-skier aggregation deserve a separate read-side design if their loading pattern becomes frequent. This benchmark changed batch settings and added measurement only.

The steady probe reached 1,300.2 unique commits/s for a 100-second main phase after warmup. It hit the 100-event size trigger on 1,243 of 1,249 sampled batches. Sampled RabbitMQ CPU averaged 71.6% of one core, ahead of the other services. The probe had zero ready backlog in the samples and zero Hikari waiting threads. This identifies a service to watch at higher rates and gives no evidence that it saturated here. The probe's fresh, smaller dataset also limits direct causal comparison with the 1M stress run. The report gives the highest demonstrated sustained rate, with no claim about the hardware ceiling.

During endurance, PostgreSQL's buffer hit ratio fell from 99.97% in main minutes 1–6 to 89.58% in minutes 24–29. Instance read and write counters rose from 0.07 and 0.27 MiB/s to 23.14 and 22.09 MiB/s, respectively (intervals bounded by the nearest two-second samples). The end-of-send read-only snapshot attributes 729,587 block reads to the event primary key, 676,619 to the skier-first index, and 557,924 to the daily ranking index. The time-leading index read 21 blocks. The workload wrote random IDs and skiers and monotonically advancing event times. The block counts and the growing data set are consistent with random leaf pages cycling through the fixed 128 MiB PostgreSQL shared buffers. These counters measure PostgreSQL I/O operations and can be served from the guest or host cache. They do not directly measure physical SSD throughput. [I/O snapshot](endurance-b100-f100-011201-51a9/io-attribution.log) · [SQL](endurance-b100-f100-011201-51a9/io-attribution.sql)

At 1.904M rows, the slowest warm analytic queries were top skiers (1,642.1 ms p95) and participation (1,515.5 ms p95). The captured top-skier plan performed 792,173 shared block reads while scanning the skier-first index across the history. Participation wrote 10,280 temporary blocks at the deployed 4 MiB work_mem, and 5,125 in the session-local diagnostic at 32 MiB. The combined warm Metrics API reached 3.76 s p95 at this volume. The four core targets still passed, including the full-window active count at 363.8 ms p95. The endurance database occupied 634.3 MiB after drain and the run generated 2.38 GiB of WAL. One-core RabbitMQ CPU, queue depth, and PostgreSQL I/O should be evaluated separately. These results did not justify changing the production schema, PostgreSQL memory settings or writer count.
