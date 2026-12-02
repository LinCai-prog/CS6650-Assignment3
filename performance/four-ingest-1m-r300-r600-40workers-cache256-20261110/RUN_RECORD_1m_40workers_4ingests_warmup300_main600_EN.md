# Four Ingests: 1M Swipes: 300/s Warmup, 600/s Main, 40 Consumer Workers

**Result: PASS for the configured rate-controlled workload.** Every sampled resort queue stayed below 1,000, mean consumer lag was 24.951 ms, all 1,000,000 unique events were aggregated, and no new dead letters appeared. Maximum lag is recorded separately and is not the acceptance gate.

## Configuration and scope

- Run: `four-ingest-1m-r300-r600-40workers-cache256-20261110`; traffic start 2026-11-10T12:56:08.270335-08:00; persistence verification 2026-11-10T13:25:18.569959-08:00, America/Los_Angeles.
- 1,000,000 swipes: 32,000 warmup with 64 client threads, then 968,000 main with 512 threads.
- Phase input limits: warmup300/s, main600/s across all four ingests; warmup is included in all acceptance metrics. Actual main offered rate 596.420/s; overall HTTP throughput 577.840/s.
- Client → ALB → four ingest hosts → ten resort queues → one processing host → RabbitMQ broadcast backplane → subscribers connected to ingest hosts.
- 40 configured consumer workers; ten ordered resort subscriptions feed a single SQLite writer. Worker count does not equal database writer count.
- SQLite cache: 256 MiB (SQLITE_CACHE_KIB=262144).
- Prefetch 50; DB batch size 50 / wait 5 ms; ACK batch 25 / flush 5 ms; ingest channel pool 32. SQLite FULL durability retained.
- Existing database and dead letters retained; pre-run database backup saved. Services were checked before/after, with code and tuning unchanged during traffic.
- Direct queue monitoring every second; first observed per-resort Ready + Unacked >1,000 stops the producer. No trigger occurred.
- This is a rate-controlled 1M workload; it does not establish unlimited-input capacity. Differences in input rates and run lengths prevent attributing performance differences to ingest count alone.

## Phase rates

Warmup is included in event counts, queue monitoring, all consumer-lag statistics and loss checks. Actual offered rate: warmup 298.434/s, main 596.420/s. Per-phase counts and target checks are retained in phase-rate-verification.json.

## Client output

| Metric | Result |
|---|---:|
| Recorded requests | 1,000,000 |
| Final statuses | {'201': 1000000} |
| HTTP runtime, excluding subscription startup and drain | 1730.60 seconds |
| HTTP mean / P95 / P99 | 59.214 / 98.389 / 153.036 ms |
| Logged retry triggers | 132 |
| Intermediate HTTP retry statuses | {'502': 1} |
| Duplicate deliveries skipped | 10 |

[Unedited client output](/Users/lincai/Desktop/CS6650/Assignment2/performance/four-ingest-1m-r300-r600-40workers-cache256-20261110/client-output_1m_40workers_4ingests_warmup300_main600.log); [per-request CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/four-ingest-1m-r300-r600-40workers-cache256-20261110/swipe_metrics_full.csv). Client output SHA-256: `4876a070a534ec7ae35eac852d44dbfdd4adf2de58e89c6be15c5e1513d62d5e`.

![Queue depth and cumulative average lag](/Users/lincai/Desktop/CS6650/Assignment2/performance/four-ingest-1m-r300-r600-40workers-cache256-20261110/queue-and-average-lag.png)

## Queue depth and rates

Depth is Ready + Unacked. One-second samples cover all HTTP traffic; maximum observed sample gap 1.031 seconds. Sampling does not establish an unsampled instantaneous maximum. Means use a time-weighted zero-order hold through persistence verification, including drain.

| Resort | Sampled peak | Time-weighted mean |
|---|---:|---:|
| resort.1 | 112 | 2.040 |
| resort.2 | 110 | 1.933 |
| resort.3 | 124 | 2.006 |
| resort.4 | 111 | 1.847 |
| resort.5 | 104 | 2.077 |
| resort.6 | 110 | 1.943 |
| resort.7 | 110 | 1.975 |
| resort.8 | 117 | 2.060 |
| resort.9 | 133 | 1.963 |
| resort.10 | 131 | 1.971 |

Aggregate queue peak 1,151; mean 19.815. The 1,000 limit applies separately to each resort, not the aggregate. Final resort queues and pending outbox are all zero.

RabbitMQ management rate estimates below are summed across resorts; their approximately five-second windows differ from the direct depth sampling.

| Broker rate | Weighted mean messages/s | Sampled peak messages/s |
|---|---:|---:|
| producerRate | 574.122 | 657.200 |
| consumerAckRate | 572.455 | 776.000 |
| deliveryRate | 572.455 | 677.200 |

## Consumer lag and event completeness

| Metric | Result |
|---|---:|
| Mean consumer lag | **24.951 ms** |
| P95 / P99 histogram upper bounds | 19 / 748 ms |
| Maximum consumer lag, reference | 2101 ms |
| Lag / histogram samples | 1,000,000 / 1,000,000 |
| Database unique events | 6,507,212 → 7,507,212 |
| Event IDs independently matched to database | 1,000,000 / 1,000,000 |
| New dead letters | 0 |

Consumer lag measures ingest event creation to the start of the event's SQL, counted after successful commit for fresh IDs. It includes queueing and writer waiting; subsequent commit, ACK and WebSocket transmission are outside this metric.

| Stage | Samples | Mean ms | Maximum ms | Invalid |
|---|---:|---:|---:|---:|
| source-to-receive | 1,000,000 | 5.557 | 1433.211 | 0 |
| receive-to-sql | 1,000,000 | 19.892 | 2100.156 | 0 |

Source-to-receive uses cross-host wall clocks and ends at the application delivery callback. Receive-to-SQL uses a monotonic clock and includes scheduling, parsing, batch and writer waiting. Missing receipt samples: 0. Stage maxima can belong to different events and must not be added. Legacy lag truncates to integer milliseconds; split stages retain submillisecond precision.

## Routing and real leaderboard evidence

Thirty-two independent cookie-free ALB health connections observed all four ingests: counts are recorded in alb-four-target-probe.json. Actual backend access logs show the swipe distribution below. AWS target configuration and native CloudWatch metrics were not exported through an authenticated API.

| Host | Swipe POST attempts | Status counts |
|---|---:|---|
| ingest-1 | 250,000 | {'201': 250000} |
| ingest-2 | 250,003 | {'201': 250003} |
| ingest-4 | 250,004 | {'201': 250004} |
| ingest-3 | 250,003 | {'201': 250003} |

Attempts include retries and can exceed unique event count. All four ingest hosts were active targets; the actual per-host POST counts are shown above.

- Database standings changes: 237; subscriber update frames: 236; distinct versions: 236; counts match: False.
- Database versions advanced 237 times, while the benchmark subscriber recorded 236 distinct changed-update frames. The one-count difference is unresolved in the retained frame-count evidence; all ten final snapshots matched the database. This proves real updates and correct final standings, but does not prove receipt of every intermediate version.
- Invalid payloads: 0; duplicate/older versions: 0.
- Post-load read-only WebSocket subscriptions received actual snapshots for all ten resorts. Each version and top-10 skier/vertical value matched an independent SQL query. Recorded connection owners: ['ingest@ip-172-31-33-9.us-west-2.compute.internal', 'ingest@ip-172-31-34-89.us-west-2.compute.internal', 'ingest@ip-172-31-42-103.us-west-2.compute.internal', 'ingest@ip-172-31-44-212.us-west-2.compute.internal'].
- Raw frames and expected database standings are retained. These checks created no additional swipes. Previous-run screenshots are not relabeled as this run.

## System output

| Host | Mean CPU busy | Mean I/O wait | Peak process RSS MiB | RX / TX MiB |
|---|---:|---:|---:|---:|
| ingest-1 | 3.64% | 0.02% | 221.7 | 150.5 / 173.8 |
| rabbitmq | 36.42% | 0.04% | 200.2 | 484.6 / 556.5 |
| consumer | 19.06% | 14.99% | 389.0 | 429.1 / 93.6 |
| ingest-2 | 4.80% | 0.02% | 208.5 | 150.6 / 173.8 |
| ingest-4 | 4.18% | 0.02% | 174.5 | 150.6 / 173.8 |
| ingest-3 | 3.06% | 0.02% | 175.5 | 150.6 / 173.9 |

Host summaries include setup and drain; exact per-host windows are retained. Processing NVMe limit-counter increases: volume IOPS 83.294066 s; volume throughput 1.674491 s; instance IOPS 0.000000 s; instance throughput 0.000000 s. These cumulative counters do not attribute individual lag spikes.

## User-provided console screenshots

Original PNGs were copied byte-for-byte from the temporary capture locations. Local capture times use America/Los_Angeles; source paths and SHA-256 checksums are recorded in screenshots/manifest.json.

### RabbitMQ resort.1 - November 10, 13:25:04 PST

This last-ten-minute view was captured near the end of the main phase. Ready=0, Unacked=0 and Total=0 at capture; rolling displayed rates were publish55/s, delivery53/s and ACK53/s. It covers one resort and only the final part of the run. Full-run all-resort metrics come from retained direct sampling.

![Original RabbitMQ screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/four-ingest-1m-r300-r600-40workers-cache256-20261110/screenshots/rabbitmq-resort1-20261110-132504.png)

### ALB CloudWatch - November 10, 13:25:23 PST

The label is RequestCountPerTarget, with a local-time one-hour view that includes earlier activity. Statistic and period are not visible. The plotted0-0.25 values are retained without interpreting0.25 as a request count, healthy-target count or per-host share. Actual distribution is independently established by the backend POST counts above.

![Original CloudWatch screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/four-ingest-1m-r300-r600-40workers-cache256-20261110/screenshots/alb-cloudwatch-20261110-132523.png)

## Assignment test coverage

The companion English PDF includes the existing single-ingest500K, two-ingest500K and four-ingest500K records alongside this four-ingest1M result. The four-ingest500K baseline used10workers; the other displayed cases used40. Rates, cache settings, retained database sizes and run lengths differ, so these results must not be presented as a matched-settings scaling experiment. Source metric snapshots and their checksums are retained in comparison-sources/.

## Evidence retained

Machine-readable metrics, all request rows/event IDs, queue depth/rate CSVs, stage metrics, CPU/memory/network/disk samples, service journals, time synchronization output, RabbitMQ state, backend access logs, per-ID verification, and received WebSocket frames are stored beside this report and in the hashed evidence archive. Both original console screenshots are retained in screenshots/ with checksums; their coverage and interpretation limits are stated above.
