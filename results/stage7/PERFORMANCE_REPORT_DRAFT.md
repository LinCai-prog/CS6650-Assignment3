# Assignment 3 performance report draft

## Current evidence

The deterministic, 1K, and 10K runs are local integration checks. They validate the path and evidence collection. They do not establish maximum sustained throughput, a production-optimal batch size, the assignment latency targets, or endurance stability. Assignment 2 AWS measurements describe a different consumer and database and stay in their original folders. [Local validation](README.md)

## Formal evidence to add after approval

| Section | Evidence to preserve |
| --- | --- |
| Configuration | Approved topology, capacity and software versions, database settings, reader/writer pool sizes, broker limits, batch profiles and exact client commands. |
| Batch tuning | Up to five controlled profiles. Record actual distributions, forced, size, and timer triggers, unique committed swipes/sec, transaction latency and queue growth. Explain the selected profile. |
| Baseline and stress | 500K and 1M respectively. Record accepted, unique persisted, duplicates, DLQ, drain time, p50/p95/p99 latency, accepted and durable throughput, degradation and bottleneck evidence. |
| Endurance | Target 80% of measured sustainable throughput. Record duration, achieved volume and rate, memory, disk-space trend, Hikari pool usage and drift over time. |
| DB and system graphs | DB CPU and memory, SQL calls/sec, active connections, lock-wait durations and sampled waiters, buffer hits, disk I/O, RabbitMQ ready and unacknowledged depths. State scope and units. |
| Metrics API | Include the post-load client log screenshot and archive the raw JSON. Record the query window and the committed count after full drainage. |
| Optimization analysis | Discuss time and skier index selectivity, cost to writes, connection size, batch wait versus transaction latency, and whether caching or preaggregation is justified. |

Keep the final PDF separate from the local integration archive. Raw data, failures, and configuration belong under the new A3 run directories.
