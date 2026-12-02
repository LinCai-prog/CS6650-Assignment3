# Consumer batching and repeatable tuning

The November 9 baseline accepted all 500,000 HTTP requests, but aggregated only 477,916; 22,084 additional messages accumulated in the dead-letter queue as queue delay reached its 600-second TTL. The four ingest hosts received almost exactly equal request counts. The consumer's single synchronized SQLite connection committed each event separately with synchronous=FULL. This change retains FULL durability and amortizes commits across a bounded batch.

## Processing and failure behavior

One serial admission executor per resort validates and submits events in delivery order. One shared, bounded database writer selects resorts round-robin, retaining FIFO order within each resort. It collects up to DB_BATCH_SIZE events, waiting no longer than DB_BATCH_WAIT_MS from the oldest pending admission before starting a batch; database contention and commit duration can add latency beyond that collection limit.

SQLite uses a 64 MiB page-cache budget and a separate connection for periodic PASSIVE checkpoints. A larger automatic checkpoint threshold remains enabled as a fallback. This moves normal checkpoint work away from the commit caller while retaining synchronous=FULL on the writer and checkpoint connection. Persistent readers can still delay checkpoint progress; checkpoint frame counts/errors are logged, and WAL size/disk usage should be monitored. SQLite documentation: https://www.sqlite.org/wal.html and https://www.sqlite.org/pragma.html.

One SQLite transaction deduplicates every event, updates totals, and records each individual real top-10 change, including intermediate versions within a batch. It commits once for the batch. Metrics and completion callbacks advance only after the transaction commits. On failure the entire transaction rolls back and the same batch is retried before later events. Persistent database failures backpressure the broker rather than acknowledging uncommitted work. Service health must be interpreted with queue advancement and retry logs; automatic service restart alone cannot repair a persistent storage failure.

Each resort has a dedicated AMQP channel. ACK tracking registers every delivery and confirms only a contiguous committed prefix. It flushes after ACK_BATCH_SIZE committed deliveries or a short timer, so sparse traffic cannot wait indefinitely. Delivery tracking is cleared on channel shutdown; RabbitMQ Java's recovering channel adjusts delivery tags and suppresses stale acknowledgements. Redelivery remains safe through eventId deduplication. Failed ACKs are logged without issuing a potentially unsafe second ACK/NACK for the same uncertain outcome.

Shutdown stops admission/cancels consumers, drains admission workers, drains the writer (bounded wait), flushes committed ACKs, then stops outbox publication and closes storage/channels. Unacknowledged events remain broker-owned if shutdown cannot complete. No schema change or data reset is required.

## Configuration

| Variable | Default | Meaning |
|---|---:|---|
| CONSUMER_THREADS | 10 | Admission worker pool size; one serial stream per resort still limits useful parallelism |
| CONSUMER_PREFETCH | 50 | Unacknowledged deliveries per resort/channel |
| DB_BATCH_SIZE | 50 | Maximum events in one atomic write transaction |
| DB_BATCH_WAIT_MS | 5 | Maximum collection wait from oldest pending admission |
| ACK_BATCH_SIZE | 25 | Maximum committed prefix acknowledged in one frame |
| ACK_FLUSH_MS | 5 | Periodic ACK flush interval |
| SQLITE_CACHE_KIB | 65536 | Main connection page-cache budget, in KiB |
| SQLITE_CHECKPOINT_PAGES | 16384 | Automatic WAL checkpoint fallback threshold |
| SQLITE_CHECKPOINT_MS | 1000 | Background PASSIVE checkpoint interval |
| RABBITMQ_CHANNEL_POOL_SIZE | 32 | Publisher channel pool per ingest host; one connection is reused |

Configure consumer variables through its existing service environment and restart the consumer. Configure the publisher pool on each ingest service. A database connection pool would not remove SQLite's single-writer constraint. Do not add concurrent consumers to the same resort queue to simulate higher thread counts.

The fixed ten resort streams mean 20/40/80 workers may be largely idle; report that result honestly rather than assuming linear scaling. Increasing prefetch can increase in-flight delay and memory without improving service rate. ACK batching and database transaction batching are separate controls.

## Client

```
LoadClient full 120 128 32
# mode, WebSocket drain seconds, main ingest threads, warmup threads
```

INGEST_THREADS and WARMUP_THREADS can alternatively supply thread counts; command-line arguments take precedence. Existing two-argument invocations retain their defaults. Workload division uses quotient plus remainder, preserving all 500,000 requests for every supported thread count. Run each configuration in a separate output directory to preserve CSV/log files.

## Validation and experiment order

1. Verify local transaction rollback, duplicate replay after reopening storage, intermediate outbox versions, writer retry order, sparse flush, bounded admission, and no pre-commit ACKs.
2. Deploy with backups and check all services, snapshot replies, queue consumers, and artifact hashes. Preserve existing dead letters and benchmark data.
3. Run controlled and smoke checks, then repeat the original 500K configuration (32 warmup / 100 main threads) for a direct baseline comparison. Retain FULL durability and the existing TTL for that comparison.
4. Tune one variable at a time: prefetch 10/25/50/100; DB batch 10/25/50 with bounded collection wait; ACK batch 1/10/25/50; publisher pool 16/32/64. These are candidates, not validated optimal settings.
5. With a stable configuration, run the required client 64/128/256/512 × consumer 10/20/40/80 matrix, preserving per-resort ordering. Keep offered request count and infrastructure fixed.
6. Record per-resort ready + unacked depth (sampled peak and time-weighted mean), publish/ack rates, consumer source-to-aggregation lag, HTTP mean/P95/P99, failures/retries, unique DB event delta, dead-letter delta, final outbox, real standings/version evidence, CPU/memory/network/disk, and actual host request distribution. Lag histograms report exact 1ms buckets through 10 seconds and conservative 1s upper buckets thereafter (overflow uses Long.MAX_VALUE); log P95/P99 as upper bounds.
7. Require every accepted unique event to be accounted for and ultimately aggregated. Empty queues or successful HTTP responses alone are insufficient. Native ALB charts must be captured from AWS when API credentials are unavailable.

A longer TTL is not a substitute for stable depth below 1,000 and consumer lag below 100ms. Dead-letter recovery is a separate operation and must not be merged into benchmark counts.

## Measured stage 2/3 profile (November 9, 2026)

See [the actual results](CONSUMER_BATCHING_RESULTS.md). The tested service profile is
[deployment/tuning-20261109.env](../deployment/tuning-20261109.env); it explicitly
overrides SQLITE_CHECKPOINT_PAGES to 65536. Source defaults are not a claim of
validated performance at arbitrary load. Keep the existing broker credential
environment file and apply this separate tuning file after it.

The load client supports TARGET_RPS (0/unset means unpaced) and LOAD_TOTAL_EVENTS.
Controlled-rate phases share the work queue, avoiding fixed per-worker quotas.
CSV includes eventId, responseTimestamp and phase, enabling exact accepted-ID
verification. Pacing wait is excluded from HTTP latency; report actual sending
rate and response-completion throughput separately.

```
TARGET_RPS=250 LOAD_TOTAL_EVENTS=30000 java -cp client-part2/target/classes LoadClient medium 10 512 64
```

The above is a measured conservative operating point, not a substitute for the
required 500K/1M and instance-count comparisons.
