# Single Active Ingest: 500K Swipes at 750/s, 40 Consumer Workers

**Result: PASS for this configured, rate-controlled workload.** Every sampled resort queue stayed below 1,000; average consumer lag was 35.555 ms; all 500,000 unique events were aggregated; new dead letters were zero. Maximum lag is retained and is not an acceptance gate under the user's current criteria.

## Configuration and scope

- Run ID: `single-ingest-500k-r750-40workers-20261110`.
- Local start: 2026-11-10T10:46:44.985812-08:00; persistence verification complete: 2026-11-10T10:58:12.133523-08:00, America/Los_Angeles.
- Total: 500,000 swipes, comprising 32,000 warmup and 468,000 main-phase requests. Client threads: 64 warmup, 512 main.
- Target input: 750 swipes/s. Actual main offered rate: 747.583/s. Overall HTTP throughput: 744.650/s.
- Topology: client → ALB → **one active ingest target, ingest-1** → ten resort queues → one processing host → RabbitMQ backplane → WebSocket subscribers on ingest-1.
- Consumer worker pool: **40**. Ten ordered resort subscriptions feed one shared database writer; 40 configured workers does not mean 40 database writers.
- Prefetch 50; database batch size 50; batch wait 5 ms; ACK batch 25 / flush 5 ms; ingest channel pool 32. SQLite FULL durability retained.
- Client phase timeout: 60 minutes. Every 1-second direct queue sample is checked; any resort's Ready + Unacked >1,000 stops new requests immediately. No guard trigger occurred in this run.
- Existing database state was retained and backed up; this is not a clean-state run. Previous dead letters were not replayed or deleted.
- The user supplied new public IPs after restarting the same EC2 instances. Original verified SSH host-key aliases were retained. The temporary readiness tool missing after reboot was restored to a persistent diagnostics directory before any swipe was sent; that failed startup attempt is preserved separately.
- This test is rate-controlled. It does not establish unlimited-input capacity or complete the two-/four-ingest and 1M test matrix. Server code and tuning stayed constant during traffic.

## Client results

| Metric | Result |
|---|---:|
| Requests recorded | 500,000 |
| Final HTTP statuses | {'201': 500000} |
| HTTP runtime, excluding subscription startup and drain | 671.45 seconds (11.19 minutes) |
| HTTP mean / P95 / P99 latency | 55.845 / 97.920 / 218.963 ms |
| Logged retry triggers | 11 |
| Intermediate HTTP retry statuses | {'502': 2} |
| Duplicate deliveries skipped | 9 |

[Complete, unedited client output](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/client-output_500k_40workers_1ingest_750rps.log); [all request measurements and event IDs](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/swipe_metrics_full.csv). The named client output is byte-identical to the original console log; SHA-256 `b7f1df619a668f3a44572505c5a8361b14cd671b0e20e0d99b9c55954fe77a84`.

![Queue depth and average consumer lag](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/queue-and-average-lag.png)

## Queue depth and rates

Depth means **Ready + Unacked**. Direct sampling is every second; maximum observed gap was 1.015 s and the coverage check passed. Sampling cannot prove an unsampled instantaneous maximum. The queue mean uses a time-weighted zero-order hold from the first HTTP send through persistence verification, including drain.

| Queue | Sampled peak | Time-weighted mean |
|---|---:|---:|
| resort.1 | 149 | 3.283 |
| resort.2 | 143 | 3.348 |
| resort.3 | 163 | 3.372 |
| resort.4 | 182 | 3.465 |
| resort.5 | 152 | 3.510 |
| resort.6 | 165 | 3.372 |
| resort.7 | 144 | 3.190 |
| resort.8 | 150 | 3.427 |
| resort.9 | 156 | 3.315 |
| resort.10 | 167 | 3.374 |

- All-resort aggregate peak: **1,571**; time-weighted mean: **33.656**. The 1,000 threshold applies to each resort, not the aggregate of all ten.
- Final resort depth and pending leaderboard outbox: **0 / 0**.

Rates below are sums across resort queues using RabbitMQ management's approximately five-second rate samples. Time-weighted mean and peak are sampled estimates, not exact instantaneous rates; precise windows and coverage are in metrics-summary.json.

| Broker rate | Mean messages/s | Observed peak messages/s |
|---|---:|---:|
| producerRate | 734.942 | 806.000 |
| consumerAckRate | 736.439 | 967.400 |
| deliveryRate | 736.329 | 870.000 |

## Consumer lag and completeness

| Metric | Result |
|---|---:|
| Mean consumer lag | **35.555 ms** |
| P95 / P99 lag histogram upper bounds | 41 / 956 ms |
| Maximum consumer lag, reference only | 2096 ms |
| Lag and histogram samples | 500,000 / 500,000 |
| Unique database event count | 4,698,903 → 5,198,903 |
| Unique event IDs matched against the database | 500,000 / 500,000 |
| New dead letters | 0 |

Consumer lag measures ingest event creation to the start of that event's SQL processing. It includes queueing and writer waiting, not the event's subsequent commit, ACK or WebSocket delivery. Metrics are counted after successful commit for fresh IDs only.

| Split stage | Samples | Mean ms | Maximum ms | Invalid samples |
|---|---:|---:|---:|---:|
| source-to-receive | 500,000 | 9.888 | 1566.766 | 0 |
| receive-to-sql | 500,000 | 26.167 | 2093.908 | 0 |

Source-to-receive ends at the first application RabbitMQ callback and depends on synchronized wall clocks. Receive-to-SQL uses the consumer's monotonic clock and includes scheduling, parsing, batching and writer waiting. Missing receipt timestamps: 0. Stage maxima may belong to different events and cannot be added together. Legacy lag truncates each event to integer milliseconds; split stages retain submillisecond precision, so their means need not sum exactly to legacy mean lag.

## Single-ingest routing and real leaderboard evidence

The user left one target registered in the ALB. Twenty-four independent, cookie-free health connections observed only ingest-1. Per-host access logs independently confirm the actual POST distribution below; the other ingest processes remained running but received no test swipe POSTs. AWS target configuration was not exported via an authenticated API.

| Backend | Swipe POST attempts | Status counts |
|---|---:|---|
| ingest-1 | 500,009 | {'201': 500009} |
| ingest-2 | 0 | {} |
| ingest-3 | 0 | {} |
| ingest-4 | 0 | {} |

POST attempts include retries and therefore need not equal unique events. This table is derived from backend logs, not a native CloudWatch export.

- Day-1 database standings changed **134** times. The benchmark subscriber received **134** frames / **134** distinct changes; counts matched: True.
- Invalid payloads: 0; duplicate or older versions: 0.
- After the load, ten read-only WebSocket subscriptions captured actual `subscribed` and `leaderboard_snapshot` frames. Every resort's version and top-10 skier/vertical values matched an independent database query; connection owner was ingest-1 for all ten.
- These probes sent no additional swipes. Actual received frames and expected database standings are retained in websocket-final-frames.json and websocket-expected-database.json.

## System metrics and raw output

| Host | Mean CPU busy | Mean I/O wait | Peak process RSS MiB | Network RX / TX MiB |
|---|---:|---:|---:|---:|
| ingest-1 | 12.56% | 0.03% | 210.9 | 300.2 / 345.1 |
| rabbitmq | 39.30% | 0.05% | 160.3 | 243.0 / 276.3 |
| consumer | 17.94% | 19.25% | 198.5 | 214.4 / 44.2 |
| ingest-2 | 0.31% | 0.03% | 114.8 | 0.2 / 1.1 |
| ingest-4 | 0.27% | 0.02% | 112.1 | 0.2 / 1.0 |
| ingest-3 | 0.28% | 0.02% | 116.3 | 0.2 / 1.0 |

System summaries cover the recorded monitoring windows, including setup/backup and drain; per-host timestamps and raw data are retained. Processing NVMe counters grew by 59.522581 s at the volume IOPS limit and 0.165742 s at the volume throughput limit; instance-level IOPS/throughput counters grew by 0.000000 / 0.000000 s. These cumulative counters do not identify an individual lag spike's cause.

## User-provided console screenshots

The original PNG files were copied byte-for-byte from the user's temporary capture locations. Capture times below use America/Los_Angeles; SHA-256 and source paths are recorded in screenshots/manifest.json.

### RabbitMQ resort.1 — November 10, 10:58:09

This screenshot shows the last-ten-minute queue depth and publish/delivery/ACK rates near the end of this run, with Ready=0, Unacked=0 and Total=0 at capture. Its displayed window is shorter than the entire run; full-run peaks and averages come from the retained direct samples.

![RabbitMQ resort.1 original screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/screenshots/rabbitmq-resort1-20261110-105809.png)

### ALB CloudWatch — November 10, 11:00:31

The visible metric label is RequestCountPerTarget, but the statistic and period are not shown and the plotted values are 0–1. The image is retained exactly as provided. It is not used as numerical request-count evidence or as proof of the healthy target count. Single-ingest routing and distribution are established by the independent connection probe, actual WebSocket connection owners and per-ingest POST logs above.

![ALB CloudWatch original screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/screenshots/alb-cloudwatch-20261110-110031.png)

## Evidence files

- [Machine-readable metrics](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/metrics-summary.json), [queue depth CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/queue-timeseries.csv), [broker rate CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/queue-rates.csv), [system summary](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/system-summary.csv), [split lag CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/stage-metrics.csv).
- [Final snapshot verification](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/websocket-snapshot-verification.json), [per-event ID verification](/Users/lincai/Desktop/CS6650/Assignment2/performance/single-ingest-500k-r750-40workers-20261110/event-id-verification.json).
- Raw host CPU/memory/network/disk observations, service journals, clock/chrony outputs, RabbitMQ state, and backend access logs are included in the evidence archive. Previous-run screenshots have not been relabeled as this run.
