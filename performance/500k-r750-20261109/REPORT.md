# Four-ingest 500K validation after the IOPS change

**Primary per-resort queue target: PASS.** The current policy requires every sampled resort queue to remain below 1,000. Average lag is reported against a 100 ms reference; maximum lag is retained as evidence and is not an acceptance gate. The historical maximum-lag policy is not used to label this run.

| Acceptance criterion | Measured result | Verdict |
|---|---|---|
| Every resort sampled depth <1,000 | Largest per-resort sample 117; aggregate peak 970 | PASS |
| Average consumer lag: 100 ms reference | 33.718 ms; maximum retained: 1709 ms | Below reference |
| All accepted unique events aggregated; new dead letters 0 | Accepted 500,000, matched 500,000; all generated IDs matched 500,000; new dead letters 0 | PASS |

## Configuration and scope

- Local start (America/Los_Angeles): 2026-11-09T21:06:37.287326-08:00; verified complete: 2026-11-09T21:18:14.460438-08:00. UTC timestamps remain in the raw metadata.
- 500,000 unique events total: 32,000 warmup, 468,000 main. All events are included in correctness and lag checks.
- Four existing ingest servers through the ALB; client main threads 512, warmup threads 64; target rate 750 swipes/s. Actual main offered rate 743.177/s.
- Consumer workers 10, prefetch 50, database batch size 50, database wait 5 ms, ACK size 25 / flush 5 ms; publisher channel pool 32. The consumer includes the new source-to-receive and receive-to-SQL diagnostics. FULL SQLite durability retained. No application code changes during this run.
- Operator confirmed processing gp3 volume vol-01b847c6aa726426f changed from 3,000 to 6,000 IOPS. Provisioned state was not independently read through the AWS API. The previous throughput setting was 125 MiB/s.
- Existing persisted standings retained; this is not a clean-state test. The previous database was backed up before traffic. Old dead letters were retained, not replayed.
- This is one rate-controlled, four-ingest run. It does not replace the assignment's 1/2/4-host comparisons, concurrency matrix or 1M stress test. It does not establish a guaranteed maximum supported rate.

## HTTP and persistence

- HTTP statuses in the final client CSV: {'201': 500000}; logged retry triggers 48, including HTTP statuses {'502': 4} and 44 exception-triggered retries. Retried intermediate errors are retained even if the final response succeeded.
- HTTP runtime 680.92 seconds (about 11.35 minutes), excluding WebSocket subscription startup and drain.
- Client HTTP mean 82.412 ms, P95 141.542 ms, P99 642.902 ms; overall HTTP throughput 734.300/s.
- Unique database count increased by 500,000; pending leaderboard outbox at verification 0.
- Duplicate deliveries skipped by persistent eventId deduplication: 41.
- Every accepted eventId and every generated eventId was joined against processed_events. This is stronger than comparing counts alone. See event-id-verification.json.
- Access-log POST attempts may exceed unique events because of retries. The table below counts backend attempts, not unique events and not native ALB CloudWatch metrics.

| Backend | POST attempts | HTTP statuses |
|---|---:|---|
| ingest-1 | 125,008 | {'201': 125008} |
| ingest-2 | 125,012 | {'201': 125012} |
| ingest-4 | 125,010 | {'201': 125010} |
| ingest-3 | 125,011 | {'201': 125011} |

## ALB native CloudWatch evidence

The user supplied a CloudWatch console screenshot for `RequestCountPerTarget`, target group `cs6650-ingest-tg`, statistic `Sum`, period 1 minute, display timezone UTC. The visible steady-state level is approximately 11.25K requests per target per minute. For target input 750/s and four healthy targets, the expected value is 750 × 60 ÷ 4 = 11,250. This is a visual consistency check, not an exported exact datapoint.

[AWS defines this metric](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-cloudwatch-metrics.html) as the target-group request count divided by healthy target count. Its `Sum` statistic still represents that average. The single group-level line does not independently prove equal individual-host distribution; the backend counts above provide that separate evidence. This native screenshot supplements those logs; AWS API credentials or metric exports were not used.

![Native ALB metric screenshot](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/screenshots/alb-request-count-per-target-20261109-212226.png)

## Queues and consumer lag

- Direct broker samples every 1 second; maximum sampling gap 1.013 s; samples cover traffic: True.
- Direct sampler capacity is 8,400 one-second iterations; host monitor capacity is 8,400 seconds. Client phase timeout is 3,600 seconds. Primary sampling gaps >2.5 seconds: []. Independent management sampling maximum gap: 5.004 s. Any backup observations used in the queue CSV are explicitly labeled. Sampling-quality check: True.
- Sampled depth means ready + unacknowledged. Sampling cannot establish an exact continuous maximum between samples.
- Consumer lag mean 33.718 ms; P95 histogram upper bound 97 ms; P99 upper bound 819 ms; maximum 1709 ms.
- Lag sample count 500,000; histogram sample count 500,000. This lag is source-event timestamp to aggregation start, including queue/writer waiting; it is not HTTP latency or WebSocket delivery latency.

| Resort | Maximum sampled depth |
|---|---:|
| 1 | 89 |
| 2 | 80 |
| 3 | 98 |
| 4 | 112 |
| 5 | 100 |
| 6 | 109 |
| 7 | 117 |
| 8 | 86 |
| 9 | 98 |
| 10 | 107 |

## Subscriber updates during this run

The database day-1 leaderboard version delta was 166; the client received 166 update frames and 166 distinct changes. Invalid payloads: 0; duplicate or older versions: 0. Version-count comparison passed: True. This checks received change counts and the client's payload validation; the separate controlled evidence provides known swipe-to-standings comparisons. See websocket-version-verification.json.

## Split consumer lag

| Stage | Samples | Mean ms | Maximum ms | Invalid samples |
|---|---:|---:|---:|---:|
| source-to-receive | 500,000 | 6.805247406 | 1139.604 | 0 |
| receive-to-sql | 500,000 | 27.412598916462 | 1269.890334 | 0 |

Source-to-receive uses source event time to the first application RabbitMQ delivery callback, before executor admission or JSON parsing. It includes publishing/transport/broker/client-library dispatch time and depends on synchronized wall clocks. Receive-to-SQL uses System.nanoTime on the consumer, including worker scheduling, parsing, batch wait, writer queueing and earlier events in the same batch. Both are recorded only after successful commit for fresh event IDs. Missing receipt timestamps: 0. Stage maxima can belong to different events and must not be added together. Legacy lag truncates individual durations to integer milliseconds; split metrics retain submillisecond precision.

## System and storage evidence

| Host | Mean CPU busy | Mean I/O wait | Peak process RSS MiB | Network RX / TX MiB |
|---|---:|---:|---:|---:|
| ingest-1 | 5.23% | 0.02% | 170.5 | 75.9 / 86.9 |
| rabbitmq | 40.57% | 0.04% | 205.2 | 240.8 / 275.9 |
| consumer | 15.97% | 17.67% | 188.4 | 213.1 / 42.3 |
| ingest-2 | 3.98% | 0.03% | 167.2 | 75.9 / 87.0 |
| ingest-4 | 3.60% | 0.02% | 217.9 | 76.0 / 87.0 |
| ingest-3 | 4.12% | 0.02% | 168.6 | 75.9 / 87.0 |

- Volume IOPS-limit-exceeded counter grew by 50.972500 s.
- Volume throughput-limit-exceeded counter grew by 1.382578 s.
- Instance IOPS-limit / throughput-limit counters grew by 0.000000 / 0.000000 s.
- Counters are cumulative over each monitoring window, not a guaranteed attribution of an individual lag spike. A different run duration/workload prevents treating this as a controlled 3,000-versus-6,000 IOPS speedup comparison.

## Submission evidence and files

- client-output.log: complete client console output, including subscriber metrics and retries.
- swipe_metrics_full.csv: all 500,000 request measurements and event IDs.
- queue-and-lag.png / .pdf / .svg; queue-timeseries.csv; lag-max-timeline.json: complete plotted and machine-readable behavior.
- metrics-summary.json; system-summary.csv; backend-distribution.json: summarized metrics.
- *-metrics.jsonl and *-final-evidence.json.gz: raw host CPU/memory/network/disk metrics, system outputs, service journals, broker statistics and backend access logs. clock/chrony outputs are included in final evidence.
- screenshots/: optional user-provided screenshots for this run; screenshots from previous runs are not relabeled as this run.
- subscriber-evidence/: separate, previously completed controlled validation linking known swipes to real standings received by subscribers across all four ingest servers. It is not an extra load test from this run. Stored top-10 values are successfully checked expected standings, not an unmodified wire capture.
- raw-evidence.tar.gz and archive-manifest.json: complete evidence package and SHA-256.

Queue stability, average and maximum lag, and event completeness are reported separately. The user changed the primary criterion to per-resort queue depth <1,000 before this run. This report does not claim the maximum-lag threshold passed unless the measured value actually supports it.
