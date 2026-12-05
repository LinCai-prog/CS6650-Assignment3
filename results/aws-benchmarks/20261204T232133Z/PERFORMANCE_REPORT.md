# AWS performance evaluation
December 4, 2026 · US West (Oregon) · [Assignment 3 repository](https://github.com/LinCai-prog/CS6650-Assignment3)
The instructor confirmed that the 500K baseline, 1M stress, and 30-minute endurance tests must be run on AWS. Completed local tests are reported separately. The five batch comparisons were run locally and selected the mixed-resort 100-event / 100-ms profile used for the AWS progressive tests. The AWS tuning comparison uses the same five profiles and workload as the local comparison.
## Public ALB validation
Health returned HTTP 200 with leaderboard readiness on all 40 requests across both targets. Ingest 1 served 21 GETs and 503 POSTs. Ingest 2 served 19 GETs and 499 POSTs. The ALB root returned HTTP 404.
An ALB WebSocket subscriber saw an ordered live update, then reconnected to the matching generation-2 snapshot. The 1K test returned 1,000 HTTP 201 responses, matched every stored payload and daily total, matched top tens on both ingest targets, and drained all ten swipe queues. A replay received HTTP 201 and did not add another stored event. The target POST counts include that replay and one separate WebSocket probe.
Public Stats returned 5 runs and 1,025 vertical for skier 42. The separate probe's Stats response matched the Metrics API skierStats object, and the corresponding Metrics window contained one persisted swipe.
## AWS architecture and test setup
The Mac load client sends HTTP and WebSocket traffic to the public Oregon Application Load Balancer, which routes to two Tomcat ingest targets. Ingest sends swipes to RabbitMQ on the private Processing host. Consumer v3 updates the in-memory leaderboard, publishes updates back through RabbitMQ and asynchronously persists batches in PostgreSQL. Ingest serves committed Stats and Metrics from PostgreSQL over verified TLS.
PostgreSQL 17.12 runs on a t3.large. RabbitMQ 4.4.1 and Consumer v3 share another t3.large. Two t3.medium instances run Tomcat 9.0.124. A Mac with Corretto 11 sent HTTP and WebSocket traffic through the ALB. PostgreSQL uses private TLS. Each ingest had four read connections. Consumer v3 had four intake threads, four aggregation threads, four writers, six database connections, per-resort prefetch and capacity of 1,200, and global capacity of 12,000. The circuit breaker had a three-failure threshold and 2 s cooldown. The retry budget was six attempts and 30 s, with 100 ms initial backoff and a 5 s cap.
[Effective Consumer settings](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/aws-benchmarks/20261204T232133Z/processing-runtime.log) · [PostgreSQL settings](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/aws-benchmarks/20261204T232133Z/postgres-effective-settings.log) · [Workload profiles](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/aws-benchmarks/20261204T232133Z/profiles.json)
Each AWS case used a distinct fresh day and drained the same running stack. Counts include a 32,000-event warmup at 300/s. The one-second broker guard stopped traffic if any resort exceeded 1,000 ready plus unacknowledged deliveries or if samples became stale. Verification matched exact SQL payloads and daily totals, checked the Metrics count, and compared ALB snapshots with independent top tens.

<!-- page -->
## AWS progressive results
| Workload | Result | Offered/s | Unique commits/s | HTTP 201 / distinct persisted |
| --- | --- | --- | --- | --- |
| Fresh 500K baseline | PASS | 600 | 576.7 | 500,000 / 500,000 |
| Third 1M attempt | PASS | 1,000 | 945.8 | 1,000,000 / 1,000,000 |
| 30-minute endurance | PASS | 743 | 723.7 | 1,369,400 / 1,369,400 |
| Initial 500K attempt | FAIL | 600 | 585.5 | 489,678 / 489,774 |
| Initial 1M attempt | FAIL | 1,000 | 947.1 | 835,404 / 835,929 |
| First corrected 1M attempt | FAIL | 1,000 | 920.4 | 772,044 / 772,054 |
| Rate qualification | PASS | 1,000 | 929.7 | 92,000 / 92,000 |
## Local batch tuning carried forward
Appendix A preserves the complete five-configuration local table and graph. The comparison used one completed run per configuration at 600 swipes/s, with 32,000 warmup and 68,000 main swipes. The profiles measured 599.5 to 601.1 commits/s. Every sampled main-phase flush was timer-triggered, with zero size or forced flushes.
We selected 100 events / 100 ms using mean buffer wait plus the JDBC p95 upper bound among the qualified rates. It averaged 61.3 events per realized batch, 50.52 ms in the buffer, and an 8.19 ms JDBC p95 bound. The 500 events / 100 ms profile had nearly identical batch sizes and JDBC p95. The selection scores differed by about 0.09 ms. The longer timers averaged 250.61 to 500.96 ms of buffer wait without materially improving throughput at the paced rate.
A target of 5,000 does not guarantee 5,000 arrivals before the timer. At 600/s, a 500 ms window yields roughly 300 events. This workload neither measured a repeated-run difference between the two 100 ms settings nor compared size-trigger behavior at saturation. The AWS consumer was independently verified at MIXED / 100 events / 100 ms for the progressive tests.
Commit throughput uses complete Consumer v3 sample intervals in the main send window. Persistence counts come from PostgreSQL after drain.
The short AWS rate check qualified a steady offered rate for endurance after the original baseline and stress attempts stopped. It used the same application settings and the corrected guard as a qualification step. Early attempts are included as failures and excluded from completed workload comparisons.
The planned endurance main phase was 30 minutes at 743/s. The target was 80% of the highest passing steady AWS commit rate, capped at the offered rate.
## AWS write latency and queue stability
| Workload | POST p50/p95/p99 ms | JDBC transaction p50/p95/p99 ms | Peak resort queue |
| --- | --- | --- | --- |
| Initial 500K attempt | 18.8 / 32.3 / 156.4 | 16.4 / 16.4 / 32.8 | 44 |
| Initial 1M attempt | 19.7 / 92.1 / 164.3 | 16.4 / 32.8 / 32.8 | 45 |
| Rate qualification | 20.3 / 43.5 / 78.1 | 16.4 / 32.8 / 32.8 | 33 |
| 30-minute endurance | 20.5 / 90.7 / 176.2 | 16.4 / 32.8 / 32.8 | 63 |
| First corrected 1M attempt | 20.3 / 93.7 / 201.0 | 16.4 / 32.8 / 32.8 | 53 |
| Third 1M attempt | 22.3 / 93.7 / 177.7 | 16.4 / 32.8 / 65.5 | 141 |
| Fresh 500K baseline | 20.2 / 95.6 / 265.6 | 16.4 / 32.8 / 32.8 | 56 |
JDBC percentiles are transaction histogram bucket upper bounds and exclude RabbitMQ and HTTP time.

## AWS rate and latency charts
![AWS offered and achieved write throughput.](graphs/throughput.png)

![Change in p95 request and transaction latency and peak queue depth.](graphs/degradation.png)

<!-- page -->
## AWS batch configuration comparison
The five AWS profiles use the same Mac-based sender methodology as the local comparisons. Each run sends 100,000 events, including 32,000 warmup events paced at 300/s and 68,000 main events paced at 600/s. Both sets use 32 warmup workers, 96 main workers, mixed-resort batches and a 16 s WebSocket drain. AWS keeps the EC2, ALB, writer and read pools, RabbitMQ and PostgreSQL resources fixed. Each profile starts a fresh PostgreSQL database and RabbitMQ vhost on those same services, while the underlying hosts and caches remain shared.
All AWS tuning runs use the corrected one-second queue sampling and five-second freshness guard. Only target batch size and flush interval vary. Timings and flush counts are calculated from steady main-phase windows.
| AWS events / ms | Commits/s | Actual mean / max | Time / size / forced flushes | Buffer mean ms |
| --- | --- | --- | --- | --- |
| 100 / 100 | 590.1 | 62.9 / 100 | 855 / 198 / 0 | 56.48 |
| 500 / 100 | 572.5 | 63.7 / 144 | 1,043 / 0 / 0 | 59.18 |
| 1,000 / 500 | 576.1 | 304.3 / 382 | 216 / 0 / 0 | 294.61 |
| 5,000 / 500 | 567.2 | 302.0 / 378 | 218 / 0 / 0 | 291.62 |
| 5,000 / 1000 | 573.0 | 605.1 / 680 | 108 / 0 / 0 | 545.52 |

| AWS events / ms | JDBC p50/p95/p99 upper ms | HTTP main swipes/s | Peak resort queue | Eligibility |
| --- | --- | --- | --- | --- |
| 100 / 100 | 8.2 / 16.4 / 32.8 | 590.7 | 23 | Passed |
| 500 / 100 | 8.2 / 16.4 / 32.8 | 567.6 | 20 | Below selection gate |
| 1,000 / 500 | 32.8 / 65.5 / 65.5 | 575.8 | 48 | Below selection gate |
| 5,000 / 500 | 32.8 / 65.5 / 65.5 | 569.0 | 50 | Below selection gate |
| 5,000 / 1000 | 65.5 / 65.5 / 65.5 | 575.3 | 81 | Below selection gate |
The same sustainability and latency criteria selected b100-f100 on AWS with a measured score of 72.86 ms. Its AWS main-phase commit rate was 590.1/s. The existing production benchmark configuration was restored to 100/100 after tuning.
Only this profile met the original sustainability gate of 98% realized sends and commits, with stable queues and no observed HTTP retries, write retries or breaker openings. The other four completed and passed integrity checks. Their observed paced rates fell below the gate.
The score combines a mean buffer wait and a JDBC p95 histogram bound as a ranking heuristic. It does not estimate the p95 of the combined end-to-end latency. Both environments used one completed trial per profile.

<!-- page -->
## Local and AWS batch comparison
![The two measurement environments are labeled on all four metrics.](graphs/local-vs-aws-batch.png)
## AWS tuning resource utilization
| AWS events / ms | PG CPU / memory MiB | Processing CPU / memory MiB | Rabbit CPU / memory MiB | Pool active / waiting max |
| --- | --- | --- | --- | --- |
| 100 / 100 | 4.8% / 3,124 | 37.3% / 193 | 54.3% / 205 | 1 / 0 |
| 500 / 100 | 4.5% / 3,146 | 35.7% / 226 | 50.7% / 208 | 1 / 0 |
| 1,000 / 500 | 3.9% / 3,156 | 35.4% / 195 | 48.2% / 207 | 1 / 0 |
| 5,000 / 500 | 4.0% / 3,179 | 34.2% / 202 | 47.0% / 208 | 1 / 0 |
| 5,000 / 1000 | 3.8% / 3,130 | 34.8% / 227 | 49.4% / 210 | 1 / 0 |
The database and Processing CPU values are Linux host percentages across both vCPUs. RabbitMQ CPU uses one core as 100%. Processing memory in the table is Consumer v3 service memory observed on the shared host. Separate per-run records include both ingest hosts, PostgreSQL I/O and warm SQL/API timing.

<!-- page -->
## Initial 500K attempt resource utilization on AWS
Recorded 3:24:34 PM PST to 3:39:49 PM PST, including drain and verification. The main HTTP phase ran 13.03 minutes.
This case used the original one-row guard with a 5 s freshness timeout. Its source logs do not contain paired guard observation timestamps.
The consumer wrote 8,479 batches averaging 57.8 events. Largest batch size was 100. Flush triggers were time 8,372, size 107. The write pool peaked at 1 active connections and 0 waiters.
Mean write-path timing was buffer wait 51.34 ms, writer wait 0.77 ms, connection acquisition 0.01 ms, transaction 9.59 ms.
RabbitMQ cumulative ACKs covered 6.2 deliveries per frame on average. The peak completed-but-unacknowledged count was 15 on one channel and the peak tracked prefetch fraction was 1.4%. The consumer ended with 0 unresolved events.
PostgreSQL averaged 40.1 calls/s and a 99.94% database buffer hit ratio. Peak active connections were 1 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 0.07 MiB/s reads and 0.24 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 5.2 / 7.5 | 704 | 37.32 |
| processing | 40.2 / 47.4 | 365 | 17.34 |
| ingest1 | 7.4 / 9.5 | 250 | 17.87 |
| ingest2 | 6.2 / 8.2 | 247 | 17.87 |
RabbitMQ averaged 62.7% of one core and peaked at 199.9 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/baseline-resources.png)

<!-- page -->
## Initial 1M attempt resource utilization on AWS
Recorded 3:39:50 PM PST to 3:57:06 PM PST, including drain and verification. The main HTTP phase ran 14.14 minutes.
This case used the original one-row guard with a 5 s freshness timeout. Its source logs do not contain paired guard observation timestamps.
The consumer wrote 10,062 batches averaging 83.1 events. Largest batch size was 100. Flush triggers were time 4,850, size 5,212. The write pool peaked at 2 active connections and 0 waiters.
Mean write-path timing was buffer wait 44.37 ms, writer wait 0.94 ms, connection acquisition 0.01 ms, transaction 13.24 ms.
RabbitMQ cumulative ACKs covered 9.2 deliveries per frame on average. The peak completed-but-unacknowledged count was 20 on one channel and the peak tracked prefetch fraction was 2.5%. The consumer ended with 0 unresolved events.
PostgreSQL averaged 44.7 calls/s and a 96.24% database buffer hit ratio. Peak active connections were 1 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 6.93 MiB/s reads and 6.31 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 7.5 / 9.6 | 1,327 | 36.59 |
| processing | 49.6 / 59.9 | 786 | 17.34 |
| ingest1 | 10.2 / 12.5 | 307 | 17.76 |
| ingest2 | 8.5 / 10.4 | 300 | 17.78 |
RabbitMQ averaged 75.1% of one core and peaked at 204.7 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/stress-resources.png)

<!-- page -->
## 30-minute endurance resource utilization on AWS
Recorded 4:01:16 PM PST to 4:34:58 PM PST, including drain and verification. The main HTTP phase ran 30.80 minutes.
The corrected queue guard recorded 1,996 paired broker and client timestamps. The p95 age at observation was 94.4 ms and maximum age was 3,691.5 ms. Timeout remained 5 s.
The consumer wrote 18,481 batches averaging 74.1 events. Largest batch size was 100. Flush triggers were time 14,701, size 3,780. The write pool peaked at 3 active connections and 0 waiters.
Mean write-path timing was buffer wait 47.92 ms, writer wait 2.42 ms, connection acquisition 0.04 ms, transaction 14.04 ms.
RabbitMQ cumulative ACKs covered 7.9 deliveries per frame on average. The peak completed-but-unacknowledged count was 23 on one channel and the peak tracked prefetch fraction was 3.9%. The consumer ended with 0 unresolved events.
The subscriber logged 2,165 live updates. Push p95 was 15.0 ms and source-to-client p95 was 63.0 ms. The client recorded 0 live version gaps and 0 reconnections.
PostgreSQL averaged 39.8 calls/s and a 91.92% database buffer hit ratio. Peak active connections were 2 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 12.32 MiB/s reads and 11.53 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 7.0 / 9.3 | 2,119 | 35.62 |
| processing | 43.7 / 48.5 | 1,566 | 17.32 |
| ingest1 | 8.2 / 10.4 | 397 | 17.70 |
| ingest2 | 7.1 / 8.8 | 389 | 17.70 |
On the Mac, the load-client process peaked at 437 MiB RSS and 115.4% of one core over 185 observations.
RabbitMQ averaged 65.1% of one core and peaked at 207.8 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/endurance-resources.png)

<!-- page -->
## First corrected 1M attempt resource utilization on AWS
Recorded 4:56:06 PM PST to 5:12:05 PM PST, including drain and verification. The main HTTP phase ran 13.43 minutes.
The corrected queue guard recorded 918 paired broker and client timestamps. The p95 age at observation was 107.8 ms and maximum age was 3,900.6 ms. Timeout remained 5 s.
The consumer wrote 9,298 batches averaging 83.0 events. Largest batch size was 100. Flush triggers were time 4,504, size 4,794. The write pool peaked at 3 active connections and 0 waiters.
Mean write-path timing was buffer wait 44.11 ms, writer wait 1.41 ms, connection acquisition 0.03 ms, transaction 14.22 ms.
RabbitMQ cumulative ACKs covered 9.2 deliveries per frame on average. The peak completed-but-unacknowledged count was 30 on one channel and the peak tracked prefetch fraction was 4.0%. The consumer ended with 0 unresolved events.
PostgreSQL averaged 43.1 calls/s and a 92.09% database buffer hit ratio. Peak active connections were 4 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 15.23 MiB/s reads and 14.40 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 8.0 / 10.1 | 2,646 | 35.29 |
| processing | 49.1 / 56.5 | 1,569 | 17.31 |
| ingest1 | 8.9 / 11.0 | 476 | 17.67 |
| ingest2 | 8.2 / 10.0 | 470 | 17.57 |
On the Mac, the load-client process peaked at 377 MiB RSS and 43.4% of one core over 80 observations.
RabbitMQ averaged 68.4% of one core and peaked at 206.4 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/stress-retry-resources.png)

<!-- page -->
## Third 1M attempt resource utilization on AWS
Recorded 5:45:16 PM PST to 6:05:07 PM PST, including drain and verification. The main HTTP phase ran 17.06 minutes.
The corrected queue guard recorded 1,168 paired broker and client timestamps. The p95 age at observation was 99.5 ms and maximum age was 746.9 ms. Timeout remained 5 s.
The consumer wrote 11,851 batches averaging 84.4 events. Largest batch size was 100. Flush triggers were time 5,577, size 6,274. The write pool peaked at 2 active connections and 0 waiters.
Mean write-path timing was buffer wait 43.01 ms, writer wait 2.65 ms, connection acquisition 0.06 ms, transaction 15.34 ms.
RabbitMQ cumulative ACKs covered 9.5 deliveries per frame on average. The peak completed-but-unacknowledged count was 25 on one channel and the peak tracked prefetch fraction was 6.1%. The consumer ended with 0 unresolved events.
The subscriber logged 1,948 live updates. Push p95 was 16.0 ms and source-to-client p95 was 76.0 ms. The client recorded 0 live version gaps and 0 reconnections.
PostgreSQL averaged 44.4 calls/s and a 91.44% database buffer hit ratio. Peak active connections were 3 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 16.99 MiB/s reads and 16.45 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 8.1 / 10.3 | 3,044 | 34.95 |
| processing | 50.4 / 58.8 | 1,958 | 17.30 |
| ingest1 | 9.3 / 11.5 | 537 | 17.61 |
| ingest2 | 8.1 / 10.0 | 529 | 17.60 |
On the Mac, the load-client process peaked at 386 MiB RSS and 62.8% of one core over 101 observations.
RabbitMQ averaged 67.1% of one core and peaked at 212.8 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/stress-retry-2-resources.png)

<!-- page -->
## Fresh 500K baseline resource utilization on AWS
Recorded 4:39:16 PM PST to 4:55:29 PM PST, including drain and verification. The main HTTP phase ran 13.53 minutes.
The corrected queue guard recorded 956 paired broker and client timestamps. The p95 age at observation was 91.1 ms and maximum age was 488.4 ms. Timeout remained 5 s.
The consumer wrote 8,409 batches averaging 59.5 events. Largest batch size was 100. Flush triggers were time 6,988, size 1,421. The write pool peaked at 1 active connections and 0 waiters.
Mean write-path timing was buffer wait 55.97 ms, writer wait 1.24 ms, connection acquisition 0.04 ms, transaction 11.24 ms.
RabbitMQ cumulative ACKs covered 6.5 deliveries per frame on average. The peak completed-but-unacknowledged count was 17 on one channel and the peak tracked prefetch fraction was 6.1%. The consumer ended with 0 unresolved events.
The subscriber logged 1,598 live updates. Push p95 was 20.0 ms and source-to-client p95 was 67.0 ms. The client recorded 0 live version gaps and 0 reconnections.
PostgreSQL averaged 38.5 calls/s and a 93.02% database buffer hit ratio. Peak active connections were 1 and peak lock waiters were 0. The longest sampled waiting query age was 0.0 ms. PostgreSQL I/O counters averaged 8.47 MiB/s reads and 7.86 MiB/s writes.
| EC2 host | Guest CPU mean / p95 % | Peak service memory MiB | Min root free GiB |
| --- | --- | --- | --- |
| db | 6.1 / 8.0 | 2,300 | 35.58 |
| processing | 38.0 / 43.1 | 1,568 | 17.32 |
| ingest1 | 6.5 / 8.2 | 428 | 17.59 |
| ingest2 | 5.6 / 7.4 | 420 | 17.70 |
On the Mac, the load-client process peaked at 337 MiB RSS and 23.7% of one core over 80 observations.
RabbitMQ averaged 53.2% of one core and peaked at 206.2 MiB of memory.

![RabbitMQ queue, Linux host, and PostgreSQL samples.](graphs/baseline-retry-resources.png)

<!-- page -->
## Infrastructure and data limits
The highest demonstrated AWS commit rate was 945.8 unique swipes/s in the Stress case. The offered rates were bounded by the planned profiles, so the results do not determine the system's maximum capacity.

From baseline to stress, POST p95 moved from 95.6 to 93.7 ms. JDBC transaction p95 upper bounds were 32.8 and 32.8 ms. Peak single-resort queue depth moved from 56 to 141 messages. The measurements separate client response time from database transaction latency.

In the stress case, processing was the busiest sampled Linux guest at 50.4% mean CPU. The database guest averaged 8.1% CPU and 8.1% iowait. The write pool peaked at 0 waiters. These samples help locate pressure, but do not establish a CPU ceiling or attribute steal time to credit exhaustion.

The database guest block-device counters averaged 0.00 MiB/s reads and 16.60 MiB/s writes in that case. The PostgreSQL I/O counters are reported separately from guest device I/O.

In endurance, Consumer v3 service memory went from 786 MiB in the first-decile median to 1,513 MiB in the last-decile median. The same process retained exact committed event IDs from prior cases. The sampled growth does not establish a memory leak or a long-term upper bound.

Processing retained at least 17.32 GiB of root filesystem free space. The database retained at least 35.62 GiB. The consumer ended with 0 unresolved events.

The first baseline stopped on the original five-second stale-telemetry guard. Broker samples stayed about one second apart at their source, with a 44-message maximum resort depth. PostgreSQL contained exactly 489,678 matching recorded HTTP 201 payloads and 96 further committed event IDs at shutdown. The baseline did not reach the required volume and the interrupted CSV cannot verify the remaining in-flight responses.

The first stress stopped on the original five-second stale-telemetry guard. Broker samples stayed about one second apart at their source, with a 45-message maximum resort depth. PostgreSQL contained exactly 835,404 matching recorded HTTP 201 payloads and 525 further committed event IDs at shutdown. The stress did not reach the required volume and the interrupted CSV cannot verify the remaining in-flight responses.
A controlled replay reproduced the old guard reading an expired buffered row and stopping before it reached a queued fresh sample. A subsequent 90-second stress observation had a maximum local observation age of 79 ms. The actual historical delay was unverified. The tested guard correction keeps the five-second freshness timeout and the 1,000-message per-resort limit.

<!-- page -->
## AWS CloudWatch CPU credits and instance health

The first and extended exports contribute 1,508 deduplicated datapoints across 36 series for all four EC2 hosts. The inputs label times UTC−8 and use five-minute averages for CPU utilization and credit balances, five-minute sums for usage and surplus charged, and five-minute maxima for instance, system, aggregate and attached-EBS health checks. The table uses the one exported bucket overlapping each incident. [AWS metric definitions](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html)

| AWS host | Initial stop · 15:55 | Corrected outage · 17:10 | Successful dip · 17:50 |
| --- | --- | --- | --- |
| Ingest 1 | 5.45 / 58.03 / 1.15 | 4.60 / 75.46 / 1.15 | 11.23 / 89.93 / 0.93 |
| Ingest 2 | 4.87 / 57.13 / 1.05 | 4.21 / 75.84 / 1.07 | 10.15 / 90.46 / 0.87 |
| PostgreSQL | 6.26 / 103.26 / 0.86 | 6.37 / 135.50 / 0.91 | 8.46 / 158.33 / 0.73 |
| Processing | 26.80 / 69.06 / 5.06 | 24.63 / 54.64 / 5.49 | 52.51 / 71.63 / 4.35 |
Cells show CPU percent, available CPU credits, and credits used in the five-minute PST bucket.

Observed surplus balance and surplus charged were zero for all hosts and incident buckets. All 16 corresponding health series had maximum zero. The data weighs against credit depletion and an EC2 status-check-detected outage as explanations. During the corrected outage the one-second broker source and database continued to run, telemetry and HTTP stopped reaching the client, and the Mac logged Wi-Fi transitions. The CloudWatch checks cannot identify the origin of that connectivity disturbance. The initial stop remains unexplained. In the successful dip, five-second guest samples showed Processing CPU fall from 61.9% to 41.1% as realized client sends and database commits fell. The five-minute CloudWatch bucket is broader and cannot resolve the one-minute dip or exclude brief scheduling or transport delays.

The extended CPU and credit series cover the final 1M tail and all five tuning send windows. Processing’s minimum balance in buckets overlapping a tuning run ranged from 66.37 to 67.08 credits across the profiles. Its mean CPU within individual overlapping five-minute buckets peaked at 37.11%. The overlapping tuning buckets reported no surplus or surplus charges. Some buckets cover more than one workload or a setup interval, so the guest samples remain the source for comparisons among profiles. The original and corrected Maximum health exports cover all three incident buckets and all five tuning send windows. Every five-minute maximum for aggregate, instance, system, and attached-EBS health was zero in those windows. The intervening Minimum export remains in the local archive and is excluded from the comparison. CloudWatch health checks report infrastructure alarms at their own sampling cadence and cannot resolve the source of a short HTTP or SSH delay. [Normalized points](credit-samples-normalized.csv) · [Coverage and raw hashes](raw-coverage.json)

<!-- page -->
## AWS CloudWatch reference charts
![Markers 1–3 show the initial stress stop, corrected stress outage, and third-attempt throughput dip.](graphs/aws-cloudwatch-ec2.png)
[CloudWatch normalized CSV and metadata](https://github.com/LinCai-prog/CS6650-Assignment3/tree/main/results/aws-benchmarks/20261204T232133Z/cloudwatch)
The first corrected stress attempt recorded a genuine 25.60 s gap at the local writer, while the broker sampled on schedule and the client logged 78 HTTP timeouts. Consumer confirmed counters advanced by 22 during the gap. Processing CPU fell during this period, and the Mac recorded Wi-Fi link and disassociation events. The evidence identifies a connectivity disturbance in this measured interval and leaves its first cause and earlier failures unresolved.
Before the third 1M attempt, the user confirmed the Mac would stay stationary and plugged in on the same Wi-Fi. The eight-minute preflight logged 479 healthy ALB observations, 20 successful SSH checks, and a 1.12 s maximum writer sample gap. One diagnostic burst did not identify the active interface and showed no simultaneous transport interruption. Both the automatic flag and reviewed result are preserved. The guarded run used the original 1,000/s offer and five-second timeout.

<!-- page -->
## AWS stress throughput dip

The third 1M stress attempt stayed at a 1,000/s target. We compared three adjacent one-minute windows around the checkpoint that recorded about 370K committed swipes. Exact CSV timestamps count logical sends and client-observed HTTP 201 responses. RabbitMQ figures use management counter deltas summed across the ten swipe queues. Consumer v3 samples approximate the same boundaries to within one second and count delivery registrations and confirmed new swipe rows.

| PST window | Client sends/s | Client HTTP 201/s | RabbitMQ delivers/s | Consumer registers/s | New PostgreSQL swipes/s |
| --- | --- | --- | --- | --- | --- |
| 17:51:15–17:52:15 | 973.3 | 973.2 | 972.0 | 973.5 | 972.5 |
| 17:52:15–17:53:15 | 788.9 | 789.0 | 832.7 | 789.2 | 789.4 |
| 17:53:15–17:54:15 | 986.4 | 986.4 | 947.4 | 986.4 | 986.5 |

Both Tomcat targets logged final HTTP 201s by response-end timestamp. During the dip they logged 23,665 and 23,668 respectively, or 788.9/s combined. The two surrounding minutes recorded 973.3/s and 986.4/s combined. Both targets slowed by the same proportion, which weighs against a target imbalance. [Per-target logs](stress-retry-2/per-ingest-access.json) · [Tomcat timestamp implementation](https://raw.githubusercontent.com/apache/tomcat/9.0.124/java/org/apache/catalina/valves/AbstractAccessLogValve.java)

Broker management counters advance in steps, so the exact differences across streams and nominal five-second sample times cannot be read as pipeline lag. RabbitMQ reported zero redeliveries in all three windows. Consumer delivery registrations and new committed swipes tracked each other closely. PostgreSQL recorded zero sampled lock waiters. The JDBC pool had zero sampled waiters, and the transaction p95 histogram upper bound remained 32.768 ms. Processing CPU fell from 61.9% to 41.1% in the dip. PostgreSQL CPU fell from 7.9% to 6.9%, and both ingest hosts remained below 11% mean CPU.

Client HTTP p50 stayed near 20 ms, while p95 rose from 86.5 ms to 226.4 ms and dropped to 86.8 ms in the following minute. The synchronous workers wait for a response before starting another logical send. Reconstructed send-to-response intervals occupied all 96 client workers for 12.4 seconds during the dip, versus 1.5 seconds before and 0.7 seconds after. Mean occupied workers rose from 31.7 to 46.7, then fell to 30.6. The client used less sampled CPU in the dip, 18% of one core versus 25% before. These observations support HTTP waiting as the immediate limit on realized sends. The data locates the reduction by HTTP acceptance, ahead of PostgreSQL. It does not isolate whether the initial delay came from the client, Wi-Fi, the ALB path, ingest request handling or publisher confirms. Per-target request duration, Tomcat busy-thread utilization and publisher confirm latency were unavailable. The Mac stayed on the active Wi-Fi route at every five-second observation. No active-interface link-down was logged during the run. The paired telemetry trace stayed within its five-second freshness limit, which distinguishes this dip from the earlier loss of telemetry.

At 17:51:56.130 PST, resort 4 had 141 unacknowledged messages and zero ready. The next sample at 17:51:57.128 showed seven unacknowledged on resort 4 and eight at the busiest resort. Resort 4 briefly rose again to 93 unacknowledged at 17:52:00.141, then fell to two at 17:52:01.133. At the 17:53:16.232 checkpoint sample the largest resort queue had 10 unacknowledged and zero ready. The initial peak preceded the 370K minute and cleared within one broker sample interval. These are brief delivery/ACK backlogs. The data does not establish their specific cause or link them causally to the subsequent one-minute throughput dip.

The 17:50–17:55 PST CloudWatch bucket showed 71.63 Processing CPU credits and 52.51% average CPU, with positive credit balances on all four hosts. There were zero surplus credits, zero surplus credits charged, and zero failed instance or attached-EBS health checks in the overlapping bucket. Those five-minute readings weigh against CPU credit depletion and cannot resolve sub-minute scheduling or transport delays. [AWS CloudWatch analysis](cloudwatch/credit-summary.md)

[Matched rates and queue samples](stress-370k-dip.json) · [RabbitMQ management history](stress-370k-broker-queue-history.json) · [Source analysis](analyze-stress-dip.py) · [RabbitMQ counter definitions](https://www.rabbitmq.com/docs/http-api-reference)
[Aligned AWS stress evidence](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/aws-benchmarks/20261204T232133Z/STRESS_370K_THROUGHPUT_DIP.md)

## AWS monitoring reliability
Broker sampling intervals use RabbitMQ's source UTC timestamps. Broker-to-writer measures the interval from source creation to the local forwarding process. Writer-to-guard measures the remaining local interval. A timing measured before the local writer does not by itself distinguish network, SSH process buffering, or scheduling.
Observation threshold counts overlap. A sample over five seconds also counts against the three- and one-second thresholds. The original baseline and stress telemetry carries source intervals only. Historical end-to-end delay attribution remains unverified.
| AWS run / timing boundary | Samples | p50 / p95 / p99 ms | Max ms | Above 1 / 3 / 5 s |
| --- | --- | --- | --- | --- |
| Initial 500K attempt · Broker interval | 912 | 1,001.0 / 1,010.0 / 1,018.0 | 1,033.0 | 567 / 0 / 0 |
| Fresh 500K baseline · Broker interval | 969 | 1,001.0 / 1,009.0 / 1,020.0 | 1,048.0 | 634 / 0 / 0 |
| Fresh 500K baseline · Broker to local writer | 970 | 7.7 / 61.7 / 113.9 | 478.7 | 0 / 0 / 0 |
| Fresh 500K baseline · Local writer to guard | 956 | 26.8 / 50.8 / 53.8 | 55.4 | 0 / 0 / 0 |
| Fresh 500K baseline · Broker to guard total | 956 | 39.7 / 91.1 / 164.4 | 488.4 | 0 / 0 / 0 |
| 30-minute endurance · Broker interval | 2,016 | 1,001.0 / 1,016.0 / 1,034.0 | 1,137.0 | 1272 / 0 / 0 |
| 30-minute endurance · Broker to local writer | 2,017 | 8.6 / 62.6 / 109.1 | 3,645.9 | 3 / 1 / 0 |
| 30-minute endurance · Local writer to guard | 1,996 | 26.6 / 50.9 / 53.7 | 58.2 | 0 / 0 / 0 |
| 30-minute endurance · Broker to guard total | 1,996 | 39.5 / 94.4 / 149.5 | 3,691.5 | 3 / 1 / 0 |
| Rate qualification · Broker interval | 224 | 1,001.0 / 1,006.0 / 1,025.0 | 1,034.0 | 153 / 0 / 0 |
| Rate qualification · Broker to local writer | 225 | 7.2 / 666.2 / 3,657.2 | 3,755.0 | 9 / 3 / 0 |
| Rate qualification · Local writer to guard | 215 | 25.6 / 50.9 / 53.6 | 54.1 | 0 / 0 / 0 |
| Rate qualification · Broker to guard total | 215 | 35.5 / 712.3 / 3,682.6 | 3,786.7 | 9 / 3 / 0 |
| Initial 1M attempt · Broker interval | 1,032 | 1,001.0 / 1,015.0 / 1,045.0 | 1,118.0 | 658 / 0 / 0 |
| First corrected 1M attempt · Broker interval | 955 | 1,001.0 / 1,015.0 / 1,038.0 | 1,097.0 | 598 / 0 / 0 |
| First corrected 1M attempt · Broker to local writer | 956 | 9.1 / 144.3 / 15,666.4 | 24,647.8 | 33 / 25 / 20 |
| First corrected 1M attempt · Local writer to guard | 918 | 26.5 / 51.0 / 54.3 | 58.8 | 0 / 0 / 0 |
| First corrected 1M attempt · Broker to guard total | 918 | 42.9 / 107.8 / 898.8 | 3,900.6 | 9 / 3 / 0 |
| Third 1M attempt · Broker interval | 1,187 | 1,001.0 / 1,010.0 / 1,023.0 | 1,046.0 | 785 / 0 / 0 |
| Third 1M attempt · Broker to local writer | 1,188 | 11.4 / 68.1 / 190.1 | 707.6 | 0 / 0 / 0 |
| Third 1M attempt · Local writer to guard | 1,168 | 27.0 / 50.4 / 53.8 | 55.2 | 0 / 0 / 0 |
| Third 1M attempt · Broker to guard total | 1,168 | 42.7 / 99.5 / 209.3 | 746.9 | 0 / 0 / 0 |
| Tuning b100-f100 · Broker interval | 252 | 1,001.0 / 1,005.0 / 1,013.0 | 1,025.0 | 177 / 0 / 0 |
| Tuning b100-f100 · Broker to local writer | 253 | 10.1 / 55.5 / 77.1 | 80.8 | 0 / 0 / 0 |
| Tuning b100-f100 · Local writer to guard | 243 | 25.9 / 51.4 / 54.1 | 55.2 | 0 / 0 / 0 |
| Tuning b100-f100 · Broker to guard total | 243 | 40.5 / 73.9 / 113.3 | 129.4 | 0 / 0 / 0 |
| Tuning b1000-f500 · Broker interval | 253 | 1,001.0 / 1,005.0 / 1,009.0 | 1,019.0 | 172 / 0 / 0 |
| Tuning b1000-f500 · Broker to local writer | 254 | 10.3 / 69.0 / 118.8 | 231.2 | 0 / 0 / 0 |
| Tuning b1000-f500 · Local writer to guard | 246 | 30.1 / 51.2 / 53.1 | 55.2 | 0 / 0 / 0 |
| Tuning b1000-f500 · Broker to guard total | 246 | 45.1 / 95.7 / 160.7 | 272.7 | 0 / 0 / 0 |
| Tuning b500-f100 · Broker interval | 257 | 1,001.0 / 1,005.0 / 1,015.0 | 1,050.0 | 181 / 0 / 0 |
| Tuning b500-f100 · Broker to local writer | 258 | 10.4 / 70.1 / 115.8 | 265.0 | 0 / 0 / 0 |
| Tuning b500-f100 · Local writer to guard | 250 | 26.5 / 50.9 / 54.0 | 55.0 | 0 / 0 / 0 |
| Tuning b500-f100 · Broker to guard total | 250 | 41.1 / 99.7 / 160.1 | 310.4 | 0 / 0 / 0 |
| Tuning b5000-f1000 · Broker interval | 253 | 1,001.0 / 1,010.0 / 1,020.0 | 1,046.0 | 163 / 0 / 0 |
| Tuning b5000-f1000 · Broker to local writer | 254 | 10.6 / 63.3 / 96.8 | 181.1 | 0 / 0 / 0 |
| Tuning b5000-f1000 · Local writer to guard | 246 | 27.3 / 52.4 / 54.8 | 55.2 | 0 / 0 / 0 |
| Tuning b5000-f1000 · Broker to guard total | 246 | 42.3 / 98.0 / 144.1 | 227.5 | 0 / 0 / 0 |
| Tuning b5000-f500 · Broker interval | 254 | 1,001.0 / 1,007.0 / 1,019.0 | 1,026.0 | 166 / 0 / 0 |
| Tuning b5000-f500 · Broker to local writer | 255 | 10.6 / 74.0 / 117.6 | 139.1 | 0 / 0 / 0 |
| Tuning b5000-f500 · Local writer to guard | 247 | 25.4 / 50.6 / 54.4 | 55.2 | 0 / 0 / 0 |
| Tuning b5000-f500 · Broker to guard total | 247 | 39.2 / 112.0 / 135.6 | 166.8 | 0 / 0 / 0 |

## AWS infrastructure bottleneck analysis
| AWS run | Ingest 1 / 2 HTTP 201 | Ingest 1 / 2 host CPU % | Processing host CPU % | DB writer active / waiting peak |
| --- | --- | --- | --- | --- |
| Fresh 500K baseline | 249,999 / 250,001 | 6.5 / 5.6 | 38.0 | 1 / 0 |
| Third 1M attempt | 500,000 / 500,000 | 9.3 / 8.1 | 50.4 | 2 / 0 |
| 30-minute endurance | 684,699 / 684,701 | 8.2 / 7.1 | 43.7 | 3 / 0 |
| First corrected 1M attempt | 386,065 / 386,065 | 8.9 / 8.2 | 49.1 | 3 / 0 |

| AWS run | Ingest 1 / 2 peak Tomcat MiB | Processing peak Consumer MiB | Aggregate POST p95 ms |
| --- | --- | --- | --- |
| Fresh 500K baseline | 428 / 420 | 1,568 | 95.6 |
| Third 1M attempt | 537 / 529 | 1,958 | 93.7 |
| 30-minute endurance | 397 / 389 | 1,566 | 90.7 |
| First corrected 1M attempt | 476 / 470 | 1,569 | 93.7 |
A one-minute endurance sample counted 21,954 HTTP 201 responses on Ingest 1 and 21,955 on Ingest 2. The existing target access logs record response status and no request duration. The OS snapshots showed 50 and 49 connector-named threads. These are thread counts, and the busy-thread utilization is unverified.
Per-target HTTP latency and RabbitMQ publish-to-confirm latency are unverified. The publisher returns HTTP 201 after a confirm and the aggregate client latency includes that time. Available logs cannot separate confirm time from HTTP routing, channel checkout, server time and WAN latency.
Telemetry goes directly from Processing to the Mac and does not traverse the ALB or either ingest node. CPU and scheduling pressure were more visible on Processing than on the individual ingest hosts, and the sampled target distribution showed no imbalance. These runs provide no evidence that adding two more ingest instances would resolve the observed telemetry stops or improve sustained throughput at the measured offers.

<!-- page -->
## Fresh 500K baseline post-drain query timings on AWS
| AWS route or query | Samples | p50 / p95 / p99 ms |
| --- | --- | --- |
| HTTP stats | 20 | 44.3 / 100.7 / 101.7 |
| HTTP metrics | 5 | 2,557.8 / 2,615.3 / 2,615.3 |
| SQL skier stats | 20 | 1.0 / 1.4 / 1.4 |
| SQL resort leaderboard | 12 | 0.6 / 0.8 / 0.8 |
| SQL visited resorts | 20 | 0.3 / 0.4 / 0.5 |
| SQL active skiers 60s | 12 | 20.9 / 26.1 / 26.1 |
| SQL active skiers full | 7 | 275.2 / 313.8 / 313.8 |
| SQL swipe rate | 5 | 142.2 / 153.6 / 153.6 |
| SQL top skiers | 5 | 377.1 / 401.0 / 401.0 |
| SQL top resorts | 5 | 159.6 / 176.6 / 176.6 |
| SQL skier participation | 5 | 1,322.5 / 1,583.9 / 1,583.9 |
SQL measures psql timing on the AWS database host. HTTP includes the round trip from the Mac to the AWS ALB. Post-drain API measurements use the associated swipe-ingest time window.

<!-- page -->
## Third 1M attempt post-drain query timings on AWS
| AWS route or query | Samples | p50 / p95 / p99 ms |
| --- | --- | --- |
| HTTP stats | 20 | 37.2 / 105.0 / 105.9 |
| HTTP metrics | 5 | 4,722.0 / 5,049.5 / 5,049.5 |
| SQL skier stats | 20 | 2.4 / 3.2 / 3.5 |
| SQL resort leaderboard | 12 | 1.0 / 2.1 / 2.1 |
| SQL visited resorts | 20 | 0.3 / 0.4 / 0.4 |
| SQL active skiers 60s | 12 | 39.5 / 49.1 / 49.1 |
| SQL active skiers full | 7 | 578.9 / 654.6 / 654.6 |
| SQL swipe rate | 5 | 289.4 / 318.4 / 318.4 |
| SQL top skiers | 5 | 661.8 / 696.4 / 696.4 |
| SQL top resorts | 5 | 314.1 / 321.6 / 321.6 |
| SQL skier participation | 5 | 2,643.0 / 2,812.8 / 2,812.8 |
SQL measures psql timing on the AWS database host. HTTP includes the round trip from the Mac to the AWS ALB. Post-drain API measurements use the associated swipe-ingest time window.

<!-- page -->
## 30-minute endurance post-drain query timings on AWS
| AWS route or query | Samples | p50 / p95 / p99 ms |
| --- | --- | --- |
| HTTP stats | 20 | 34.2 / 98.9 / 101.9 |
| HTTP metrics | 5 | 7,287.2 / 7,785.2 / 7,785.2 |
| SQL skier stats | 20 | 0.9 / 1.1 / 1.3 |
| SQL resort leaderboard | 12 | 0.6 / 1.0 / 1.0 |
| SQL visited resorts | 20 | 0.2 / 0.3 / 0.3 |
| SQL active skiers 60s | 12 | 23.6 / 27.7 / 27.7 |
| SQL active skiers full | 7 | 851.1 / 955.0 / 955.0 |
| SQL swipe rate | 5 | 409.4 / 418.7 / 418.7 |
| SQL top skiers | 5 | 998.5 / 1,018.9 / 1,018.9 |
| SQL top resorts | 5 | 508.1 / 555.4 / 555.4 |
| SQL skier participation | 5 | 4,081.7 / 4,578.7 / 4,578.7 |
SQL measures psql timing on the AWS database host. HTTP includes the round trip from the Mac to the AWS ALB. Post-drain API measurements use the associated swipe-ingest time window.
The 20 standalone HTTP Stats probes had a p95 of 98.86 ms. At the SQL layer, skier stats, resort top 100, visited resorts and the 60-second active count met their respective targets. The full-window active count was 954.99 ms p95 against a 500 ms target.
Combined Metrics p95 was 7.79 s from five requests. With five observations, it is also the sampled maximum. Standalone participation had the largest analytics SQL p95 at 4.58 s. One EXPLAIN measured 4.34 s and 7,397 temp blocks written. Independent SQL percentiles do not form a single HTTP timing trace.
The first query harness used a percent-encoded UTC offset. Java 11 rejected the decoded +00:00 timestamp. The same request with Z succeeded. The corrected harness ran read-only queries unchanged, and both attempts remain in the evidence.

<!-- page -->
## AWS active-skier query scalability
Each full-window timing uses the same exact distinct-skier query on the associated workload's warmup and main window. Each case also measures a 60-second window after drain. Plans are the analyzed SQL equivalent, recorded separately from the repeated timings.
| AWS case / window | Matched events | p50/p95/p99 ms | Shared hit / read | Temp read / write |
| --- | --- | --- | --- | --- |
| 500K baseline full | 500,000 | 275.2 / 313.8 / 313.8 | 30,453 / 0 | 606 / 610 |
| 500K baseline 60 s | 34,127 | 20.9 / 26.1 / 26.1 | 11,368 / 0 | 0 / 0 |
| 1M stress full | 1,000,000 | 578.9 / 654.6 / 654.6 | 73,232 / 0 | 1,211 / 1,219 |
| 1M stress 60 s | 56,171 | 39.5 / 49.1 / 49.1 | 26,274 / 0 | 0 / 0 |
| Endurance full | 1,369,400 | 851.1 / 955.0 / 955.0 | 712,344 / 15,022 | 0 / 0 |
| Endurance 60 s | 40,040 | 23.6 / 27.7 / 27.7 | 16,076 / 0 | 0 / 0 |
500K baseline used Index Only Scan time_skier_idx with a sort node. The full window was 15.39 minutes and the single analyzed plan ran in 412.8 ms.
1M stress used Index Only Scan time_skier_idx with a sort node. The full window was 18.90 minutes and the single analyzed plan ran in 682.7 ms.
Endurance used Index Only Scan skier_resort_idx with no sort node in the saved plan. The full window was 32.69 minutes and the single analyzed plan ran in 922.5 ms.
Full-window SQL p95 against the 500 ms target was 500K baseline 313.81 ms (met), 1M stress 654.63 ms (missed), Endurance 954.99 ms (missed). The three measured 60-second windows met the target.
Metrics verifies the full-window matching counts. The narrow rows show actual scan output. All I/O counts are PostgreSQL blocks. The AWS experiments reused one database with earlier days retained. Different matched counts, window lengths, cache states and plan choices limit this comparison to the tested windows.

<!-- page -->
## AWS query bottlenecks and optimization trade-offs
The 60-second active count scanned 40,040 matching entries through the time/skier index and completed at 27.75 ms SQL p95. The full endurance window scanned 1,369,400 matching rows through the skier-first index and reached 954.99 ms p95. It missed the 500 ms target. The plan's ordered index scan removed the explicit sort and still had to traverse the broad range. The actual scanned scope and the number of distinct-ID operations explain the different latencies.
Participation's largest plan cost was a sort feeding a distinct aggregate over 1,369,400 matching swipes. The saved AWS plan wrote 7,397 temporary blocks and returned ten activity-date/resort groups, compared with about 1.28 million estimated groups.
Session-level work_mem is a candidate for a later read-only experiment. More memory can reduce temporary I/O, while concurrent sessions and multiple sort or hash operators can multiply memory consumption. [PostgreSQL memory settings](https://www.postgresql.org/docs/17/runtime-config-resource.html)
A participation ordering index on UTC activity date, resort and skier could reduce sort work for broadly aligned windows. Timestamp selectivity and range boundaries may favor existing indexes. Additional index maintenance increases storage, WAL and write work. [PostgreSQL indexes](https://www.postgresql.org/docs/17/indexes-intro.html)
A rollup keyed by UTC date, resort and skier can remove raw-swipe processing for full-day participation. Arbitrary boundaries need exact membership or raw boundary rows, and distinct counts across dates cannot be added because skiers repeat. Synchronous maintenance adds writes and asynchronous maintenance adds read staleness.
A materialized view can make repeated dashboards quicker between refreshes. Refreshes consume database I/O, and cached results are only current as of the last refresh. Concurrent refresh needs a qualifying unique index. [PostgreSQL materialized view refresh](https://www.postgresql.org/docs/17/sql-refreshmaterializedview.html)
These proposals are for later review. All reported benchmark measurements used the existing schema, indexes and database settings.

## Stats API functional validation and consistency
The deterministic local integration test accepted a swipe while the Consumer was stopped. GET /server-v2/skiers/42/stats returned four committed runs and 752 total vertical. After restart and drain, the same route returned five runs and 1,025 total vertical. The test compared the entire response with the Metrics API skierStats object. Appendix A includes the actual HTTP request and JSON.
The public AWS Stats check also returned five runs and 1,025 vertical for skier 42. HTTP 201 acknowledges RabbitMQ acceptance. Stats becomes current after the PostgreSQL batch transaction commits, so a Stats request immediately following a swipe can show the previous totals.
[Local deterministic test](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/stage7/runs/20261201T202526Z-17b149/deterministic/live-and-recovery.json) · [AWS Stats result](https://github.com/LinCai-prog/CS6650-Assignment3/blob/main/results/aws-benchmarks/20261204T232133Z/alb-validation/skier-42-stats.json)

<!-- page -->
## Existing state and the cache decision
Consumer v3 keeps the live leaderboard, pending-event claims and exact committed-event membership in memory. Ingest stores subscriber state and requests generation-aware recovery snapshots. PostgreSQL atomically maintains skier_daily_totals alongside each new swipe. Stats reads these totals and calculates favorite lifts from indexed history. The top 100 uses durable pre-aggregated totals, and visited resorts reads indexed swipe history.
AWS PostgreSQL uses 128 MiB of shared buffers and also benefits from the Linux page cache. Existing composite indexes keep selective reads small. Query plans record hits, reads and temporary blocks. The 4 GiB effective_cache_size value is a planning estimate.
No external application result cache was added. Skier stats, top 100 and visited resorts were well within their measured AWS targets. The Stats API reads committed data and can lag a broker-accepted swipe during write-behind. A separate cache would need commit-aware invalidation or versioning, a defined freshness contract, and operational policies for expiry, failover, and refill.
Repeated dashboard windows could justify bounded caching with explicit TTL or a committed watermark. Arbitrary start and end timestamps and filters generate many distinct keys. Cache hits depend on actual repeated keys. A future project could measure reuse and then compare caching repeat queries with durable rollups and materialized summaries. Caching does not remove the broad scan cost for the first request for each new window.
## Evidence
The AWS benchmark session is 20261204T232133Z. Its evidence includes configurations, PostgreSQL and HTTP exports, query plans, RabbitMQ samples, EC2 host samples, Consumer v3 metrics, and all guarded run outcomes. A compact evidence ZIP is embedded in the combined Canvas PDF for viewers that support opening attachments.
[AWS evidence index](https://github.com/LinCai-prog/CS6650-Assignment3/tree/main/results/aws-benchmarks/20261204T232133Z) · [Local evidence index](https://github.com/LinCai-prog/CS6650-Assignment3/tree/main/results/local-benchmarks/20261201-local)

<!-- page -->
## AWS Metrics API · Fresh 500K baseline
![Actual HTTP 200 response excerpt from the AWS Java load client.](baseline-retry/metrics-api-log.png)

<!-- page -->
## AWS Metrics API · Third 1M attempt
![Actual HTTP 200 response excerpt from the AWS Java load client.](stress-retry-2/metrics-api-log.png)

<!-- page -->
## AWS Metrics API · 30-minute endurance
![Actual HTTP 200 response excerpt from the AWS Java load client.](endurance/metrics-api-log.png)
