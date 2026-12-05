# AWS stress rerun interruption, December 4, 2026

The first corrected-guard stress rerun used day 45, the unchanged 1,000/s offer, and the existing AWS infrastructure. It stopped at the five-second telemetry freshness limit. The local process exported 772,044 HTTP 201 responses. All recorded payloads matched PostgreSQL. The first verification snapshot held 772,054 distinct events and a subsequent count found 772,056. The two snapshots remain separate. This run failed the 1M completion requirement.

| Time PST | Correlated evidence |
| --- | --- |
| 5:11:27 | Ingest 1 and Ingest 2 returned 72 HTTP 201 responses each, following roughly 900 combined per second in preceding seconds. |
| 5:11:28.297 | RabbitMQ generated the last sample the guard would see before stopping. Maximum per-resort depth in it was 3. It reached the local writer at 5:11:28.351. |
| 5:11:29.299 | The next broker sample was generated on time. The local writer did not receive it until 5:11:53.947. Broker sampling itself continued at roughly one second intervals. |
| 5:11:30.220 | The Java client recorded its last HTTP 201. The log recorded 78 request timeouts. The plain retry messages have no individual timestamps. Both Tomcat logs still recorded 201 responses. |
| 5:11:31.006 | The Consumer confirmed counter had advanced by 20 since its 5:11:29.006 sample. Buffered work and the JDBC queue were clear in these sampled frames. |
| 5:11:33.381 | The corrected guard stopped the sender after 5.012 s without a fresh observation. Neither the observed broker depth nor the per-resort threshold triggered the stop. |
| 5:11:34–5:11:51 | macOS Wi-Fi diagnostics logged disassociation, link-down and link-up activity with en0 link-up and roaming events. The Mac's default route used en0. The local power log showed no sleep/wake transition in this interval. |
| 5:11:47–5:11:49 | Both Tomcat targets returned one additional 201 each at 5:11:47. Consumer confirmed counters increased by two by 5:11:49. This was after guard shutdown and while the telemetry writer was still receiving no samples. |
| 5:11:53.947 | Delayed broker telemetry reached the local writer. The interval between local writer receipts was 25.596 s. The first delayed sample was 24.648 s old at receipt. |
| 5:12:02–5:12:03 | Each Tomcat target returned one additional 201. Consumer confirmed counters advanced by two by 5:12:03. A later PostgreSQL count found 772,056 unique events. |

[Transport trace](stress-retry/transport-incident.json) · [Guard stop](stress-retry/guard/stale-telemetry-trigger.json) · [Tomcat responses by second](stress-retry/incident-tomcat-responses.json) · [PostgreSQL late event timestamps and count](stress-retry/incident-postgres-events.log) · [Local Wi-Fi event categories](mac-wifi-link-timeline.json) · [Partial payload match](stress-retry/partial-integrity.json)

## Backend and local resource comparison

Consumer confirmed counters are reported after durable writes. They show commits continued during the local telemetry gap. PostgreSQL monitoring continued every two seconds and showed zero sampled lock waiters in the incident window. PostgreSQL track_commit_timestamp was off. The event_time column is the ingest timestamp, so the SQL event records do not establish wall-clock commit time themselves.

| Host or service | Before 5:11:28 | During the receipt gap |
| --- | --- | --- |
| Processing Linux guest | 37.48% mean CPU, 56.36% p95, 4.10% peak steal in the preceding minute | 3.53% mean CPU, 3.98% p95, 1.39% peak steal |
| Ingest 1 | 6.72% mean CPU | 0.50% mean CPU |
| Ingest 2 | 5.91% mean CPU | 0.20% mean CPU |
| RabbitMQ container | Recent samples varied from 1.67% to 80.41% of one core as the offer changed | Two samples near 1% of one core |
| PostgreSQL | 8.07% mean guest CPU preceding the gap | SQL counters advanced. The host sampler provided insufficient in-window samples to estimate guest CPU. |
| Mac Java sender | CPU and RSS snapshots continued at ten-second intervals | Java GC max for the run was 27.8 ms. The local power log contained no sleep/wake transition. |

The logs show the sender lost timely responses on the ALB path while broker telemetry was delayed before it reached the local writer. Broker sampling and some backend writes continued. Processing and ingest CPU fell during the gap. The overlapping local Wi-Fi link transitions provide evidence of a local connectivity disturbance during this interruption. The data do not identify the first cause, the access point or upstream link behavior, and do not establish the cause of either earlier guard stop. CloudWatch balance and surplus CSVs were unavailable at this point. A CPU credit cause cannot be confirmed or ruled out from guest CPU and steal samples alone.

## Successful controls and readiness

The successful corrected-guard 500K baseline used the same guard and recorded an observation age p95 of 91.1 ms and a maximum of 488.4 ms. The successful endurance case recorded p95 94.4 ms and maximum 3.69 s. Neither exceeded five seconds. The failed stress rerun recorded twenty samples above five seconds from broker source to local writer. Those delayed rows arrived after the guard had made its decision. Whole-case and per-boundary distributions are preserved separately.

A 75-second read-only check after the interruption observed 75 ready ALB health responses and 75 broker samples. The largest local writer gap was 1.09 seconds. This established short-term recovery. It did not certify that the same access connection would remain stable during the full 1M workload. The next run should preserve the 1,000/s offer and corrected guard, use a fresh day, and pair broker, writer and guard observation timestamps. [Recovery probe](transport-check-011334/result.json) · [Timing comparison](telemetry-timing-summary.json)

After reviewing the incident, the user reported that the MacBook may have been moving or in an elevator during earlier interruptions. This is a plausible explanation for the observed Wi-Fi events. It is user-reported context, and the exact movement and network state at each interruption are unverified.

The first full Wi-Fi preflight recorded 479 successful health checks, 20 successful SSH checks, 480 broker samples, and no route failure. Its 1.914 s maximum writer gap aligned with a Wi-FiManager disassociation and link-down cluster at 5:25:49 PM PST. The benchmark did not start. The next read-only check was cancelled before any sender started when the user confirmed that the Mac was now stationary, connected to power, and would remain in place. A new full eight-minute preflight was started from that confirmation. The source interface remains Wi-Fi. No AWS network, application, offered rate, broker polling, or five-second safety limit changed. [First Wi-Fi preflight](wifi-preflight-012206/result.json) · [Transition category evidence](wifi-preflight-transition-details.log)
