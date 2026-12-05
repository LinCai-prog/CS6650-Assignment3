# Infrastructure and monitoring review

The queue sampler runs on Processing. A noninteractive SSH stream carries its broker-side JSON samples to a local writer, and the local guard consumes that file. Neither ingest node nor the ALB is on this path. Ingest traffic can indirectly add work to the shared RabbitMQ and Consumer host. The recorded delays do not establish the cause of either earlier guard stop. [Failure investigation](TELEMETRY_INVESTIGATION.md) · [Per-run timestamp metrics](telemetry-timing-summary.json)

## Ingest layer

During the observed endurance minute from 4:21:28 to 4:22:28 PM PST, Ingest 1 recorded 21,954 HTTP 201 responses and Ingest 2 recorded 21,955. During the endurance main phase observed at that point, Linux guest CPU averaged 8.35% and 7.21%, respectively. Sampled systemd service memory peaked at 367.64 MiB and 359.14 MiB. A point-in-time OS check showed 50 and 49 connector-named threads and JVM RSS of about 249 and 240 MiB. Connector-named threads include idle threads. The deployed access log has no duration field. The available runtime exposes no Tomcat busy-thread counter in this evidence, and the load-client CSV records aggregate ALB round-trip latency without a target identifier. Per-target HTTP latency and Tomcat busy-thread utilization therefore remain unverified. [Request time slice](ingest-recent-access.json) · [Host 1 observation](ingest1-observability.log) · [Host 2 observation](ingest2-observability.log)

The source waits for a RabbitMQ publisher confirm before returning HTTP 201. Ingest has a 24-channel pool per node. Neither the broker nor the ingest logs independently measure publish-to-confirm or channel checkout latency. HTTP latency includes that work, so it cannot be attributed to one stage from these files alone. [Publisher implementation](../../../server-v2/src/main/java/rabbitmq/SwipePublisher.java) · [Ingest runtime](ingest1-runtime.log)

## Processing, database and load client

The shared Processing Linux guest averaged 45.88% CPU during the interrupted stress sample and 43.22% during the in-progress endurance sample. Its stress CPU steal peaked at 32.57% in a five-second sample. This indicates exposure to guest scheduling delay and cannot establish CPU credit exhaustion without CloudWatch. Sampled RabbitMQ used about 67% and 65% of one core on average in those two windows, with short peaks above one core. Consumer cgroup CPU averaged about 27% and 25% of one core and the in-progress endurance cgroup peaked near 1,055 MiB. These values use different denominators from the two-vCPU host percentages. [Per-layer samples](infrastructure-layer-summary.json)

The database guest averaged about 7% CPU in those windows. The observed write pool peaked at two active connections during the interrupted stress and three during the in-progress endurance, with zero waiters. The Mac sender observed during endurance used a mean of 17.1% and a maximum of 57.0% of one core during the sampled window, peaking at 381 MiB RSS. The longest Java GC pause observed at that point was about 30 ms. Java GC samples do not measure Mac network latency or scheduling of the separate telemetry process.

The results give no observed ingest CPU, memory, request imbalance or queue-pressure basis for expanding from two to four ingest targets. Processing co-location and burstable-instance scheduling have more observable pressure than ingest or the database in these samples. The test did not establish a hard capacity ceiling or show that any layer caused the old failures. The aggregate HTTP distribution does not separate WAN, Tomcat, publisher confirmation and sender pacing time.

## Stationary Wi-Fi preflight before the third 1M attempt

The user reported possible movement during earlier interruptions and confirmed that the Mac would stay stationary and on power for the remaining benchmarks. The third attempt continued over the same Wi-Fi route. The eight-minute preflight from 17:32:50 to 17:40:50 PST recorded 479 successful ALB health observations covering both ingest targets, 20 successful SSH checks across all four hosts, 96 active en0 observations, stable public IP, and 480 samples from the empty broker queues. The maximum local-writer sample gap was 1.120 s and maximum broker-to-writer age was 172.2 ms.

The preflight script initially marked the result FAIL because 26 Wi-Fi diagnostic lines contained “disassociated” in an 18.1 ms burst. None identified the active interface or an explicit link-down, and nearby HTTP and broker samples remained healthy. The reviewed PASS records the supporting observations and preserves the original automated result. The benchmark continued with the existing five-second freshness and 1,000-message queue guard, independent of the preflight diagnostic classification.

[Reviewed result](wifi-preflight-013250/reviewed-result.json) · [Original automated result](wifi-preflight-013250/result.json) · [Prior corrected stress interruption](STRESS_RERUN_INCIDENT.md)
