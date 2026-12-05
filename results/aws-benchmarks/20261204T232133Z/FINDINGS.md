The highest demonstrated AWS commit rate was 945.8 unique swipes/s in the Stress case. The offered rates were bounded by the planned profiles, so the results do not determine the system's maximum capacity.

From baseline to stress, POST p95 moved from 95.6 to 93.7 ms. JDBC transaction p95 upper bounds were 32.8 and 32.8 ms. Peak single-resort queue depth moved from 56 to 141 messages. The measurements separate client response time from database transaction latency.

In the stress case, processing was the busiest sampled Linux guest at 50.4% mean CPU. The database guest averaged 8.1% CPU and 8.1% iowait. The write pool peaked at 0 waiters. These samples help locate pressure, but do not establish a CPU ceiling or attribute steal time to credit exhaustion.

The database guest block-device counters averaged 0.00 MiB/s reads and 16.60 MiB/s writes in that case. The PostgreSQL I/O counters are reported separately from guest device I/O.

In endurance, Consumer v3 service memory went from 786 MiB in the first-decile median to 1,513 MiB in the last-decile median. The same process retained exact committed event IDs from prior cases. The sampled growth does not establish a memory leak or a long-term upper bound.

Processing retained at least 17.32 GiB of root filesystem free space. The database retained at least 35.62 GiB. The consumer ended with 0 unresolved events.

The first baseline stopped on the original five-second stale-telemetry guard. Broker samples stayed about one second apart at their source, with a 44-message maximum resort depth. PostgreSQL contained exactly 489,678 matching recorded HTTP 201 payloads and 96 further committed event IDs at shutdown. The baseline did not reach the required volume and the interrupted CSV cannot verify the remaining in-flight responses.

The first stress stopped on the original five-second stale-telemetry guard. Broker samples stayed about one second apart at their source, with a 45-message maximum resort depth. PostgreSQL contained exactly 835,404 matching recorded HTTP 201 payloads and 525 further committed event IDs at shutdown. The stress did not reach the required volume and the interrupted CSV cannot verify the remaining in-flight responses.
