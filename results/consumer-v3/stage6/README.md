# Consumer v3 Stage 6 review and validation

## Stage 2 and 3 follow-up

| Coverage gap | Focused verification |
| --- | --- |
| Elapsed-time quantum | A controlled monotonic clock reaches the exact time threshold while the task-count limit still has room. The hot lane yields at the pool tail and the quiet resort runs before its continuation. |
| Idle transition | A latch stops the current owner at the last task boundary while another thread offers a completion. The drain relinquishes ownership and queues exactly one successor. A separate arrival after idle schedules a fresh drain. |
| Mixed-resort callback routing | A controlled resort 2 control task consumes its first quantum independently. A mixed batch's resort 1 outcome settles on its own drain while resort 2's delivery stays attached. Resort 2's continuation handles its own outcome. |

All 15 focused executor and scheduler tests passed under JDK 11. [Focused test log](01-stage2-stage3-review.log)

## Stage 5 settlement evidence

- A late old-generation callback cannot settle the same numeric tag on a replacement channel. In the disposable process test, RabbitMQ reused tag 1 after the old JVM was killed after its PostgreSQL commit and before the ACK. The new owner hydrated one run and 200 feet, settled the redelivery, and made no new database write or leaderboard version. Transferring ownership during the paused replay ACK closed old admission. The retiring channel sent its durable prefix, cancelled intake, and left the next swipe queued. [Earlier process and fence test](../stage5/14-fence-during-settlement.log)
- ACK metrics track current gap age, resolved gap counts and durations, abandoned gaps on channel closure, completed-unacknowledged deliveries, in-flight ACK prefix, local prefetch utilization, and deliveries per successfully submitted local ACK frame. The original fixture observed six deliveries in five frames, for a mean of 1.2. A separate scenario filled four actual broker prefetch credits and observed a fifth swipe remain queued until the gap closed. Local send metrics and broker credit observations have separate meanings. [ACK evidence](../stage5/12-checklist-disposable-regressions.log#L82)

## Recovery policy and implementation

- PostgreSQL results retain the Stage 1 commit evidence. A confirmed transient rollback and an uncertain commit both use capped exponential backoff, with jitter from half the current ceiling to the full ceiling. Uncertain commits also latch the claim against compensation. A zero-insert successful replay can clear that uncertainty through normal committed completion.
- The existing timer schedules at most one delayed retry for each live claim. It fires only after the prior resort completion has consumed its attempt. It preserves the claim identity, event permit, publication reservation, and completion capacity. The timer submits the claim to the same hybrid FIFO batch scheduler with a fresh attempt identity. JDBC connections and writer slots are returned before the delay.
- All writers share one breaker. **CLOSED** admits parallel pulls and counts consecutive retryable failures. **OPEN** prevents new write transactions during cooldown while existing claims remain charged to admission capacity. **HALF-OPEN** authorizes one real fenced batch transaction. A successful commit or definite input rejection closes the circuit because the database responded. A retryable probe failure reopens it. An epoch prevents older in-flight writers from changing the current state. The breaker does not open for a definite record rejection, a schema or permission error, or fencing.
- A verified input error after a definite rollback isolates the reported array position. Other claims from the batch re-enter the scheduler. The rejected claim reverses its contribution on its resort lane and retains its permit until a persistent, routed publish is confirmed. Invalid or conflicting deliveries use their existing delivery records for DLQ handoff. A broker return or uncertain confirmation leaves the source gap unresolved and retries the DLQ publish. A configuration error or an unclassified definite error closes intake for diagnosis. A fenced writer stops taking work. A deterministic error after earlier commit uncertainty leaves the claim pending for operator recovery.
- `ConsumerRuntime` restores ownership first and recreates source and snapshot channels after a connection loss. Graceful shutdown pauses intake, force-flushes partial batches, drains ordered notifications and safe ACK prefixes, and closes source channels. At the deadline it prevents new work and closes the AMQP transport for redelivery. An already-running JDBC transaction may still finish. A successor must acquire the same PostgreSQL fence before hydration. The caller owns the data source and supervises a single active starter.

## Validation

| Check | Evidence |
| --- | --- |
| Controlled breaker and retry tests | State transitions, stale writer epochs, capped jitter, and retry handoff under an existing claim and permit. The timer test confirms that a duplicate adds neither a claim nor a timer, a manual retry cannot bypass the scheduled retry, and the retry keeps the same claim with a fresh attempt. [JDK 11 reactor](08-bounded-retry-reactor.log) |
| Uncertain commit and shared breaker | Fault after a real commit followed by a held half-open probe. While it was held, the second writer stayed idle. Final totals were two runs and 200 feet. The metrics showed one fresh insert and one already-present confirmation. |
| Confirmed transient versus configuration failure | A pre-commit serialization failure retried and inserted once. A permission failure closed intake, stayed out of the DLQ, and returned the unsettled delivery at shutdown. |
| Permanent rejection and confirmed DLQ | A disposable SQL fixture raised the current positional validation error within the real fenced transaction. The sibling committed and one correction removed the rejected contribution. Deleting the temporary DLQ before the first mandatory publish forced a real broker return. Source settlement waited until a routed persistent publish confirmed. Malformed broker input also reached the DLQ. |
| Whole-connection recovery and graceful drain | Closed the real AMQP connection. The runtime reopened source and snapshot subscriptions on its replacement. Shutdown forced one partial batch, drained the publication, and sent the source ACK. |
| Deadline and takeover | Held a real transaction while it owned the shared PostgreSQL fence. Shutdown returned at its deadline and RabbitMQ redelivered the unacknowledged swipe. The successor waited for the lock, hydrated the commit, and ACKed the replay without another write. |

The services were isolated loopback containers with RabbitMQ 4.4.0 and PostgreSQL 17.12. The integration swipes are synthetic. [Initial disposable verification](04-disposable-recovery.log) · [Final disposable runs and earlier regressions](06-final-disposable-recovery-and-regressions.log)

The final JDK 11 Maven reactor passed 141 tests, including 75 A2 consumer tests and the shared leaderboard and server regressions. The standalone client tracker also passed. Fourteen tests gated on disposable services passed in their separate runs. The final review recorded no test failures. [Final reactor and client](08-bounded-retry-reactor.log) · [Disposable results](06-final-disposable-recovery-and-regressions.log)

The A2 consumer's 53 files, including its POM, sources, tests, and resources, matched the original Assignment 2 consumer byte for byte. No production database, RabbitMQ queue, or performance results were changed. [A2 comparison](07-a2-comparison.log)

### Mixed-resort and DLQ metadata follow-up

The enhanced disposable test passed. After a transient rollback, a positional error rejected one swipe in a three-event mixed-resort batch. Both valid swipes persisted once. Resort 2 ACKed while resort 1's poison delivery and successor retained their contiguous gap. A real mandatory return blocked settlement on the first DLQ publish. The confirmed retry preserved the original event ID and payload, the PostgreSQL validation reason and SQLSTATE `22023`, two write attempts, one write retry, and DLQ publish attempt two. The malformed input also retained its original bytes and showed zero write attempts. Counters describe the current claim or delivery and can reset after a restart. [Disposable test](09-mixed-resort-dlq-metadata.log) · [JDK 11 regression](10-dlq-metadata-jdk11-regression.log)

### Fencing and shutdown follow-up

The runtime now observes a committed ownership change through a separate periodic PostgreSQL check, including during an idle period with no writes. The default interval is one second. A confirmed mismatch closes admission and gates new live, snapshot, and DLQ sends. The database transaction fence remains authoritative for writes. AMQP sends in flight or initiated before observation may arrive late, and ingest rejects old generations after discovering the successor. A failed generation check during a database outage does not establish a mismatch.

The original Stage 4 correction remains on the resort lane. A queued correction that reaches the lane after ownership is lost does not mutate standings or make the delivery ACK-eligible. Shutdown pauses new admissions first, then retires the owner after the drain or at the deadline. Unresolved source deliveries are returned for redelivery. A write paused while preparing its statement did not execute after retirement. A transaction held after executing the write could still commit, so takeover waited for the fence and hydrated its result. Callback results from aborted work were ignored. The updated JDK 11 reactor passed 142 tests, the client tracker passed, and the disposable checks passed. [JDK 11 reactor and client](11-fence-and-shutdown-jdk11.log) · [Disposable fence, correction, and recovery regressions](12-fence-and-shutdown-disposable.log) · [Deadline before statement execution](13-deadline-before-write-disposable.log)

### Retry budgets and independent recovery

The hardened scheduler enforces six total JDBC attempts or 30 elapsed seconds by default. The clock starts at the first attempt and includes later batching, backoff, and breaker waiting. The writer increments the attempt count at the JDBC handoff. An admitted claim can own at most one delayed retry or buffered expiry before it starts writing again. Exhaustion changes neither durability nor ACK eligibility and does not renew the attempt count. The recovery probe and presence reads use the writer pool without spending claims' attempts. An empty recovery queue schedules no half-open write. The approved configuration, counters, and in-process or supervised recovery procedure are documented separately. [Configuration and operator procedure](../../../consumer-v3/README.md#retry-budget-and-circuit-breaker) · [ADR-0002](../../../architecture/adr/0002-consumer-v3-pipeline.md#stage-6-retry-budget-and-verified-recovery)

| Scenario | Observed result |
| --- | --- |
| Sustained PostgreSQL outage | PostgreSQL 17.12 disabled new connections to the disposable test database. Both admitted claims exceeded their configured 450 ms deadline during the outage and each spent just its original attempt. Independent probes failed while the database was closed. Reopening database connections committed one probe. Two absent IDs stayed unresolved, and the breaker waited half-open for new work. A single fresh swipe used normal lifecycle capacity and opened normal writer concurrency. Another swipe settled while the original resort's gap stayed unresolved. One explicit replay used one additional attempt, and shutdown requeued the other exhausted delivery. |
| Uncertain commit and exact presence | A real commit with an injected lost response exhausted a one-attempt claim. An exact PostgreSQL lookup found the ID and settled it through completion and RabbitMQ. The test saw one write, one settled delivery, no retry or DLQ publish, one total run, and a returned lifecycle permit. |
| Absent lookup while an earlier transaction could commit | A JDBC fault left the real PostgreSQL transaction open. The lookup could not see its row, and the claim stayed unacknowledged, uncertain, and charged. After the original transaction committed, a single explicitly approved zero-insert replay settled the claim. The count rose from one attempt to two and there was still one total run. [Additional fault test](19-exhausted-uncertain-absence.log) |
| Half-open and zero-insert replay | The breaker parked a fresh delivery while open. A committed independent write allowed a real fenced zero-insert replay, which settled its claim while the breaker stayed half-open. A held fresh write then committed and closed the breaker. Controlled breaker tests discard callbacks from superseded probe and real batch epochs. |
| Backoff, checkout release, and mixed failure | A connection close barrier showed that backoff had yet to be scheduled. After close, the retry inserted once. An injected permission error stopped intake. The mixed-resort positional rejection preserved both successful siblings and DLQ metadata. A real mandatory return held the source ACK until the next DLQ publish was confirmed. |
| Process crash after DLQ confirm | A separate JVM reached its pre-ACK barrier after a confirmed DLQ publish. The test killed it. RabbitMQ requeued the source, the replacement completed the handoff, and the two DLQ records carried the same exact event ID and payload. The rejected swipe never appeared in PostgreSQL. |
| Ownership, channel recovery, and shutdown | The final disposable rerun includes reconnect, idle fencing, reused tags, a held write and an already-started transaction at shutdown, and the previous Stage 1 to 5 database and broker cases. |

The JDK 11 reactor passed 142 tests and the standalone client tracker. Twenty service-gated cases passed with disposable services across the final runs. The SQL write-contract checks and all 36 query assertions passed. The hardening runs recorded no test failures. The A2 file comparison matched all 53 original files. [Initial JDK 11 run](14-hardening-initial-tests.log) · [First disposable run](15-hardening-first-disposable.log) · [Final JDK 11 reactor](16-hardening-jdk11-reactor.log) · [Final disposable and SQL results](17-hardening-disposable-and-sql-regressions.log) · [A2 file comparison](18-hardening-a2-byte-comparison.log) · [Additional absent-lookup test](19-exhausted-uncertain-absence.log)

## Remaining verification

- **Stage 2.** The controlled clock and latches cover the elapsed-time quantum and arrivals at relinquish and after idle. Saturation and duplicate callbacks verify observable permit conservation. Injecting an artificial over-release separately into every counter remains outside the tests.
- **Stage 3.** Controlled mailbox draining covers original-resort completion routing. The 5,000-swipe fixture covers a full batch given sufficient demand and credits. Fill rates with actual workload arrival patterns remain unmeasured.
- **Stage 4.** Broker publication, generation replacement, timed probes, client correlation, and stale-frame handling have component evidence. Recovery uses an authoritative takeover snapshot. An in-place full-board reconciliation and deployed subscriber continuity are outside the Stage 6 tests.
- **Stage 5.** ACK fault injection covers the pre-transmission boundary, reused tags, and a post-commit process crash. Broker processing of a transmitted ACK whose final delivery cannot be observed remains unverified. The separate Stage 6 crash after confirmed DLQ publication demonstrates at-least-once DLQ delivery.
- **Stage 6 limits.** Retry counters are process-local and have no durable ledger. When no real write can be admitted, half-open recovery awaits available capacity or explicit operator action. The DLQ fault case exercises mandatory returns and crash/redelivery, with broker negative confirms and confirmation timeouts still without dedicated fault fixtures.
- **Stage 7.** Full deployed HTTP ingress through RabbitMQ, PostgreSQL, and WebSocket clients, graded load, and endurance are pending. The local fault fixtures provide no production throughput or latency measurements.

## Reproduce

Use JDK 11, Maven, Docker, and Python 3. From the project root:

```sh
mvn -B -pl consumer-v3,server-v2,client-part2,consumer -am package
for scenario in outage presence absence breaker classification dlq dlq-crash reconnect fence deadline deadline-prepare; do
    python3 consumer-v3/test-stage4-rabbit.py --recovery "$scenario"
done
```

See the [Consumer v3 build instructions](../../../consumer-v3/README.md#build-and-verify) for the earlier disposable regression commands and Maven overrides.
