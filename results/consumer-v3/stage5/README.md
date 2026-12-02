# Consumer v3 Stage 5 validation

The [Stage 6 review](../stage6/README.md) records the three focused Stage 2 and 3 follow-up tests and the rerun of these settlement scenarios after adding automatic recovery.

## Stage 2 and Stage 3 review

| Area | Existing evidence | Remaining evidence gap |
| --- | --- | --- |
| Stage 2 lifecycle capacity and completion | Tests reject stale and repeated outcomes, hold permits through retry and completion, fill each mailbox independently, and show completion under intake or publication saturation. | The observable quota test does not independently force an over-release of each counter. |
| Stage 2 scheduling and bounded admission | Tests cover a single drain owner, cross-resort progress, a task-count quantum, wake-ups during a drain and after idle, rotating admission, bounded prefetch, channel invalidation, and shutdown during parsing. | The elapsed-time quantum and exact idle-transition interleaving have no dedicated forced tests. Their code paths are implemented. |
| Stage 3 batch scheduling and reservations | Tests cover mixed and single-resort fairness, FIFO order, size, timer and forced flushes, concurrent enqueue and pull, disjoint writer ownership, and reserved handoffs during writer saturation. The isolated JDBC run also exercises concurrent transactions, uncertain commit and idempotent replay. | The mixed test verifies result identity and both resorts' delivery states. It does not separately instrument callback lane identity. A controlled 5,000-event batch establishes reachability. Actual fill rates remain workload measurements. |

The audit found no correctness-critical blocker for Stage 5. The saved [Stage 2 report](../stage2/README.md), [Stage 3 report](../stage3/README.md), and [Stage 4 regression log](../stage4/19-checklist-isolated-and-a2-regressions.log) retain the original evidence. The final checklist reran the reactor and the applicable disposable PostgreSQL and RabbitMQ regressions. [JDK 11 reactor](11-checklist-jdk11-reactor.log) · [Disposable regressions](12-checklist-disposable-regressions.log)

`ResortSerialExecutorTest` checks separate completion capacity, single drain ownership during a concurrent enqueue, and a busy resort yielding to another resort. `ConsumerPipelineTest` checks rotating admission after release, a bounded ordered holding area, stop-intake races during parsing, and completion after admission closes. `SwipeBatchSchedulerTest` checks mixed-result routing through delivery states, per-resort FIFO and rotation, enqueue racing with writer pull, and aggregation handoff while both writers are occupied. `SwipeBatchSchedulerPostgresTest` verifies independent writer connections and disjoint claims. Its replay check distinguishes fresh inserts from already-present outcomes. [JDK 11 reactor](11-checklist-jdk11-reactor.log) · [JDBC regression](12-checklist-disposable-regressions.log#L497)

## Implementation

`RabbitSwipeIntake` wires the A2 resort queues to the existing ordered pipeline. A broker callback only hands off receipt. The worker for a resort owns the channel, enables manual ACK with the pipeline's prefetch, and serializes cumulative ACK and channel operations. A completion wakes the worker when a record becomes ACK-ready. The size threshold can flush immediately, and a periodic deadline flushes smaller ready prefixes. On an ACK write exception the worker invalidates the generation and closes the channel. A replacement channel can start only after the predecessor closes. Each generation is assigned by the pipeline.

The tracker retires a contiguous ready prefix under its lock before one ACK goes to the transport. The first unresolved, invalid, or conflicting record blocks later tags. With a broker-bound worker, the single-tag retirement helper used by manual tests cannot bypass the prefix. Stage 5 retains the existing rule that a claim releases its permit after the local terminal handoff to the bounded tracker. Network I/O happens outside the claim lock and resort executor.

## Verification

- **Passed.** Corretto 11.0.32.1 built the reactor and passed 130 JUnit tests, including 75 in the original A2 consumer. The final focused rerun passed 31 pipeline and scheduler tests plus the standalone client assertions. A2's POM, sources, tests, and resources matched byte for byte across all 53 files. [Reactor](02-reactor.log) · [Focused regressions](06-focused-regressions-and-client.log) · [A2 comparison](05-a2-comparison.log)
- **Passed against disposable services.** RabbitMQ 4.4.0 delivered the synthetic swipes and PostgreSQL 17.12 ran the fenced writes. Tag 2 reached the durable database before tag 1. No ACK crossed the gap, and one cumulative ACK settled both after tag 1 committed. [Integration](03-rabbit-postgres-integration.log)
- **Passed channel-generation recovery.** The test injected an exception immediately before transmitting an ACK. The old channel closed and RabbitMQ redelivered a committed event on a new generation. Replay generated no write or leaderboard version. A separate real channel abort redelivered an in-flight event to a surviving claim. It became ACK-ready only after the original transaction committed. [Integration](04-rabbit-postgres-blocked-ack-rerun.log)
- **Passed completion under stalled ACK I/O.** With one ACK held in the transport, another claim committed, reached ACK-ready, and released its lifecycle permit. The worker retired the earlier prefix before the send and entered no second ACK while the first was held. The final state was six unique events and 900 feet. [Integration rerun](04-rabbit-postgres-blocked-ack-rerun.log)
- **Passed bounded handoff checks.** Unit tests cover threshold and batch limits, out-of-order readiness, worker and generation identity, prefix retirement, and invalid input blocking until an explicit failure-settlement signal. That signal is controlled in the test. It is not evidence of a live DLQ. [Focused regressions](06-focused-regressions-and-client.log)

No test failed in the recorded Stage 5 runs. The warning for the injected ACK write exception is part of the tested recovery. Maven-only runs skip tests that need disposable services. The combined integration runner executes the Stage 5 test against both services and removes both containers. Existing queues, databases and performance results were left alone.

### ACK gap measurements

The contiguous ACK strategy remains in place. `ackMetrics(resort)` exposes current gap age, resolved gap count and total and maximum duration, gaps abandoned during channel closure, completed-but-unacknowledged deliveries, average ACK batch size, and local prefetch utilization. The in-flight prefix is counted in completed-but-unacknowledged during the local send. It is reported separately from tracked prefetch occupancy. Successful local sends contribute to batch-size counts across generations. Those counts measure the client transport return.

Deterministic tests separate gaps resolved by completion from gaps cut short by channel failure. Two duplicate deliveries becoming ready in one terminal transition create no artificial gap. A tracker test also rejects repeated or mismatched send notifications. In the RabbitMQ and PostgreSQL test, one completed delivery waited behind a held commit with two of four local slots occupied. A blocked ACK transport later showed two completed unsettled deliveries, one in flight, and no unresolved delivery gap. The run sent five ACK frames for six deliveries, averaging 1.2 deliveries per frame. These synthetic checks establish metric behavior. Workload measurements will determine whether ACK gaps limit throughput. [Initial metrics build](07-ack-metrics-build.log) · [JDK 11 build and isolated integration](08-ack-metrics-validation.log)

### Channel identity, process crash, and ownership loss

The new unit case transfers tag 1 on an old generation, invalidates the channel, then transfers the same numeric tag on its successor using the same worker thread. Late intake, invalidation, prefix selection, and ACK-result callbacks from the old generation cannot affect the replacement. Only the current generation records the send. The existing generation and physical channel bindings needed no production changes. [JDK 11 build](09-channel-identity-and-restart-build.log)

The isolated integration test killed a dedicated consumer JVM after PostgreSQL committed and before the ACK entered the transport. RabbitMQ 4.4.0 requeued the message. A new PostgreSQL owner restored one event and 200 feet and received a real RabbitMQ redelivery at tag 1. It made zero additional write attempts and generated zero leaderboard versions. The database still held one swipe, one run, and 200 feet. The test then transferred ownership again, observed the restarted consumer's fence, and verified that its RabbitMQ subscription cancelled. A new swipe stayed queued. Both disposable services were removed after the run. [Process-crash and fence test](10-process-crash-and-fence-integration.log)

## Final review checklist

| Scenario | Result and evidence |
| --- | --- |
| ACK after aggregation and confirmed persistence | **PASS.** The held commit blocked ACK despite live aggregation. `unexpectedAggregationFailureDoesNotAcknowledgeEvenWithConfirmedWrite` checks the inverse, and the replay test held resort completion even after PostgreSQL returned. [Reactor](11-checklist-jdk11-reactor.log) · [Integration](12-checklist-disposable-regressions.log#L83) |
| Pending and committed duplicates | **PASS.** A real redelivery attached to the pending claim while the original transaction was blocked. A committed redelivery reused the durable ID and produced zero additional writes or leaderboard versions. [Integration](12-checklist-disposable-regressions.log#L83) |
| Successful zero-insert replay | **PASS.** Explicit replay returned `ALREADY_PRESENT`. The waiter tracked one already-present result and zero known inserts. The channel sent one ACK after the resort release, and PostgreSQL retained one run and 100 feet. [Integration](12-checklist-disposable-regressions.log#L190) |
| Out-of-order completion and contiguous prefix | **PASS.** Tag 2 committed first. The transport observed no ACK through unresolved tag 1. The first ACK frame covered both after tag 1 committed. [Integration](12-checklist-disposable-regressions.log#L83) |
| Gap closure and broker prefetch recovery | **PASS.** The held head and three completed successors occupied all four credits. RabbitMQ kept the fifth swipe queued. ACKs covering the resolved gap released actual broker credit, and the fifth swipe arrived and settled. The final fixture held 11 unique rows and 1,400 feet. [Integration](12-checklist-disposable-regressions.log#L90) |
| Duplicate and stale callbacks and exactly-once release | **PASS.** `attemptIdentityRetainsPermitOnRetryAndReleasesExactlyOnce` compares outstanding capacity before and after stale and repeated callbacks. The live transport test also releases a claim while a prior ACK send is blocked. The channel-failure test checks retained or released capacity according to the claim's local state. [Reactor](11-checklist-jdk11-reactor.log) · [Integration](12-checklist-disposable-regressions.log#L83) |
| Completion under intake or publication saturation | **PASS.** `fullIntakeStillHasIndependentCompletionSlots`, `completionAndControlRunAheadOfSaturatedIntakeWithBoundedPriority`, and `exhaustedPublicationsRollBackPartialReservationAndCannotStarveCompletion` drive the bounded queues directly. A real JDBC completion also progressed during a blocked publisher. [Reactor](11-checklist-jdk11-reactor.log) · [Integration](12-checklist-disposable-regressions.log#L602) |
| ACK transmission exception and channel close | **PASS for the pre-transmission fault.** The injected exception closed the old channel and RabbitMQ redelivered on its replacement. A separate channel abort exercised a pending delivery. Post-transmission ambiguity remains unverified. [Integration](12-checklist-disposable-regressions.log#L83) |
| Reconnect and reused tags | **PASS.** `oldChannelCannotSettleAnIdenticalTagOnItsReplacement` rejects late work that carries the old generation. The process-crash test also observed RabbitMQ reuse tag 1 in a new session. [Reactor](11-checklist-jdk11-reactor.log) · [Integration](14-fence-during-settlement.log#L83) |
| Ownership loss during settlement | **PASS.** The test moved ownership to generation 3 while generation 2 held a durable replay ACK before the send. The old writer latched inactive, admission and snapshots closed, and the retiring channel finished the durable prefix. It cancelled its consumer and the next swipe stayed queued. [Integration](14-fence-during-settlement.log#L83) |
| Process crash after commit before ACK | **PASS.** A dedicated JVM was killed behind a pre-ACK barrier. The restarted owner restored one run and 200 feet, settled the redelivery, and made zero database writes or leaderboard changes. [Integration](14-fence-during-settlement.log#L83) |
| Uncertain commit | **PASS.** An injected lost reply followed a real JDBC commit. The contribution and lifecycle permit remained, compensation was refused, and ACK waited until explicit replay established durable presence and the resort finished completion. A separate test verifies that a later rollback still leaves the earlier uncertain contribution intact. [Integration](12-checklist-disposable-regressions.log#L190) · [Correction regression](12-checklist-disposable-regressions.log#L703) |

**Build and compatibility.** Corretto 11.0.32.1 packaged the reactor. It ran 134 JUnit tests successfully, including 75 original A2 consumer tests, 2 shared leaderboard tests, and 11 server session tests. Nine service-gated cases ran separately with disposable services. The standalone client tracker checks also passed. The disposable runs exercised the Stage 1 fence and hydration, Stage 3 JDBC batching, and Stage 4 live leaderboard, correction, broker transport, and server generation probe. All 53 original A2 consumer files matched byte for byte. [Reactor](11-checklist-jdk11-reactor.log) · [Disposable runs](12-checklist-disposable-regressions.log) · [A2 comparison](13-checklist-a2-comparison.log)

**Failed checks.** The recorded final review commands completed successfully. The earlier logs remain in this directory, including the injected failure and recovery traces.

## Deferred and partially verified

- The ACK fault and the process crash were forced before the ACK frame. Recovery from a crash after a frame leaves the client but before its broker processing can be observed remains untested.
- The adapter manages per-resort channel replacement. The caller supplies connections with automatic recovery disabled. Recovery orchestration after whole-connection loss and application startup and shutdown deadlines are Stage 6 work.
- Invalid and conflicting deliveries retain their gap pending a durable handoff. Stage 6 must provide actual failure classification, retry scheduling, circuit breaking, DLQ publishing, and cancellation and drain orchestration. `pauseIntake()` and channel closure are available as building blocks. No general graceful-shutdown or load-test claim is made.
- The swipe settlement integration uses a controlled leaderboard publisher. Stage 4 tested broker publication and probes separately. The full HTTP-to-RabbitMQ-to-PostgreSQL-to-WebSocket deployment remains a later validation.

## Reproduce

Use JDK 11, Maven and Docker from the project root. The integration script needs Python 3. Set `MVN` and `MAVEN_REPO_LOCAL` for a nondefault Maven installation or cache. The local Maven reactor used `-DargLine=-javaagent:/path/to/byte-buddy-agent-1.14.15.jar` for Mockito in this environment.

```sh
mvn -B -pl consumer-v3,server-v2,client-part2,consumer -am package
java -ea -cp client-part2/target/classes:client-part2/target/test-classes websocket.LeaderboardUpdateTrackerTest
python3 consumer-v3/test-stage4-rabbit.py --settlement
python3 consumer-v3/test-stage4-rabbit.py --settlement-replay
python3 consumer-v3/test-stage4-rabbit.py --settlement-restart
```

[Initial compile](01-compile.log) · [Maven reactor](02-reactor.log) · [First isolated integration](03-rabbit-postgres-integration.log) · [Final isolated integration](04-rabbit-postgres-blocked-ack-rerun.log) · [Focused rerun and client](06-focused-regressions-and-client.log)
