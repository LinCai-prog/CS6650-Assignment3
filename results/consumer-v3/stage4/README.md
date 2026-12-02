# Consumer v3 Stage 4 validation

## Stage 3 handoff audit

The Stage 3 source and saved JDK 11 and PostgreSQL results cover bounded pulls, mixed-resort result mapping, one writer owner per batch, rotation, and reserved handoffs. The mixed case asserts event identity, array position, claim identity, and local delivery state at both resorts. Routing to the original resort mailbox is explicit in the implementation. The test does not instrument callback thread identity. The Stage 2 queue, permit, wake-up and shutdown test scope is preserved. The exact idle-transition interleaving, the elapsed-time quantum branch, and independent over-release checks for each permit counter remain coverage gaps. No Stage 3 correctness blocker was found.

The controlled 5,000-event test establishes that one full batch is reachable given sufficient capacity. The actual distribution and the likelihood of filling a batch at each configured interval require workload measurements.

`BatchMetrics.insertedEvents()` counts exact IDs returned as newly inserted by PostgreSQL and observed on successful calls. `alreadyPresentEvents()` counts successful confirmations of existing rows, including zero-insert replay after a lost commit reply. `confirmedEvents()` combines those counts. `duplicateDeliveries()` separately counts deduplicated intake. An insert whose commit reply was lost can appear later only as an already-present confirmation in these process metrics. The saved mixed test observed two inserts, two already-present outcomes and one duplicate delivery. The real lost-reply test observed six confirmed events, two of them already present, with six durable runs and 1,200 feet. [Stage 3 evidence](../stage3/README.md)

The original warning meant SLF4J was using its no-op logger. It suppressed HikariCP messages sent through SLF4J. JDBC writes, in-process metrics, and direct test output still ran. Consumer v3 now uses the same matching runtime binding as the A2 consumer. The PostgreSQL rerun printed pool startup, connection and shutdown messages. The ingest host now also includes the binding for RabbitMQ client logging. [Logging and JDBC evidence](05-postgres-and-logging.log)

## Stage 4 results

| Requirement | Evidence |
| --- | --- |
| Recover standings and exact IDs before intake opens | A disposable PostgreSQL test wrote a seed event, acquired a new generation, and verified recovered vertical at counter zero. Redelivering the persisted event produced no new version. |
| Keep live updates independent of persistence | The same test generated two versions while PostgreSQL still held only the seed row. While publication was stalled, forced database flush and local completion succeeded. A synthetic lost broker confirmation caused the first version to be retried unchanged before the second version. |
| Preserve A2 ranking and reject version overflow before mutation | The board tests cover lexicographic tie-breaking, an off-board event that consumes no version, top-ten replacement after compensation, and reservation failure leaving totals intact. The final usable counter succeeds. The next top-ten change throws before taking publication credit or changing visible standings. |
| Publish and serve generation-aware snapshots | A disposable RabbitMQ 4.4.0 test received two ordered confirmed topic notifications, an empty snapshot at counter zero, and a correlated generation probe response. A locally fenced transport refused a new send. The PostgreSQL test verified the real stale owner latch disables board reads and probes. |
| Recover ingest subscriptions | Session tests cover a quiet board refreshing on generation discovery, a superseded snapshot reply, stale live frames, a same-generation version regression, and ordinary ordered live changes. A separate broker test exercised the actual ingest backplane, observed at most one probe in flight before timeout, and verified that an expired correlation was ignored. |
| Separate latency and version measurements | Client assertions verify push, source-to-client, and aggregate-to-client metrics from different timestamps. A duplicate update and a correction create no latency samples. An observed version gap and recovery snapshot are counted separately. |
| Preserve the original A2 consumer | POM, sources, tests and resources all match the original Assignment 2 consumer byte for byte across 53 files. Shared leaderboard parsing, ingest and the client were extended for A3. Legacy payloads and the existing ingest unit tests still pass. [A2 comparison](10-a2-comparison.log) |

The final JDK 11 reactor passed 50 JUnit tests. The standalone client assertions also passed. The final isolated runs passed the Stage 4 PostgreSQL test and both RabbitMQ tests. The separately executed Stage 3 PostgreSQL regression confirmed the restored HikariCP logging. All broker and database containers used disposable loopback endpoints and were removed. [Final validation](12-final-validation.log) · [Stage 3 JDBC and HikariCP logging](05-postgres-and-logging.log)

### Focused deduplication follow-up

The expanded PostgreSQL test passed on JDK 11 and PostgreSQL 17.12. It started with 100 recovered feet and replayed the committed seed without generating a version. Two unique events brought the visible total to 600 feet before either reached PostgreSQL. A matching pending duplicate shared the original completion, and a conflicting pending payload remained classified as a conflict. Both left the same live frame in place and the write buffer at two events. After commit the board still held that frame, and the next owner recovered exactly three IDs and 600 feet. The follow-up changed test coverage only. [Focused test log](13-leaderboard-dedup-regression.log)

### Publication and correction follow-up

The follow-up JDK 11 reactor passed 51 JUnit tests and the standalone client checks. A host test observed a correction sent as one replacement snapshot between two ordered live updates, and the client counted corrections separately from recovery snapshots. The RabbitMQ 4.4.0 tests verified ordered normal messages and the correction marker, snapshot and probe RPCs, a fenced-send rejection, and stale probe correlation handling. [Reactor and client log](14-correction-reactor-and-client.log) · [PostgreSQL and RabbitMQ log](15-correction-postgres-and-rabbit.log)

The PostgreSQL 17.12 test injected a lost response after a real commit. A later definite failed attempt did not authorize compensation, and a zero-insert replay confirmed the first event without changing its 100 feet. A second event brought the live total to 300 feet and then reported a definite write failure. The test caller classified it as permanent. Repeating the same result and sending a stale result were rejected. One correction restored 100 feet at a newer version. The failed delivery stayed attached until the test supplied the durable-handoff signal. PostgreSQL finished at 100 feet. The publisher sink, classification and handoff signal in this test are controlled test doubles. The separate broker tests use real RabbitMQ transport. No actual swipe ACK or DLQ routing was exercised.

## December 1 review gate

The Corretto 11.0.32.1 Maven reactor passed 53 JUnit tests and the standalone client assertions. The original A2 consumer passed all 75 tests. All 53 original A2 consumer files, including the POM, sources, tests, and resources, matched Assignment 2 byte for byte. Four isolated PostgreSQL 17.12 runs passed the leaderboard, correction, owner-session, and batching integration tests. Two isolated RabbitMQ 4.4.0 checks passed. The Maven-only run skipped the tests that require those services. [JDK 11 and client log](16-checklist-jdk11-build.log) · [Isolated integrations and A2 regression log](19-checklist-isolated-and-a2-regressions.log) · [A2 byte comparison](18-checklist-a2-byte-comparison.log)

| Scenario | Status and actual evidence |
| --- | --- |
| Unique events contribute exactly once | **Verified.** One recovered event and two new claims produced three durable events and 600 feet. The two new claims generated exactly two live versions. |
| Pending and committed duplicates leave the board unchanged | **Verified.** The recovered committed seed produced no live version. The pending duplicate shared the original completion. The duplicate and the conflicting payload both left the existing frame unchanged. |
| Commit does not double-count | **Verified.** The test kept the identical immutable frame through confirmed completion. A zero-insert replay after a lost commit response also kept the same contribution. |
| Restart and replay preserve totals | **Verified.** The owner test confirmed exact ID semantics and the shared read-only snapshot. The next owner recovered three IDs and 600 feet in the leaderboard test. |
| Slow database transactions allow live updates | **Verified.** A latch held a real JDBC transaction at commit. The board reached the next two versions while a separate connection still saw only the seed row. The controlled publisher confirmed the first update and started the second while the commit was held. |
| Top-N changes publish in order | **Verified.** Board tests cover ties, off-board events, and a correction. The live test observed versions 1, 2, 2 within the generation when the second confirmation was lost and retried. RabbitMQ verified ordered delivery and the correction marker separately. |
| Generation and version boundaries | **Verified.** Encoder and board tests exercise the last usable counter and reject overflow before mutation. Ingest tests exercise old generations and superseded snapshot replies. |
| Publication credits release correctly | **Verified in tested paths.** Stage 2 tests cover the unused credit, broker confirmation signal, repeated confirmation, and waking a parked claim. The live PostgreSQL test closes only after all credits return. Controlled publisher tests verify an in-flight confirmation returns exactly its credit, while failure or fencing leaves unconfirmed credits reserved. |
| Completion progresses when publication is saturated | **Verified.** The Stage 2 saturation test proves a parked claim can resume after credit release. The JDBC test completes both writes and their local outcomes while the publisher remains blocked. |
| Ownership loss stops new stale publications | **Verified in components.** The actual owner gate rejected stale admission and the RabbitMQ adapter refused a fenced send. Controlled tests fenced the publisher while a send was in flight, then observed no successor or retry even when a transport result arrived. |
| Permanent failure reconciles exactly once | **Verified with an explicit policy signal.** A new event took the visible board to 300 feet. One definite failure produced one newer 100-foot correction. Repeated and stale results were rejected. A simulated durable handoff completed the failed claim locally. |
| Uncertain commit preserves pending contribution | **Verified with an injected lost reply to a real commit.** A later definite write failure still did not authorize compensation. A zero-insert replay confirmed the existing row and preserved 100 feet. |

**Partially implemented.** The per-event reconciliation hook accepts a classified result. The test caller and simulated durable handoff stand in for the future failure policy and DLQ. The in-flight fencing tests control the publisher without a broker outage. The real JDBC fence and RabbitMQ refusal are separate component checks.

**Failed attempt.** The first integration launcher used a read-only zsh variable and exited before running tests. The corrected launcher passed. Fault warnings in the successful output are from deliberate test injections. [Failed launcher](17-checklist-isolated-integrations.log)

**Deferred.** Stage 5 owns actual swipe settlement and ACK ordering. Stage 6 owns retry, durable failure routing, full reconciliation, and cleanup of credits still held by a fenced owner. Combined deployment, endurance, and production batch fill and latency measurements remain outside this review gate.

## Deferred and unverified

- This stage runs publication, snapshot and generation probe transport. The complete RabbitMQ swipe intake and ACK coordinator belongs to Stage 5. Local `ACK_READY` assertions are independent of broker swipe acknowledgements.
- The board supports per-event compensation on the resort lane. Retry/DLQ policy, a full reconciliation cut, and deadline cleanup of unresolved claims and credits belong to Stage 6. Once fencing is observed the publisher starts no new sends. Updates handed to the broker before the fence can still arrive, so the host also rejects older generations after discovery.
- The broker and PostgreSQL tests are component tests. A combined HTTP-to-consumer-to-WebSocket deployment run, real batch fill distribution, sustained throughput, and latency under graded workloads remain open. Version metrics are per board and subscription interval. They do not certify continuity across a crash or reconnect.
- Probes are opt-in for A3 to keep the legacy A2 snapshot responder compatible. Configuration defaults to a five-second interval and two-second timeout when enabled.

## Reproduction and preserved attempts

Use JDK 11, Maven and Python 3. The database and broker runners additionally require Docker. The host tests use Mockito. If the environment disables self-attachment, pass the resolved Byte Buddy 1.14.15 agent to the JVM as shown.

```sh
mvn -B -pl consumer-v3,server-v2,client-part2 -am package
mvn -B -pl consumer -am test
java -ea -cp client-part2/target/classes:client-part2/target/test-classes websocket.LeaderboardUpdateTrackerTest
python3 consumer-v3/test-stage1.py --tests LiveLeaderboardPostgresTest
python3 consumer-v3/test-stage1.py --tests LeaderboardCorrectionPostgresTest
python3 consumer-v3/test-stage1.py
python3 consumer-v3/test-stage1.py --tests SwipeBatchSchedulerPostgresTest
python3 consumer-v3/test-stage4-rabbit.py
```

The sandboxed build used `-DargLine=-javaagent:/path/to/byte-buddy-agent-1.14.15.jar` and the existing Maven cache. The initial reactor failed before testing the host because Mockito could not self-attach. Early offline reruns then reached the Consumer v3 module with the wrong local cache. The corrected reactor succeeded. The broker initially failed to open its Erlang cookie. The runner now starts the broker as its dedicated user on a fresh in-memory data directory.

- [Initial reactor and Mockito error](01-build.log)
- [First reactor retry and missing cache entries](02-test-rerun.log)
- [Initial package attempt](03-package.log)
- [Successful reactor against the existing cache](04-reactor-using-stage3-maven-cache.log)
- [Leaderboard PostgreSQL and pool logging](05-postgres-and-logging.log)
- [First broker startup attempt](06-rabbit-transport-and-ingest-probe.log)
- [Broker cookie diagnostics](07-rabbit-transport-rerun.log)
- [Fresh data directory attempt](08-rabbit-fresh-data-rerun.log)
- [Reactor and client checks](09-final-reactor-and-client.log)
- [A2 byte comparison](10-a2-comparison.log)
- [Successful broker tests before the ingest binding was added](11-rabbit-as-broker-user.log)
- [Final reactor, client, PostgreSQL and RabbitMQ checks](12-final-validation.log)
