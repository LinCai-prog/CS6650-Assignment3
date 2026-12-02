# Consumer v3 Stage 3 validation

Stage 3 adds write-behind batching inside the existing Consumer v3 library. Mixed and single-resort batches share one selector, per-resort FIFOs, one timer, and the Stage 2 writer tickets. A writer claims a batch directly from the buffer. The buffer keeps any work that cannot get a writer. The same lifecycle claim pays for the work until terminal resort completion. The schema and accepted ADRs required no changes.

## Passed

The final Maven package used Corretto **11.0.32.1** and passed **34 unit and concurrency tests**, including **nine Stage 3 tests**. Two JDBC tests skipped in that run because it had no database. The JDBC runs each used a fresh **PostgreSQL 17.12** instance. Both passed, and the Stage 1 run also reran the three version-boundary tests. All **36 distinct tests** passed across the runs. The original A2 consumer POM and all source, test, and resource files matched the original byte for byte across **53 files**. [Final Maven output](07-final-java11-package.log) · [Final PostgreSQL output](09-final-postgres-integration-and-regression.log) · [A2 comparison](08-a2-comparison.log)

| Acceptance criterion | Implementation and observed evidence |
| --- | --- |
| Mixed default and configurable single-resort composition | The mixed test observed alternating FIFO heads across two resorts. The single-resort test waited for each resort's own threshold, drained only that resort, and rotated among ready resorts when one had enough for another batch. |
| Size, oldest-head time, and forced triggers | Controlled-clock tests verified cutoff at the oldest buffered deadline even when more events arrived, and recorded separately triggered batches. The drain test forced two partial batches, including one whose event was still on the aggregation lane when intake closed. |
| Concurrent flush, bounded writers, and reserved handoff | The saturation test held both writer tickets and observed four in-flight events, one buffered event, zero additional writer tasks, and one event parked at admission. It then observed an overdue batch wake when a ticket returned. The enqueue-versus-pull race wrote both exact IDs once. The PostgreSQL test held two real JDBC transactions on different backend connections and successfully enqueued another reserved write. |
| Lifecycle retention and nonblocking completion | With one lifecycle permit, another resort stayed parked during buffering, scheduled and in-flight work, an unresolved commit, and completion waiting. The same claim was explicitly replayed under a new attempt token. Only terminal resort completion admitted the waiter, and the retry did not run aggregation again. Existing Stage 2 mailbox and publication saturation regressions passed. |
| Commit and replay mapping across resorts | Every result includes its exact ID, claim and attempt, batch number, array position, and status. The mixed test matched all array positions to posted results and observed both resort channels become locally ACK-eligible. It separately measured two inserted and two already-present results and one duplicate intake delivery. |
| Confirmed failure, uncertain outcome, and stale ownership | The JDBC test injected a failure before `record_swipes`, leaving four rows and the two affected claims unresolved. It then performed a real commit and hid the commit response with an injected JDBC exception. A replay inserted zero rows and confirmed the two claims. The final result was six events, six runs, and 1,200 vertical. A later takeover made two old-owner attempts report ownership loss and preserve their permits, with the durable row count still six. |
| Configuration and measurement | Tests accepted all requested target sizes and flush intervals. With a controlled clock and sufficient capacity, one size-triggered batch contained exactly 5,000 distinct events. Timing assertions separated 110 aggregate event-ms spent in the buffer from 20 event-ms waiting for a writer in a two-event timer scenario. PostgreSQL recorded six separately sampled checkout and transaction durations. |

## Partially implemented

- Stage 3 supplies immutable results, the nonblocking callback after an attempt is consumed, and an explicit resubmission interface. Automatic retries, failure classification policy, circuit breaking, permanent compensation, and durable DLQ routing belong to later stages. A failed individual retry cannot resolve evidence that an earlier attempt may have committed.
- The prefetch compatibility setting is exposed for the RabbitMQ adapter. Local forced draining is tested with queued and admitted work. Channel cancellation, broker ACK handling, deadline expiry, and safe process teardown on unresolved work still require integration.
- Batch and timing counters are in-process snapshots. Recording them alongside the real load runs and choosing the fastest configuration remain performance work. The test runtime emitted an SLF4J binding warning from HikariCP. Stage 3's JDBC measurement and result assertions still passed.

## Unverified

Production batch fill ratios, throughput, and latency for the required workload runs remain unmeasured. The 5,000-event test uses synthetic messages and a controlled writer. WebSocket publication, RabbitMQ settlement, and an end-to-end shutdown have separate verification gates. No tests in this stage changed existing queues, existing database records, or prior performance data.

## Reproduce

Use JDK 11 and Maven from the repository root. The PostgreSQL commands also require Docker and Python 3. The runner starts a fresh loopback-only database, applies the checked-in SQL, and removes the container and its volume. `MVN` can point to Maven when it is outside `PATH`.

```sh
mvn -B -pl consumer-v3 package
python3 consumer-v3/test-stage1.py --tests SwipeBatchSchedulerPostgresTest
python3 consumer-v3/test-stage1.py
```

- [Initial compile](01-compile.log)
- [Initial package and unit run](02-package.log)
- [Initial JDBC integration and regression](03-postgres-integration-and-regression.log)
- [Pooled writer compile](04-pooled-writer-compile.log)
- [Package and instrumentation tests](05-package-with-metrics.log)
- [Pooled PostgreSQL integration and regression](06-postgres-pooled-integration-and-regression.log)
- [Final JDK 11 package](07-final-java11-package.log)
- [A2 byte comparison](08-a2-comparison.log)
- [Final PostgreSQL integration and Stage 1 regression](09-final-postgres-integration-and-regression.log)

All recorded build and test attempts completed successfully. The conditional skips in the Maven-only logs have corresponding executed JDBC results in the PostgreSQL logs.
