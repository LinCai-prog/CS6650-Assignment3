# Consumer v3 Stage 2 validation

## Passed

The final Corretto **11.0.32.1** Maven package run passed **25 unit and concurrency tests** with no failures. It skipped the JDBC test when no test database was configured. The disposable PostgreSQL **17.12** run passed **one JDBC integration test** and reran the **three generation-version unit tests**. Across the two runs, all **26 distinct tests** passed. The A2 comparison checked the file sets and byte contents of the POM and the entire source tree, including tests and resources. All **53 files** matched Assignment 2.

| Acceptance criterion | Implementation | Verification and observed result |
| --- | --- | --- |
| Independent intake, aggregation, and writer capacity | `ConsumerPipeline` owns three configured pools. Writer tickets cap dispatched work at the writer count. | `blockedWriterDoesNotOccupyIntakeOrAggregationCapacity` held the only writer, rejected a second submission, and completed parsing and aggregation on two distinct threads. |
| Ordered delivery and parallel resorts | Receipt registers one FIFO per resort and schedules only its head. The resort mailbox preserves aggregate intake order. | `parkedHeadPreservesParsingAndAggregationOrderAndBoundsTheChannelWindow` observed parsing order 1, 2, 3 and aggregation order 1, 2, 3. `enqueuesDuringActiveDrainYieldOnceAndOtherResortsRunInParallel` ran a quiet resort while the hot resort's first task was held. |
| Intake validates the A2 message and route | `ValidatedSwipe` uses the existing A2 Gson version, strict JSON reading, explicit business-field validation, and a routed-resort check. | `ValidatedSwipeTest` preserved case, original JSON and string IDs. It rejected bad values, missing fields, malformed JSON, bad UTF-8, and routing mismatch. `malformedAndOversizedDeliveriesRetainBoundedFailureRecords` verified failure records stay in the prefetch window. Oversized bodies retain only a reason. |
| Global and resort limits | One nonblocking global semaphore, one count per resort, and a global publication budget share the exact ID claim lock. | `globalAndResortLimitsHoldAndRotatingAdmissionLetsQuietResortIn` admitted at most two events from the hot resort and three globally. |
| Atomic claim and duplicate handling | The same lock updates the committed set, pending registry, and reservations. Pending comparisons permit changed ingest metadata and reject changed business fields. | `concurrentParsingOfOneIdClaimsOnlyOnceAcrossResorts` observed one attached and one conflicting delivery after two parsers returned the same ID concurrently. `duplicatesShareOnePermitAndPendingConflictsDoNotReachAggregation` verified pending and committed duplicates add zero aggregation work, even at capacity. |
| Reserve before aggregation and unwind partial failures | Global and resort caps reserve write and outcome slots structurally. A new claim reserves both publication credits before its aggregate task is queued. | `exhaustedPublicationsRollBackPartialReservationAndCannotStarveCompletion` observed parking with fewer than two credits, progress after confirmation, and complete recovery of permits and credits. `initialHandoffRejectionQuiescesWithoutMutatingOrConsumingCapacity` forced a rejected handoff, observed zero aggregations and a held delivery, and verified teardown restored all reservations. |
| Retain through retry and release exactly once | Attempts have identity, duplicate outcomes are rejected, and terminal transitions return the unique permit once. Permanent rollback and failure handoff are separate steps. | `attemptIdentityRetainsPermitOnRetryAndReleasesExactlyOnce` saw no release for retry and no second release for stale results. `permanentFailureKeepsCorrectionAndPermitUntilDurableFailureHandoff` kept the permit until the simulated handoff. `unexpectedAggregationFailureDoesNotAcknowledgeEvenWithConfirmedWrite` retained the claim when the required aggregate callback failed. |
| Reserved completion capacity and bounded priority | Separate intake and outcome mailboxes each have the resort cap. A separate single control slot cannot use outcome capacity. The completion streak persists across task/time quanta. | `fullIntakeStillHasIndependentCompletionSlots` filled both queues independently and drained outcomes first. `completionAndControlRunAheadOfSaturatedIntakeWithBoundedPriority` observed control, completion, then intake within the configured burst. Publication exhaustion also left completion runnable. |
| Single drain owner and no lost wake-ups | Each mailbox changes idle, scheduled, and running state under its lock. An arrival sees either a scheduled continuation or a free scheduling slot. Arbiter readiness and its scheduled flag share the admission lock. | `enqueuesDuringActiveDrainYieldOnceAndOtherResortsRunInParallel` enqueued both work classes while one drain was held, observed a maximum of one owner, and drained both tasks. `quantumYieldsAtTailWhileHotResortContinuesSubmitting` verified a quiet resort ran after one hot quantum and an enqueue after idle ran. The parked-head test recovered after release without another delivery. |
| Bounded backpressure and fair admission | Each active generation owns at most one prefetch window. The arbiter rotates one ticket per ready resort and stops when no head is eligible. | `globalAndResortLimitsHoldAndRotatingAdmissionLetsQuietResortIn` also ran with one global permit and admitted the waiting quiet resort after at most one more hot grant. The parked-head test filled the window and stayed idle until completion returned capacity. The Stage 2 interface has no broker requeue call. |
| Channel generations and intake shutdown | Channel invalidation drops obsolete references. Intake closure leaves execution capacity open until accepted work drains. | `channelInvalidationDiscardsOldTagsWithoutDroppingAdmittedClaim` and `reconnectDuringParsingCannotClaimTheObsoleteHead` rejected stale tags and kept surviving claims. `intakeStopConcurrentWithParsingRetainsTheUnadmittedDelivery` held the parser across closure and observed no new claim. `ordinaryIntakeStopAllowsAlreadyAdmittedAggregationWriterAndCompletion` drained accepted work after closure. |
| Fence and Stage 1 compatibility | The production constructor takes the recovered snapshot and the same `OwnerSession` used by the writer. | `gateClosesOnFenceOrShutdownWhileAdmittedCompletionStaysAvailable` kept an admitted completion runnable after fencing. `PostgresConsumerStoreTest` verified concurrent shared-lock writers, a waiting takeover, stale-owner rejection, closure of both Stage 2 gates, idempotent replay, exact IDs, invalid-write rollback, and consistent hydration. |
| Version range and A2 preservation | The Stage 1 encoder bounds the local counter at 999,999,999. The A2 module remains an independent baseline. | `LeaderboardVersionTest` passed three tests including rejection of counter 1,000,000,000 and the maximum generation bound. [Byte comparison](03-a2-comparison.log) |

## Failed attempts

The [first expanded-suite package attempt](04-java11-package-rerun.log) failed to compile a test because its method did not declare the checked exception from waiting on a future. The declaration was fixed and the [final package run](05-java11-package-final.log) succeeded. There are no remaining test failures.

## Partially implemented

- Stage 2 reserves write capacity and supplies bounded execution tickets and attempt identities. Stage 3 must connect the per-resort FIFO write buffer, mixed and single-resort selection, size/time triggers, and writer dispatch. There is no batching policy in this stage.
- Publication credits and the serial callback are available. Stage 4 must install the restored totals, apply mutations, guard the actual local counter increment before any versioned mutation, and test exhaustion with the live publisher. Stage 2 has no counter advancement or live WebSocket publisher.
- The pipeline tracks channel generations and ACK eligibility, and accepts a controlled terminal failure-handoff signal. Stages 5 and 6 must connect those transitions to actual ACK prefixes, DLQ confirmation, retry classification, uncertain commits, and deadline shutdown. An unexpected callback or scheduling failure closes intake and retains unresolved work for recovery.
- Capacity defaults are not inferred from these tests. The constructor takes a uniform per-resort prefetch and quota. A production caller must serialize callbacks for each channel and align local prefetch with the broker. A parse in progress can transiently retain its old body while a replacement generation starts. Only one parser per resort can do this.

## Unverified system behavior

RabbitMQ deliveries, NACK/requeue rates, actual ACK and DLQ settlement, WebSocket fencing and live publication, a broker-connected graceful shutdown, and end-to-end load behavior require subsequent stages. These results use synthetic messages and controlled stage boundaries. The database integration used a fresh, loopback-only instance and removed it and its volume. No existing queues, database records, or performance results were changed.

No change to an accepted ADR was needed. Stage 2 uses one bounded, coalescing control slot per resort. A full or stale delivery window returns an explicit status to the channel adapter without creating a local record. Broker reconnect and flow control still need integration.

## Reproduce and inspect

Use JDK 11 and Maven from the Assignment 3 root. The isolated integration run additionally requires Docker and Python 3. Set `MVN` for the Python runner if Maven is outside `PATH`. Optionally set `MAVEN_REPO_LOCAL` for that runner.

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 11)
mvn -B -pl consumer-v3 package
python3 consumer-v3/test-stage1.py
```

The first command builds the module and runs the unit suite. The runner applies `database/setup.sql` in a disposable instance, runs the JDBC regression including Stage 2 gate checks, and removes the instance. Run commands sequentially to preserve Maven reports.

- [Initial compile](01-compile.log)
- [Initial package run](02-java11-package.log)
- [A2 byte comparison](03-a2-comparison.log)
- [Failed expanded-suite build](04-java11-package-rerun.log)
- [Final JDK 11 package run](05-java11-package-final.log)
- [JDK 11 and disposable PostgreSQL regression](06-java11-postgres-regression.log)
