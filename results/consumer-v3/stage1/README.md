# Consumer v3 Stage 1 validation

Stage 1 was implemented and verified on November 30, 2026, Pacific time. The [final build](java11-build-and-jdbc.log) packaged the `consumer-v3` JAR on Corretto **11.0.32.1** with Maven **3.9.11** and tested real JDBC calls on **PostgreSQL 17.12** in a disposable localhost-only container. [Toolchain output](environment.txt)

| Check | Observed result |
|---|---|
| Maven package and Java tests | **PASS**. Three unit tests and one PostgreSQL integration test passed, with zero failures, errors, or skips. |
| Numeric versions | **PASS**. Adjacent ranges are disjoint and the highest generation reserves a full range within JSON's exact integer limit. |
| Shared-lock writers and takeover | **PASS**. Two writer transactions reached commit together. The takeover waited while each old writer still held its lock and restored both swipes afterward. |
| Stale writer | **PASS**. Its next write raised `SK001` before calling `record_swipes`. The latch then rejected `requireActive()`. |
| Replay and input failure | **PASS**. Replay inserted no rows and changed no totals. Case variants retained exact A2 ID semantics. The invalid batch rolled back. |
| Snapshot consistency | **PASS**. PostgreSQL reported read-only `REPEATABLE READ`. A test transaction committed a new swipe between the totals and ID queries, and both restored collections still represented the earlier snapshot. |
| Existing SQL tests after the migration | **PASS**. Write contract, concurrent duplicate, and all 36 query correctness cases passed. [SQL regression log](sql-regression.log) |
| Original lock experiment reproduced | **PASS**. The standalone `psql` test reproduced the concurrent locks, takeover, late stale writer, and post-transition totals. [Probe evidence](../../database-validation/fencing-probe/reproduction-rerun.log) |

The [initial build](build-and-jdbc.log) failed because a filename-only rename left the version class missing on this filesystem. Restoring the class under its final name fixed compilation. An [intermediate rerun](build-and-jdbc-rerun.log) passed. The final JDK 11 run also verifies the server-side snapshot mode.

Stage 1 restores state and exposes the local fence latch. Runtime admission, ordered WebSocket publication and generation probes, RabbitMQ ACKs, driver-level ambiguous commit fault injection, retries, circuit breaking, DLQ, shutdown, and workload results remain integration work. The A2 consumer POM and all 52 source and test files matched the original Assignment2 copy byte for byte.

[Reproduction instructions](../../../consumer-v3/README.md) · [Stage plan](../../../architecture/CONSUMER_V3_IMPLEMENTATION_PLAN.md)
