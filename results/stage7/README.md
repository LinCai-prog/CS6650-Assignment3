# Stage 7 local verification and deployment readiness

## Database initialization and migration

On the existing local Compose database, the preflight found no other client sessions, no swipe rows and neither Consumer v3 singleton table. Both schema-only migrations applied twice in one transaction. Each table retained one seed and swipe/daily totals counts remained zero. The integration stack independently verified clean PostgreSQL initialization before starting Consumer v3. The isolated role test verified that the writer could use the fence, probe table and swipe function, and that the reader could read stats without insert privileges. [Migration preflight](01-existing-database-preflight.log) · [Migration output](02-existing-database-migration.log) · [Monitor and role validation](10-monitoring-and-role-grants.log)

## Local integration checks

The stack uses real PostgreSQL 17, RabbitMQ 4, two Tomcat 9 ingest containers, a packaged Consumer v3, and the JDK 11 load client. The final run used a dedicated RabbitMQ vhost. The harness checks accepted event IDs and payloads against PostgreSQL raw data, compares daily aggregates and top-ten snapshots independently, and waits for RabbitMQ ready and unacknowledged counts to reach zero. It also checks duplicate counters and receives live versions for all ten load-client subscriptions. [Final run](runs/20261201T202526Z-17b149/result.json) · [Final integration log](12-final-local-integration.log)

| Scenario | Result |
| --- | --- |
| Deterministic | Seven unique swipes persisted, with two HTTP replays of the same event. Both hosts accepted swipes. The fixture exercised favorite-lift ties, empty stats, and all eight queries. The existing WebSocket subscriber recovered a generation-2 snapshot after consumer restart. Accepted swipes queued during the stop while the Stats API retained its earlier committed total. |
| 1K smoke | 1,000 HTTP 201 responses and 1,000 unique persisted IDs. The client saved post-load Metrics API JSON. The deliberate replay left row counts unchanged. All ten boards matched on both hosts. |
| 10K integration | 10,000 HTTP 201 responses and 10,000 unique persisted IDs. The client saved post-load Metrics API JSON. The deliberate replay left row counts unchanged. All ten boards matched on both hosts. |

The JDK 11 reactor passed 142 tests and four standalone client checks. Earlier fencing, live publication, batching, settlement, crash and uncertain-commit regressions passed against disposable services. The SQL write contract and all 36 query assertions passed. The initial integration attempts were preserved. One hit an HTTP disconnect before Tomcat could serve requests. The other waited on ingest health before a snapshot responder existed. The runner now waits for the swipe topology, starts the consumer and only then requires ingest health. [Initial startup attempt](04-first-integration.log) · [Readiness dependency attempt](05-integration-after-readiness-fix.log) · [First complete integration](07-integration-after-startup-order.log) · [Prior regressions](08-jdk11-disposable-regressions.log) · [Final JDK 11 build](11-local-default-jdk11-build.log)

No correctness-critical blocker remains for the validated local deployment. Existing Stage 6 limits still apply around unobservable broker settlement, per-process retry accounting, and full AWS deployment. The small integration checks do not establish the assignment's latency targets, maximum sustained throughput, the best batch profile, or endurance stability. [Prior gaps](../consumer-v3/stage6/README.md#remaining-verification)

## API and consistency

`GET /server-v2/skiers/{skierId}/stats` returns the skier ID, aggregate runs and vertical, and per-resort/day runs, vertical, and favorite lift. An unknown skier ID produces zero totals and an empty array. The legacy `/skiers/stats` ingest counters remain available.

`GET /server-v2/metrics` takes required ISO-8601 `startTime` and `endTime` values. `skierId`, `resortId`, and `dayId` default to `1`. `limit` defaults to 100 with a maximum of 1,000. `bucket` defaults to `minute` and also accepts `second`. Second buckets permit up to six hours. Minute buckets permit up to 31 days. The Analytics time window includes its start and excludes its end. Daily skier stats and daily ranking use their requested IDs and day, independent of the analytics window. The response includes all eight SQL results and `persistedSwipes` for that time window. Both routes read committed PostgreSQL data. A broker-confirmed HTTP 201 can precede visibility on a stats read.

Enable the client's Metrics API call with `SKITRAK_REPORT_METRICS=true`. It logs the full response after the configured WebSocket drain and writes `persisted_metrics_<mode>.json` in the run directory. Optional `LOAD_METRICS_START_TIME` and `LOAD_METRICS_END_TIME` values override the client capture window. Log an additional request after complete broker drainage if the initial committed count is still behind. [1K client JSON](runs/20261201T202526Z-17b149/smoke/persisted_metrics_smoke.json) · [10K client JSON](runs/20261201T202526Z-17b149/medium/persisted_metrics_medium.json)

## Handoff

The local deployment script and PostgreSQL and RabbitMQ samplers passed a separate smoke check. The Consumer v3 shutdown returned `DRAINED` before stopping its dependencies. The first shell attempt used an unsupported curl flag and is retained. The final A2 comparison matched all 53 original consumer files. [Shell smoke attempt](13-deployment-and-monitoring-smoke.log) · [Corrected deployment smoke](17-deployment-monitoring-rerun.log) · [Final file and duplicate checks](14-final-evidence-check.json)

Use the local scripts to reproduce correctness checks. The five tuning profiles, 500K/1M workloads and endurance command generator are staged for approval. No formal benchmark or AWS account operation was performed. The monitoring summary demonstrates the script on a mixed local integration window. Its rate is unsuitable as a benchmark. [Local monitoring output](15-local-monitor-summary.json) · [Load-test tools](../../load-tests/README.md) · [AWS estimate](../../deployment/A3_AWS_PLAN.md) · [Rubric and submission gaps](ASSIGNMENT3_CHECKLIST.md) · [Performance report outline](PERFORMANCE_REPORT_DRAFT.md)
