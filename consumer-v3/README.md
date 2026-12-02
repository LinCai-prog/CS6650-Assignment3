# Consumer v3 foundation and admission pipeline

[ADR-0001](../architecture/adr/0001-consumer-v3-deduplication.md) defines the committed ID set and recovery snapshot. [ADR-0002](../architecture/adr/0002-consumer-v3-pipeline.md) defines the fenced writer and live pipeline. [Implementation plan](../architecture/CONSUMER_V3_IMPLEMENTATION_PLAN.md)

## Startup and writes

For a standalone process, build with JDK 11 and run `java -jar consumer-v3/target/consumer-v3-1.0-SNAPSHOT-all.jar`. Export the database and broker connection settings and ensure the A3 resort source queues exist first. The process prints its owner generation, periodic structured metrics, and shutdown result. See the environment example for the batch, pool, admission and recovery settings. [Deployment environment](../deployment/consumer-v3.env.example) · [Local stack](../load-tests/README.md)

Apply [`database/setup.sql`](../database/setup.sql) to initialize a fresh PostgreSQL database. On a database already initialized for A3, apply the owner and recovery probe migrations to the intended database. The idempotent seeds preserve any existing generation and probe record.

```sh
psql -X -v ON_ERROR_STOP=1 -f database/sql/consumer-owner.sql
psql -X -v ON_ERROR_STOP=1 -f database/sql/consumer-recovery-probe.sql
```

Construct `PostgresConsumerStore` with a `DataSource` that supplies clean, exclusive JDBC connections and a positive fetch size. The single authorized starter calls `startOwner()`. It reports success after the generation advance commits and the read-only `REPEATABLE READ` restore completes. Install the returned snapshot before enabling intake or serving a recovered board. Keep the generation-bound `writer()` afterward. Its lifetime is independent of the startup snapshot.

All v3 write attempts use `SwipeBatchWriter.writeBatch` with an array of A2 swipe messages. It returns the newly inserted IDs after commit. A replay may return an empty set and still succeed. The writer latches `isFenced()` when it observes a different generation and subsequent calls fail with `SK001`. Boot fails closed if the singleton is missing, at its upper bound, or ownership cannot be confirmed. Treat connection or commit failures as unresolved until retry or verification establishes the outcome.

Use `PostgresWriterPool.open(physicalSource, maxConnections, checkoutTimeout)` for the Stage 3 HikariCP pool. Keep the pool open through recovery, writes, and the local drain. The caller owns its lifecycle. A `DataSource` that supplies clean, exclusive connections remains supported.

## Stage 2 handoffs

Construct `ConsumerPipeline` with the recovered `StartedOwner`, a `PipelineConfig`, and a `ResortWork` implementation. The pipeline uses the recovered exact ID set and the writer's fence latch. Use `LeaderboardConsumer` to install recovered totals and connect live publication as well.

- `openChannel` and `receive` represent one ordered delivery stream per resort. `HELD` owns a local record and leaves it unacknowledged. Each stream has at most its prefetch count of local records. A parked head prevents further parsing at that resort. On channel failure, `invalidateChannel` removes old delivery references and preserves admitted claims.
- An admitted `Claim` carries an immutable swipe, one event permit, structural write and outcome reservations, and two publication credits. A single rotating arbiter classifies ready heads and reserves capacity. The per-resort drain handles aggregate and outcome callbacks. Both callbacks must return without waiting for JDBC, publication, ACKs, or capacity.
- The Stage 3 constructor takes a `BatchConfig` and sends the immutable request to the batch buffer after the resort's aggregate callback returns. A writer ticket supplies the generation-bound `SwipeBatchWriter`. Outcomes return to the original resort lane.
- A confirmed commit makes matching delivery records `ACK_READY`. Invalid and conflicting deliveries wait for a confirmed failure handoff. The Stage 5 worker takes a contiguous prefix for settlement. `retireDelivery` remains available for manual pipeline tests.
- `closeIntake` stops admission, preserves held deliveries and control capacity, and force-flushes writes for previously admitted events. This includes events whose aggregate callbacks run after intake closes. `close` closes the executors after local work, publication credits, and delivery records have drained. Broker cancellation and deadline recovery belong to Stage 6.

## Stage 3 configuration and metrics

Construct `ConsumerPipeline(pipelineConfig, batchConfig, startedOwner, resortWork)` for automatic write-behind. The three-argument constructor remains available for Stage 2 tests and manual handoffs.

| Setting | Configuration |
| --- | --- |
| Target and age | `new BatchConfig(targetSize, Duration.ofMillis(flushMs))` uses mixed mode. Assignment 3 values are 100, 500, 1,000, and 5,000 events and 100, 500, and 1,000 ms. |
| Batch composition | Pass `BatchConfig.Mode.SINGLE_RESORT` to the three-argument `BatchConfig` constructor for the comparison. |
| Admission and writer threads | Set global and per-resort lifecycle capacities, per-resort prefetch, publication credits, and writer count in `PipelineConfig`. The RabbitMQ adapter should pass `prefetchPerResort()` to each resort's channel QoS. |
| JDBC capacity | Set `maxConnections` in `PostgresWriterPool.open`. A dedicated pool with at least one connection per active writer allows all writer slots to transact concurrently. A smaller pool can make checkout the limiting stage. [HikariCP configuration](https://github.com/brettwooldridge/HikariCP/tree/HikariCP-5.1.0#frequently-used) |

The per-resort FIFOs are shared by both modes. A full mixed batch needs global capacity of at least its target and enough usable credit across active resorts. Each resort contributes at most the lesser of its local quota and prefetch. A full single-resort batch needs that capacity at one resort. Two concurrent full 5,000-event batches require at least 10,000 outstanding-event slots and enough channel, publication, and writer capacity to use them. The input rate still determines whether a batch reaches its target before the timer. These are capacity conditions, not workload results.

`BatchWriteResult` carries the event ID, claim and attempt token, batch number and position, disposition, and JDBC error if present. An `INSERTED` or `ALREADY_PRESENT` result confirms durability. `NOT_COMMITTED` means the attempt failed before invoking commit. `COMMIT_UNKNOWN` keeps the claim unresolved and preserves SQLSTATE and cause. `OWNERSHIP_LOST` closes intake and prevents further writer dispatch for that owner. `afterWriteResult` runs after the preceding completion consumed its attempt. `resubmitWrite` remains available for manual configurations. See Stage 6 for automatic retries.

`batchMetrics()` exposes actual batch sizes and trigger counts, buffered, in-flight, unresolved and total outstanding events, confirmed events, new inserts, already-present results, and duplicate deliveries. Sample counter deltas over the experiment window for throughput. The two scheduling durations are per event. Buffer wait is from enqueue until the selected batch first met a flush condition, or zero when the event joined an eligible batch. Writer wait is the remaining time until pull. JDBC checkout and the JDBC transaction are timed separately per transaction attempt, with transaction time including the fence and commit or rollback. Trigger counts use the condition at pull with precedence forced, size, then time.

## Stage 4 live leaderboard

Build `LeaderboardConsumer` from the Stage 1 `StartedOwner`, the pipeline and batch configurations, and a confirmed sender. The composition root hydrates the standings before returning the pipeline. It uses the A2 wire payload and ranking order. The original source timestamp and the aggregate timestamp go with each ordered live update. The per-board counter starts at zero and checks the generation boundary before mutating a versioned board. The caller can use `RabbitLeaderboardTransport` as sender and start its snapshot responder on a separate RabbitMQ channel once hydration completes.

Admission reserves one live credit and one correction credit. Aggregation returns an unused live credit once the top-N comparison finishes. Settlement returns an unused correction credit. Once a frame takes a credit, the publisher holds it until broker confirmation. Retries keep the original frame and version at the head of the publication queue. Saturation pauses new claims while the reserved completion mailbox remains available.

After observing its fence, the owner stops admitting new claims and starting publications or serving snapshots. An already in-flight publication may still be confirmed. The ingest host rejects earlier generations once it learns the new generation. It also rejects superseded snapshot responses and lower installed versions.

`reconcilePermanentFailure` matches the current claim and most recent definite failure after its write result is consumed. The claim remains ineligible for compensation if any earlier attempt may have committed. Compensation runs on the resort mailbox and uses the reserved correction credit if the top N changes. The ingest host sends that change as a versioned replacement snapshot in the ordered stream. The claim stays pending until durable failure handoff.

Set `SKITRAK_LEADERBOARD_GENERATION_PROBES=true` on the A3 ingest host. The first probe runs when the RPC channel is ready. `SKITRAK_GENERATION_PROBE_INTERVAL_MS` defaults to `5000` and `SKITRAK_GENERATION_PROBE_TIMEOUT_MS` to `2000`. The ingest host refreshes quiet and active subscriptions after discovering a newer generation and preserves the installed version across snapshot requests. Legacy deployments leave probes disabled. Use a fresh ingest host process when switching back to a legacy owner.

Publication metrics retain the last generated and last broker-confirmed version per board and separate retry counts. The client reports its last received version, duplicate versions, gaps within a live subscription interval, recovery snapshots, and correction snapshots. Push, source-to-client and aggregate-to-client sample populations exclude snapshots, corrections, and stale frames. Clock synchronization is required for latency across hosts.

## Stage 5 swipe intake and acknowledgements

Start `RabbitSwipeIntake` with the hydrated `LeaderboardConsumer.pipeline`, a factory for fresh exclusive channels, the ACK batch size, the flush interval, and the channel reopen delay. The caller owns the RabbitMQ connection. Disable RabbitMQ client's automatic recovery for this connection. Keep the existing A2 `resort.<id>` queues and routes.

Each resort worker applies the pipeline's prefetch to its manual-ACK channel. A completion signals the worker when delivery records become eligible, and a timed flush handles smaller prefixes. The worker transfers and retires a ready prefix before sending one cumulative `basicAck`. The first unresolved tag blocks later ACKs. The worker closes a channel if it cannot establish the send outcome and opens a fresh generation only after the predecessor closes. A surviving event claim may take a replacement delivery; a committed replay joins settlement directly.

Delivery tags are scoped to the bound channel and its worker generation. A stale callback cannot take or confirm a prefix on the replacement, even when RabbitMQ reuses a numeric tag. Once the consumer observes a PostgreSQL ownership fence, it closes admission and cancels the subscription. The next owner restores committed IDs and leaderboard totals before taking any redeliveries. A persisted event can then settle without writing or applying its contribution again.

`RabbitSwipeIntake.ackMetrics(resort)` exposes settlement counters per resort. An ACK gap starts when a completed delivery waits behind an earlier unresolved delivery and closes when the last such blocker clears. The snapshot reports the current gap age, resolved gap count and duration, and gaps interrupted by channel closure separately. Completed-but-unacknowledged includes ready deliveries and the single prefix waiting for the local transport call to return. The mean ACK batch size divides deliveries by successful local ACK frame sends. Compute the same ratio from counter deltas to compare load-test intervals. RabbitMQ does not send a consumer ACK confirmation.

Prefetch utilization is the tracked delivery count divided by configured per-resort prefetch. It excludes the retired prefix currently in the transport, which is exposed separately. It measures the consumer's local window. Read the broker's unacknowledged delivery count separately when validating broker-side utilization.

For a standalone intake adapter, call `pauseIntake()` to close admission and let writes and ACKs continue. Call `close()` when the source channels should be aborted. RabbitMQ retains unsettled deliveries after closure. `ConsumerRuntime` coordinates these operations with the running PostgreSQL and publication workers.

## Stage 6 recovery and shutdown

Use `ConsumerRuntime.start(store, connectionFactory, config)` for a hydrated owner with automatic recovery. The runtime owns its RabbitMQ connection and exclusive channels, including the snapshot responder. It disables RabbitMQ client auto-recovery and reinstalls subscriptions after connection loss. The caller owns the JDBC data source and supervises one active starter and subscription owner.

The runtime checks PostgreSQL ownership in the background every second by default. The last `ConsumerRuntime.Config` argument can override the interval. A confirmed generation mismatch latches the writer inactive, wakes source-channel workers to cancel intake, and gates live publications, snapshots, and DLQ sends. The probe uses a JDBC connection outside the publication and aggregation paths. If a probe cannot reach the database, the writer still fences every transaction, and AMQP detection waits for the next successful generation read. An AMQP frame already in flight can finish. Receivers that learn the successor generation reject frames from prior generations.

| Write outcome | Action |
| --- | --- |
| Confirmed transient failure | Schedule capped exponential backoff with jitter. The existing claim keeps its permit and completion reservation. |
| Commit uncertain | Preserve the visible contribution and replay the immutable swipe through the fence. An `ALREADY_PRESENT` outcome confirms durability. An uncertain claim remains protected against compensation even if a later attempt is known to have rolled back. |
| Definite input error with a verified batch position | Compensate just that event on the resort lane. Requeue the other rolled-back claims. Confirm a persistent and routed RabbitMQ DLQ publish before making the failed claim's source deliveries ACK-eligible. Invalid intake or conflicting deliveries use the same DLQ without an event permit. |
| Ownership loss | Close admission and stop new writes and publications for the fenced owner. A ready ACK prefix from previously confirmed commits may finish on the retiring channel. |
| Schema, permission, or unclassified definite error | Close admission and expose `pipeline.failure()` for diagnosis. Hold unsettled deliveries for recovery. |

### Retry budget and circuit breaker

| Setting | Starting value and behavior |
| --- | --- |
| `RecoveryConfig.defaults()` | 100 ms initial backoff ceiling and 5 s maximum. Jitter is uniform from half the current ceiling, rounded up, through the full ceiling. |
| Write attempts and retry deadline | Six total JDBC attempts or 30 elapsed seconds from the first JDBC attempt, whichever first prevents another attempt. Count checkout failures. Include backoff, batch and breaker waiting in elapsed time. Waiting alone spends zero write attempts. The deadline leaves a transaction already in JDBC free to report its outcome. |
| Circuit breaker | Three consecutive retryable transaction failures and a two-second cooldown. A positional rejection does not open the breaker. |
| Runtime settings | Use a 2 s DLQ confirm timeout and a 30 s shutdown grace as starting values in `ConsumerRuntime.Config`. The ownership check defaults to 1 s. |

With six total attempts the five retry ceilings are 100, 200, 400, 800, and 1,600 ms. The 5 s ceiling still applies with larger attempt counts. Each claim owns at most one delayed retry or buffered retry expiry at a time. The writer returns its connection before the prior outcome can schedule backoff. Each real retry uses the same claim and a fresh attempt token and re-enters the normal batch scheduler. An exhausted claim retains its lifecycle permit and any uncertain contribution. It does not stop admissions on its own.

`OPEN` pauses new unique admissions and database batch attempts. Known duplicates and safe settlement can still progress. After cooldown, one independent recovery transaction uses the same JDBC pool and generation fence, calls `record_swipes` with an empty array, and updates the singleton `consumer_recovery_probe` row. Only a confirmed commit permits verification with a real batch. The row is independent of swipe events, aggregate totals, and per-claim budgets. Existing buffered work has priority. With no buffered work, the arbiter can admit one new claim using existing lifecycle, resort, and publication capacity. A recovery batch can flush immediately. A zero-insert replay settles the relevant claim and leaves the breaker half-open. A confirmed real new insert closes it. Failed probes reopen the circuit with a cooldown. With no eligible work, the half-open scheduler waits for a capacity or intake signal. Results from superseded breaker epochs cannot change its state.

### Supervised recovery

1. Inspect `runtime.pipeline().recoveryMetrics()` and `runtime.pipeline().exhaustedClaims()`. The metrics report actual claim attempts, retries, authorizations used for replay, scheduled and observed backoff, breaker transitions, probe results, durable lookup outcomes, oldest unresolved age, and DLQ outcomes. The exhausted snapshot reports exact IDs, attempt counts, and uncertainty.
2. Once PostgreSQL is reachable, the runtime checks exhausted IDs in bounded batches. A positive primary lookup with a matching owner can settle that claim through its resort executor without a write or reapplying vertical. An absent or inconclusive result leaves the claim and its delivery unresolved. An attempt limit or a later rollback cannot establish that an earlier uncertain write failed.
3. If a claim still needs another write, an authorized operator can have the hosting process call `runtime.pipeline().authorizeExhaustedReplay(eventId)` for one additional attempt. Inspect the resulting attempt count and outcome before approving another. An approval does not renew the deadline or reset history. No external admin endpoint is provided.
4. If all permits stay occupied and targeted recovery cannot proceed, capture the exhausted IDs and counts, explicitly decide whether to give absent redeliveries a new budget, and perform a supervised shutdown and takeover. The successor waits for the old PostgreSQL fence, then hydrates exact IDs and totals from one snapshot. Committed redeliveries settle directly. Absent redeliveries become new in-memory claims under that operator decision. Retry counters are process-local and automatic runtime restart is outside this design.

The DLQ publisher uses the exact event ID as AMQP `messageId` when available and copies the original payload into the body. Headers include `source-queue`, `failure-reason`, optional `failure-sql-state`, `db-write-attempts`, `db-write-retries`, `dlq-publish-attempt`, and `body-omitted`. Counts describe the current claim or delivery. Oversized messages retain their reason and omit the body according to the intake size bound. RabbitMQ must confirm the persistent mandatory publish with no `basic.return` before the source delivery can become ACK-eligible.

`shutdown(timeout)` pauses broker intake, forces partial write batches, and drains safe ACK prefixes and ordered publication. `DRAINED` means local work and source channel closure completed. At `DEADLINE`, the runtime retires the local owner, prevents new writes and publications, and closes broker transport so unresolved deliveries stay unacknowledged and can return. A JDBC transaction that already executed its write may still commit or roll back. A succeeding owner acquires the PostgreSQL fence before hydrating IDs and totals from one repeatable-read snapshot. If the broker accepts a DLQ publish but the consumer crashes before acknowledging the source, RabbitMQ can redeliver the original and the next consumer may produce another DLQ record. DLQ handlers that need idempotent handling can use the preserved identity.

## Build and verify

Use JDK 11 or later, Maven, Docker, and Python 3. From the repository root:

```sh
mvn -pl consumer-v3 -am test
python3 consumer-v3/test-stage1.py
python3 consumer-v3/test-stage1.py --tests SwipeBatchSchedulerPostgresTest
python3 consumer-v3/test-stage1.py --tests LiveLeaderboardPostgresTest
python3 consumer-v3/test-stage1.py --tests LeaderboardCorrectionPostgresTest
python3 consumer-v3/test-stage4-rabbit.py
python3 consumer-v3/test-stage4-rabbit.py --settlement
python3 consumer-v3/test-stage4-rabbit.py --settlement-replay
python3 consumer-v3/test-stage4-rabbit.py --settlement-restart
for scenario in outage presence absence breaker classification dlq dlq-crash reconnect fence deadline deadline-prepare; do
    python3 consumer-v3/test-stage4-rabbit.py --recovery "$scenario"
done
```

The first command runs the unit tests. The PostgreSQL commands apply the checked-in schema in a fresh authenticated loopback container and remove it after each run. The broker runner verifies publication, snapshot RPC, and ingest probes. The settlement modes use both disposable services and cover ACK gaps and prefetch, zero-insert replay after an uncertain commit, and restart and fencing during settlement. The restart mode kills only the dedicated test JVM. Set `MVN` to the Maven executable if it is outside `PATH`. An optional `MAVEN_REPO_LOCAL` redirects the Maven cache.

The [Stage 6 results](../results/consumer-v3/stage6/README.md) document resilience and the Stage 7 boundary. The [Stage 5 results](../results/consumer-v3/stage5/README.md), [Stage 4 results](../results/consumer-v3/stage4/README.md), [Stage 3 results](../results/consumer-v3/stage3/README.md), [Stage 2 results](../results/consumer-v3/stage2/README.md), [Stage 1 results](../results/consumer-v3/stage1/README.md), and [SQL fencing experiment](../results/database-validation/fencing-probe/README.md) retain earlier evidence.
