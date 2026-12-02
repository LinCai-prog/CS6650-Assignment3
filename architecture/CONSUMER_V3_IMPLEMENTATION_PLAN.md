# Consumer v3 implementation plan

[ADR-0001](adr/0001-consumer-v3-deduplication.md) defines identity and recoverable standings. [ADR-0002](adr/0002-consumer-v3-pipeline.md) defines ordering, reservation lifecycles, and fenced writes. The [architecture specification](CONSUMER_V3_PROPOSAL.md) contains the event and component diagrams. Implement each stage after its dependencies pass review.

## Shared interfaces and invariants

| Boundary | Responsibility |
|---|---|
| `PostgresConsumerStore.startOwner()` | Confirm transition, then restore exact IDs and totals from one read-only snapshot. Hand off `OwnerSnapshot` and a generation-bound writer separately so the writer need not retain startup collections. |
| `SwipeBatchWriter.writeBatch(batchJson)` | The only v3 write and retry path. Use the A2 JSON array unchanged, check the shared fence on the same JDBC transaction, and return new IDs only after commit. A successful duplicate replay returns no new ID. |
| `OwnerSession.requireActive()` | Expose detected fencing to later intake and publication gates. Use the same session across writers and gates. |
| Intake and claim contracts | Order per-resort delivery and preserve exact `eventId`. Reserve all required capacity before mutation. A claim token owns one terminal release. |
| Resort and writer handoff | Immutable requests enter the writer stage. Outcomes carry claim token and attempt identity back to reserved resort completion capacity. Only the serial resort owner mutates standings. |
| Publisher and settlement contracts | Reserve ordered publication independently of JDBC and send ACKs only after durable commit and the required state transition. Protect cumulative ACK gaps per channel generation. |

## Dependency order

| Stage | Depends on | Deliverable and verification gate |
|---|---|---|
| **1. Foundation and PostgreSQL** | Tested A3 SQL schema | Separate Maven module, owner row, generation encoding, fenced batch writer, startup snapshot, and fence latch. Verify Java build, bound calculation, shared-lock concurrency, takeover, stale rejection, restart snapshot isolation, and replay on a disposable PostgreSQL instance. |
| 2. Pools, ordered intake, lifecycle admission | 1 | Three pools and per-resort handoff, global and resort event budgets, reserved completion and publication capacity, bounded holding, and fair drain and wake-up logic. Test saturation, ordering, partial rollback, and lost-wakeup cases. |
| 3. Hybrid write buffer and scheduler | 1 and 2 | One bounded round-robin batch selector for mixed and single-resort modes, configurable writers, size/age reasons, and forced drain. Test fair collection and capacity across in-flight and delayed retries. |
| 4. Leaderboard, deduplication, and publication | 1 and 2 | Install startup totals and exact membership, apply each new contribution once, produce ordered versioned updates, and gate publication on ownership. Test pending duplicates, corrections, publication backpressure, and generation resync with an A3 ingest host. |
| 5. Completion and RabbitMQ ACK coordination | 2 through 4 | Match results to claims and current channel generations. Return capacity after terminal handoff. Test out-of-order commit, contiguous ACK, duplicate outcomes, and channel loss. |
| 6. Retry, DLQ, breaker, recovery, and shutdown | 3 through 5 | Classify failures and resolve uncertain writes, add exponential backoff and durable failure settlement, and drain or safely requeue at deadline. Exercise process and broker failures with a fenced takeover. |
| 7. End-to-end validation | 1 through 6 | Run isolated RabbitMQ, PostgreSQL, ingest, and subscribers before the graded batch, 500K, 1M, and endurance runs. Compare unique committed swipes, versions, queue depth, and latency cohorts with the retained A2 baseline. |

Stage 7 reached local deployment readiness. The [Stage 7 verification](../results/stage7/README.md) covers deterministic, 1K and 10K integration. Formal workload measurements and AWS actions await approval. The [Stage 6 results](../results/consumer-v3/stage6/README.md) retain the retry, shutdown and fencing controls as well as earlier stage follow-up.
