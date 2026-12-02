# Assignment 3 rubric and submission checklist

Based on the supplied Assignment 3 brief. Status reflects local implementation and verification.

| Rubric | Completed | Remaining evidence |
| --- | --- | --- |
| Database implementation, 10 points | PostgreSQL schema and indexes, exact-ID idempotency, atomic totals, prepared SQL, separate read/write pools, Stage 6 backoff, circuit breaker, DLQ, fencing and coordinated shutdown. Fresh initialization, migration, role grants and SQL contract tested. | Measure index write cost, query targets and resource utilization under the approved benchmark workload. |
| Design documentation, 5 points | Draft covers relational choice, schema, indexing, committed stats consistency, backup, scaling and recovery. Configuration and supervised recovery documented. | Lay out the database design within the two-page PDF limit. A backup restore exercise and cloud sizing validation remain unverified. |
| Stats API, Metrics API and results log, 5 points | `/skiers/{id}/stats` and `/metrics` run on both ingest hosts. Eight SQL functions exercised. Client logs and saves response JSON. End-to-end tests include stale stats during a consumer stop and updated stats after recovery. | Include the formal post-load client log screenshot in the final PDF. Verify the four query targets at workload scale. |
| Performance results, 15 points | Five batch profiles, guarded client commands, PostgreSQL, RabbitMQ, host and consumer telemetry are prepared. Local correctness runs reached 1K and 10K. | Run the batch comparisons, 500K baseline, 1M stress and endurance only after approval. Choose a batch configuration, calculate throughput and p50/p95/p99, and prepare the graphs and bottleneck analysis. |
| AI Usage reflection, 5 points | Historical decisions, fixes, rejected proposals and actual evidence are recorded. | Review the reflection before submission. A transcript or share URL is recommended, subject to the user's choice. |

The required durability and write-behind design has implementation and local tests. Load-client pacing, the queue guard, ingest channel-pool bounds, and broker queue overflow rejection provide load controls. A separate HTTP ingress rate limiter and an analytics cache were not added. Formal evidence should describe these choices. Skier stats below 200 ms, top 100 below 100 ms, visited resorts below 50 ms, and active skiers below 500 ms remain performance targets.

## Deliverables

- **Repository prepared.** `database/`, `consumer-v3/`, `monitoring/`, and `load-tests/` contain the schema, implementation, setup, collection scripts and configs. Preserve A3 results under a separate run directory. [Database](../../database/README.md) · [Runtime](../../consumer-v3/README.md) · [Monitoring](../../monitoring/README.md) · [Load profiles](../../load-tests/README.md)
- **Database design draft prepared.** Include it in the final PDF and verify the two-page maximum. [Design draft](../../architecture/A3_DATABASE_DESIGN.md)
- **Performance report outline prepared.** Add formal results, latency distributions, queue and database charts, system utilization, and the Metrics API screenshot. [Report outline](PERFORMANCE_REPORT_DRAFT.md)
- **Configuration prepared.** Include the actual benchmark configuration, not just defaults, in the final PDF or its evidence references. [Deployment configuration and cost](../../deployment/A3_AWS_PLAN.md)
- **Reflection updated.** Include `AI_USAGE.md` in the repository or append it to the design document as directed by the assignment. [AI Usage](../../AI_USAGE.md)
- **Canvas PDF pending.** Combine repository references, design, performance, and configuration evidence after formal results exist. No submission has been made.
