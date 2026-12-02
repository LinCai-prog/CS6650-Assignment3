# Assignment 3 submission checklist

## Rubric

| Area | Evidence |
| --- | --- |
| Database implementation · 10 points | PostgreSQL schema, exact event ID key and atomic totals, composite indexes, prepared reads and writes, pool isolation, bounded backoff, circuit breaker, DLQ, and ownership recovery. See the database design, database validation suite, and Stage 6 and 7 test records. |
| Design documentation · 5 points | The design PDF fits the two-page limit and explains relational choice, schema, index access paths, write cost, committed Stats API consistency, and scaling, backup and recovery. |
| Stats API, Metrics API and results log · 5 points | Prepared evidence includes all eight queries, measured warm read latencies, the client-side HTTP 200 screenshots and complete Metrics API JSON in each workload directory. |
| Performance · 15 points | Use the local performance report, five batch choices, 500K baseline, 1M stress, endurance run and degradation plot. Retain atomic integrity, drainage, resolved queue state, PostgreSQL, CPU, memory, I/O, Hikari and ACK evidence. |
| AI usage · 5 points | AI_USAGE.md includes the accepted and corrected decisions and actual supporting outcomes. The transcript/share link is recommended; share only after reviewing it. |

## Canvas and repository

- [x] Prepare the assembled PDF, two-page design, performance report and Metrics API screenshots.
- [x] Complete all five local batch comparisons, the 500K baseline, 1M stress and 30-minute endurance. All four core targets passed in warm post-drain tests.
- [x] Save actual logs, query plans, graphs, matched payloads, configurations and failed attempts. The JDK 11 verification rerun and original A2 comparison passed.
- [ ] Review and upload the assembled PDF to Canvas. The supplied deadline is December 4 at 5 PM Pacific.
- [ ] Make sure the submitted repository URL points to Assignment 3 and includes `database/`, `consumer-v3/`, `monitoring/` and `load-tests/`, along with configs and evidence references. Use the [Assignment 3 repository](https://github.com/LinCai-prog/CS6650-Assignment3).
- [ ] Include the report and configuration evidence. Preserve the raw logs and CSV archives, including failed attempts. Check the repository host's file-size limit if including raw artifacts rather than publishing an approved evidence archive.
- [ ] Include `AI_USAGE.md`. Review the reflection and any optional transcript link.
- [x] Read the A3 handout for cloud requirements. It does not specify AWS-based performance tests. The A2 cloud benchmarks remain separate. The supplied A3 text calls for preserving the existing leaderboard.

## Scope and limitations

The benchmark uses a single local machine and a uniform synthetic workload. The highest demonstrated local rate is bounded by the test plan. A laptop and Docker Desktop share hardware and storage and do not reproduce cloud latency or independent service hosts. The PostgreSQL resource and latency series represent this environment.

Batched write and read metrics include the deployed indexes. No paired no-index write scenario, production deployment, replica benchmark, or backup restore was measured. The load client and queue guard pace experiments. The deployed system uses bounded capacity and broker overflow rejection. There is no separate application-level per-tenant HTTP rate limiter, analytics cache, or materialized view.

## References

[Canvas PDF](../../../output/pdf/CS6650_Assignment_3.pdf) · [Performance report](PERFORMANCE_REPORT.md) · [Evidence index](README.md) · [Methodology](methodology.md) · [Database validation](../../database-validation/DATABASE_VALIDATION_REPORT.md) · [Recovery tests](../../consumer-v3/stage6/README.md) · [Stage 7 integration](../../stage7/README.md) · [AI usage](../../../AI_USAGE.md)
