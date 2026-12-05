# Assignment 3 submission checklist

## Canvas upload

- [ ] Upload the [combined Canvas PDF](../../../output/pdf/CS6650_Assignment_3_AWS.pdf). It contains the two-page design, primary AWS report and labeled local appendix.
- [x] The [two-page database design](../../../output/pdf/A3_Database_Design.pdf), [AWS report](../../../output/pdf/A3_AWS_Performance_Report.pdf) and original [local submission](../../../output/pdf/CS6650_Assignment_3.pdf) are also available separately.
- [ ] Confirm the grader can open the [GitHub repository](https://github.com/LinCai-prog/CS6650-Assignment3). The original PDF already links to the repository. The combined PDF includes a compact AWS evidence attachment.

## Rubric check

| Area | Evidence |
| --- | --- |
| Database implementation (10) | PostgreSQL schema, composite indexes, idempotent atomic upserts, bounded retry, write-behind, circuit breaker, and recovery. See the saved [database validation](../../database-validation/DATABASE_VALIDATION_REPORT.md). |
| Database design (5) | Two-page design includes storage choice, schema, indexing, committed Stats consistency, scale, backup, and recovery. |
| Stats and Metrics APIs (5) | PASS. Both targets served client POSTs. Stats, Metrics, WebSocket live update and reconnect, 1K persistence, replay, top tens and drainage all passed. [ALB validation](alb-validation/result.json) · [Stage 7](../../stage7/runs/20261201T202526Z-17b149/deterministic/live-and-recovery.json) |
| Performance (15) | The instructor requires the 500K baseline, 1M stress, and 30-minute endurance on AWS. The comparative tuning and resource evidence appears in the AWS report. [Local checklist](../../local-benchmarks/20261201-local/SUBMISSION_CHECKLIST.md) |
| Reproduction | [Batch profiles](profiles.json), [guard](load-test-guard.json), [consumer/thread pool and breaker](processing-runtime.log), [PostgreSQL configuration](postgres-effective-settings.log) and [load/client configuration](initial-benchmark-plan.txt). |
| Build and regression evidence | [Deployed JDK 11 build](../../aws-deployment/20261204T224450Z/jdk11-build.log), [local JDK 11 verification](../../local-benchmarks/20261201-local/jdk11-verify-with-agent.log) and [queue guard regression](guard-candidate-final.log). Integration profiles documented as skipped in the local reactor log have separate stage evidence. |
| AI usage (5) | [Reflection](../../../AI_USAGE.md) and [transcript](../../../transcripts/README.md). |

## AWS evidence

- Baseline **FAIL**. [Result](baseline/result.json)
- Stress **FAIL**. [Result](stress/result.json)
- Rate-Check **PASS**. [Result](rate-check/result.json)
- Endurance **PASS**. [Result](endurance/result.json)
- Stress-Retry **FAIL**. [Result](stress-retry/result.json)
- Stress-Retry-2 **PASS**. [Result](stress-retry-2/result.json)
- Baseline-Retry **PASS**. [Result](baseline-retry/result.json)
- Five AWS tuning profiles **RECORDED**. [AWS comparison and selection](aws-batch-choice.json)
- Original deployment settings after tuning **RESTORED**. [Verification](tuning-operations/restored.json)
- AWS post-drain timings [baseline-retry](baseline-retry/queries/summary.json) · [stress-retry-2](stress-retry-2/queries/summary.json) · [endurance](endurance/queries/summary.json).
- AWS Metrics API screenshots [baseline-retry](baseline-retry/metrics-api-log.png) · [stress-retry-2](stress-retry-2/metrics-api-log.png) · [endurance](endurance/metrics-api-log.png).
- Review the [full-window active-skier target miss and query plans](QUERY_SCALABILITY.md) and the [monitoring limitations](MONITORING_RELIABILITY.md).
- T3 CloudWatch credit measurements **RECORDED**. [Credit summary](cloudwatch/credit-summary.md)
- [Final integrity, backlog, guard and restoration assertions](final-assertions.json)
- [Raw AWS evidence index](README.md) · [AWS benchmark settings](initial-benchmark-plan.txt) · [Compact evidence archive](AWS_Grader_Evidence.zip)

The AWS and local tuning results use the same five pacing profiles and remain separately labeled. [Tuning protocol](TUNING_METHODOLOGY.md)
