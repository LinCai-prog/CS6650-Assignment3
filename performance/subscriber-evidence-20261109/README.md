# Subscriber evidence: real, swipe-driven leaderboard updates

This is the previously completed controlled validation after the checkpoint rollout, before the current 500K run. It is a separate correctness test, not an additional 500K test or a new run.

- 14 HTTP requests, 13 unique swipe events, 12 top-10 changes.
- Eight actual WebSocket subscribers covered all four ingest hosts through the ALB.
- Every changed version was received and compared against the expected top-10 on all eight subscribers: 96 delivered update frames.
- Lift 6 contributes 397 ft; lift 36 contributes 63 ft in the test fixture. Skier 98999 received 63 + 397 + 397 = 857 ft. At 63 ft the skier stayed below the cutoff, generating no broadcast; at 460 ft the skier entered first place; the next changed total was 857 ft.
- Repeating the same eventId produced no new aggregate or broadcast. A separate restart check confirmed persistent deduplication.
- A fresh subscriber's snapshot matched the latest standings.

`alb-controlled-checks.json` stores the expected standings that were compared successfully to received frames, with version, subscriber count and receiving host coverage. It is a checked result, not an unmodified wire capture. `verify.py` contains the assertions that receive each frame and check `type`, `version`, `top10`, and connection-owning `serverId`. `validation-output.log` and `verification.json` record the successful run. The historical script uses its original day and associated deployment files; it is supplied as evidence of the method, not as a standalone rerun command.

## Recorded changed versions

| Version | Subscribers checked | Leading skier | Leader total vertical (ft) |
|---|---:|---|---:|
| 1 | 8 | 98001 | 397 |
| 2 | 8 | 98001 | 397 |
| 3 | 8 | 98001 | 397 |
| 4 | 8 | 98001 | 397 |
| 5 | 8 | 98001 | 397 |
| 6 | 8 | 98001 | 397 |
| 7 | 8 | 98001 | 397 |
| 8 | 8 | 98001 | 397 |
| 9 | 8 | 98001 | 397 |
| 10 | 8 | 98001 | 397 |
| 11 | 8 | 98999 | 460 |
| 12 | 8 | 98999 | 857 |

For submission, show the validation output and selected JSON standings next to the known swipe sequence. Queue screenshots establish queue behavior; this subscriber validation establishes the swipe-to-standings relationship.
