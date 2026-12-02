# SkiTrak PostgreSQL

## Local setup

From the repository root, create a local password file on first use. The file is ignored by Git.

```sh
(umask 077; set -C; printf 'POSTGRES_PASSWORD=%s\n' "$(openssl rand -hex 24)" > database/.env)
```

Start PostgreSQL 17 with Docker Compose. The port binds to localhost and the named volume keeps data across restarts. Set `POSTGRES_PORT` in `database/.env` to use a different host port.

```sh
docker compose --env-file database/.env -p assignment3 -f database/compose.yaml up -d --wait
```

| Local connection setting | Value |
|---|---|
| JDBC URL | `jdbc:postgresql://127.0.0.1:5433/skitrak` |
| User | `skitrak` |
| Password | `POSTGRES_PASSWORD` in `database/.env` |
| SQL schema | `skitrak` |

The container applies [`setup.sql`](setup.sql) on first initialization. To apply the schema to an existing PostgreSQL database with `psql`, run `psql -X -f database/setup.sql` with the destination supplied via standard `PG*` connection settings. The setup is transactional and can be reapplied to the same schema. Apply later structural changes through migrations.

Run the smoke test against the local container from the repository root. Its fixture runs in a transaction and rolls back.

```sh
docker compose --env-file database/.env -p assignment3 -f database/compose.yaml \
  exec -T postgres psql -X -U skitrak -d skitrak < database/smoke-test.sql
```

## Consumer write contract

Consumer v3 uses the [generation-bound JDBC writer](../consumer-v3/README.md). Its transaction holds `FOR SHARE` on the [singleton owner row](sql/consumer-owner.sql) through the `record_swipes` call and commit. The direct SQL call below describes the function contract used by the isolated database tests.

Stage 6 uses a separate [singleton recovery probe row](sql/consumer-recovery-probe.sql). Apply that migration before using the hardened Consumer v3 against an existing database. The consumer role needs `SELECT` and `UPDATE` access on the probe table. The probe uses the same writer pool, function, and `FOR SHARE` fence as the real writer. A five-second server-side statement timeout bounds its SQL and the exact presence lookup. JDBC checkout and socket timeouts still come from the configured data source. The probe writes no swipe events or aggregate totals.

Call `SELECT * FROM skitrak.record_swipes(CAST(? AS jsonb))` with a JSON array of the A2 swipe messages. Keep the exact field names and JSON types below. `event_id` is unique. The function returns the IDs inserted by the current call. Replays keep the stored payload and leave the totals unchanged. If an ID repeats in one batch, the first entry supplies its payload.

| A2 JSON field | A2 JSON value | PostgreSQL column and type |
|---|---|---|
| `eventId` | UUID string | `event_id` (`text`, preserves the published string) |
| `resortID` | String | `resort_id` (`text`) |
| `dayID` | String | `day_id` (`text`) |
| `skierID` | String | `skier_id` (`text`) |
| `liftID` | String | `lift_id` (`integer`) |
| `vertical` | Integer | `vertical` (`integer`) |
| `time` | Integer | `ride_time` (`integer`) |
| `timestamp` | ISO 8601 string | `event_time` (`timestamptz`) |
| `serverId` | String | `server_id` (`text`) |

The writer validates every array element before deduplication. It checks required keys, JSON types, UUID format, the A2 ID and ride ranges, and valid timestamps with an explicit UTC offset. A wire validation error reports the field and its one-based array position with SQLSTATE `22023`. PostgreSQL rejects malformed JSON before it reaches the function. The A2 producer supplies the exact lift-to-vertical mapping, and the writer checks the vertical range of 60–400 ft.

The function inserts the raw events and groups the newly inserted rows by resort, day, and skier before updating the totals. Both changes commit together. The consumer can acknowledge valid messages, including duplicates, after a successful commit. A SQL error rolls the write back. Retry, dead-letter handling, and acknowledgements belong in the consumer.

The A2 server's `timestamp` maps to `event_time` and drives time-window queries. The ride's `time` remains a separate integer. Resort, day, and skier identifiers retain their A2 text values, including leading zeroes. The A2 message omits the URL's season ID, so the persisted leaderboard uses the existing resort/day scope. Separate seasons would need the season ID in the message and the leaderboard key. The A2 SQLite event table lacks the lift and timestamps needed for A3 stats, so this database starts with fresh swipes.

## Read contract and index choices

All functions read committed data when called from an API transaction separate from the writer. A swipe can be absent until its consumer batch commits. The API will need to document that delay. Time ranges include the start and exclude the end. Use `interval '1 second'` or `interval '1 minute'` for swipe rate. The rate function returns buckets that contain swipes.

| Function in `skitrak` | Result and index strategy |
|---|---|
| `skier_stats(skier_id)` | Runs, vertical, and favorite lift per resort/day. The swipe index starting with `skier_id` narrows the favorite-lift calculation. The totals primary key supplies runs and vertical. A tie uses the lower lift ID. |
| `resort_leaderboard(resort_id, day_id, limit)` | The composite ranking index matches both filters and descending vertical. Skier ID breaks ties in A2 order. |
| `visited_resorts(skier_id)` | Resorts and latest activity, newest first. Uses the same skier-first index. |
| `active_skier_count(start, end)` | Exact distinct count. The event-time-first index narrows selective windows and supplies skier IDs. |
| `swipe_rate(start, end, bucket)` | Swipe counts by second or minute. |
| `top_skiers(start, end, limit)` | Skiers ranked by total vertical across resorts. |
| `top_resorts(start, end, limit)` | Resorts ranked by swipe count. |
| `skier_participation(start, end)` | Distinct skiers and swipe counts per resort and UTC calendar date. |

The swipe indexes add work to every insert. The ranking index adds work when a skier's total changes. The batch write updates each affected totals row once. A wide time window may favor a sequential scan. Measure the plans and write overhead at the assignment's actual data volume before adding more indexes or cached summaries.

## Isolated database validation

Run the [database test suite](tests/README.md) from the repository root with Python 3.9 or later and a running Docker engine.

```sh
python3 database/tests/run-swipe-contract.py --all
```

The suite starts its own network-isolated PostgreSQL container and writes a new run directory under `results/database-validation/`. [Database validation report](../results/database-validation/DATABASE_VALIDATION_REPORT.md)
