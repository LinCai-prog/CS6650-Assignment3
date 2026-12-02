\set ON_ERROR_STOP on
SET TIME ZONE 'UTC';
SET skitrak.plan_lifts TO :'lift_verticals';

-- Synthetic scale workload for read plans. Seed the production tables directly
-- so the measured commands isolate SQL reads and do not benchmark the writer.
BEGIN;
WITH generated AS (
    SELECT n,
           1 + (hashint4(n + 500000)::bigint & 2147483647) % 10 AS resort_id,
           CASE WHEN n <= 400000 THEN 17 ELSE 18 + (n - 400001) / 25000 END AS day_id,
           1 + (hashint4(n + 1000000)::bigint & 2147483647) % 100000 AS skier_id,
           (1 + (hashint4(n + 1500000)::bigint & 2147483647) % 40)::int AS lift_id,
           (hashint4(n + 2000000)::bigint & 2147483647) % 7200 AS seconds_into_day
    FROM generate_series(1, 500000) AS rows(n)
)
INSERT INTO skitrak.swipe_events (
    event_id, resort_id, day_id, skier_id, lift_id, vertical, ride_time, event_time, server_id
)
SELECT 'c47e3df0-9554-4d7c-973b-' || lpad(n::text, 12, '0'),
       resort_id::text, day_id::text, skier_id::text, lift_id,
       (current_setting('skitrak.plan_lifts')::jsonb->>lift_id::text)::int,
       (1 + seconds_into_day % 360)::int,
       TIMESTAMPTZ '2099-01-17 09:00:00+00' + (day_id - 17) * INTERVAL '1 day'
           + seconds_into_day * INTERVAL '1 second',
       'synthetic-a3-plan-workload'
FROM generated;

INSERT INTO skitrak.skier_daily_totals (resort_id, day_id, skier_id, run_count, total_vertical)
SELECT resort_id, day_id, skier_id, count(*), sum(vertical)
FROM skitrak.swipe_events
GROUP BY resort_id, day_id, skier_id;
COMMIT;

ANALYZE skitrak.swipe_events;
ANALYZE skitrak.skier_daily_totals;

\echo PostgreSQL and plan configuration
SELECT format('PostgreSQL %s, work_mem=%s, shared_buffers=%s, max_parallel_workers_per_gather=%s, block_size=%s',
    current_setting('server_version'), current_setting('work_mem'), current_setting('shared_buffers'),
    current_setting('max_parallel_workers_per_gather'), current_setting('block_size'));
SELECT format('Raw swipes: %s, daily totals: %s, distinct skiers: %s, resorts: %s, day IDs: %s',
    count(*), (SELECT count(*) FROM skitrak.skier_daily_totals), count(DISTINCT skier_id),
    count(DISTINCT resort_id), count(DISTINCT day_id))
FROM skitrak.swipe_events;
SELECT format('Busy day: %s swipes, resort 1 leaderboard partition: %s skiers',
    (SELECT count(*) FROM skitrak.swipe_events WHERE day_id = '17'),
    (SELECT count(*) FROM skitrak.skier_daily_totals WHERE resort_id = '1' AND day_id = '17'));

\echo === Skier stats, skier 42 ===
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM skitrak.skier_stats('42');

\echo === Resort leaderboard, resort 1 and day 17, top 100 ===
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM skitrak.resort_leaderboard('1', '17', 100);

\echo === Visited resorts, skier 42 ===
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM skitrak.visited_resorts('42');

\echo === Active skier count, five-minute window, function call ===
EXPLAIN (ANALYZE, BUFFERS) SELECT skitrak.active_skier_count('2099-01-17T09:00:00Z', '2099-01-17T09:05:00Z');

\echo === Active skier count, five-minute window, underlying SELECT ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(DISTINCT skier_id) FROM skitrak.swipe_events
WHERE event_time >= '2099-01-17T09:00:00Z' AND event_time < '2099-01-17T09:05:00Z';

\echo === Active skier count, full busy day, underlying SELECT ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(DISTINCT skier_id) FROM skitrak.swipe_events
WHERE event_time >= '2099-01-17T00:00:00Z' AND event_time < '2099-01-18T00:00:00Z';

\echo === Swipe rate per minute, five-minute window ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM skitrak.swipe_rate('2099-01-17T09:00:00Z', '2099-01-17T09:05:00Z', '1 minute');

\echo === Top skiers, full busy day, top 100 ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM skitrak.top_skiers('2099-01-17T00:00:00Z', '2099-01-18T00:00:00Z', 100);

\echo === Top resorts, full busy day, top 10 ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM skitrak.top_resorts('2099-01-17T00:00:00Z', '2099-01-18T00:00:00Z', 10);

\echo === Skier participation, all five days ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM skitrak.skier_participation('2099-01-17T00:00:00Z', '2099-01-22T00:00:00Z');
