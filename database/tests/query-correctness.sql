\set ON_ERROR_STOP on
BEGIN;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL skitrak.query_fixture TO :'synthetic_swipes';

DO $$
DECLARE
    inserted bigint;
BEGIN
    SELECT count(*) INTO inserted FROM skitrak.record_swipes(current_setting('skitrak.query_fixture')::jsonb);
    IF inserted <> 10 OR (SELECT count(*) FROM skitrak.swipe_events) <> 10 THEN
        RAISE EXCEPTION 'Expected 10 unique fixture events, got % inserts and % raw rows',
            inserted, (SELECT count(*) FROM skitrak.swipe_events);
    END IF;
END;
$$;

CREATE TEMP TABLE query_results (
    id bigint GENERATED ALWAYS AS IDENTITY,
    function_name text NOT NULL,
    test_case text NOT NULL,
    arguments text NOT NULL,
    expected jsonb NOT NULL,
    actual jsonb,
    status text NOT NULL
);

-- WITH ORDINALITY preserves the function's returned row order for ranking checks.
CREATE FUNCTION pg_temp.check_query(function_name text, test_case text, arguments text, columns text, expected jsonb)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    actual jsonb;
BEGIN
    EXECUTE format(
        'SELECT coalesce(jsonb_agg(jsonb_build_array(%s) ORDER BY ordinality), ''[]''::jsonb)
           FROM skitrak.%I(%s) WITH ORDINALITY', columns, function_name, arguments
    ) INTO actual;
    INSERT INTO query_results (function_name, test_case, arguments, expected, actual, status)
    VALUES (function_name, test_case, arguments, expected, actual,
            CASE WHEN actual IS NOT DISTINCT FROM expected THEN 'PASS' ELSE 'FAIL' END);
EXCEPTION WHEN OTHERS THEN
    INSERT INTO query_results (function_name, test_case, arguments, expected, actual, status)
    VALUES (function_name, test_case, arguments, expected, jsonb_build_object('error', SQLERRM, 'state', SQLSTATE), 'FAIL');
END;
$$;

DO $skier_tests$
BEGIN
    PERFORM pg_temp.check_query('skier_stats', label, args,
        'resort_id, day_id, total_runs, total_vertical, favorite_lift', expected::jsonb)
    FROM (VALUES
        ('Multiple resorts and days, two lifts tied at two rides', $$'00042'$$,
            '[["1","017",4,482,1],["1","018",1,104,7],["2","017",1,344,3],["2","018",1,104,7]]'),
        ('Three-way favorite lift tie', $$'00073'$$, '[["1","017",3,482,10]]'),
        ('Unknown skier', $$'00999'$$, '[]')
    ) AS cases(label, args, expected);
END;
$skier_tests$;

DO $tests$
BEGIN
    PERFORM pg_temp.check_query('resort_leaderboard', label, args, 'skier_id, total_vertical', expected::jsonb)
    FROM (VALUES
        ('Tied scores sorted by skier ID, limit exceeds size', $$'1','017',100$$, '[["00042",482],["00073",482]]'),
        ('Limit of one cuts through tie', $$'1','017',1$$, '[["00042",482]]'),
        ('Same resort, other day', $$'1','018',100$$, '[["00042",104]]'),
        ('Same day, other resort', $$'2','017',100$$, '[["00042",344]]'),
        ('Empty partition', $$'3','017',100$$, '[]'),
        ('Zero limit on a populated partition', $$'1','017',0$$, '[]')
    ) AS cases(label, args, expected);

    PERFORM pg_temp.check_query('visited_resorts', label, args, 'resort_id, last_activity', expected::jsonb)
    FROM (VALUES
        ('Latest activity per resort, newest first', $$'00042'$$,
            '[["1","2099-01-18T09:00:05+00:00"],["2","2099-01-18T00:00:00+00:00"]]'),
        ('Repeated visits collapsed to one resort', $$'00073'$$, '[["1","2099-01-17T09:01:06+00:00"]]'),
        ('Unknown skier', $$'00999'$$, '[]')
    ) AS cases(label, args, expected);

    PERFORM pg_temp.check_query('active_skier_count', label, args, 'active_skier_count', expected::jsonb)
    FROM (VALUES
        ('Distinct across resorts and days', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z'$$, '[[2]]'),
        ('Includes swipe exactly at start', $$'2099-01-17T09:01:00Z','2099-01-17T09:01:00.1Z'$$, '[[1]]'),
        ('Excludes swipe exactly at end', $$'2099-01-17T09:01:05Z','2099-01-17T09:01:06Z'$$, '[[0]]'),
        ('Equal start and end on a swipe', $$'2099-01-17T09:01:00Z','2099-01-17T09:01:00Z'$$, '[[0]]'),
        ('Empty date range', $$'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z'$$, '[[0]]')
    ) AS cases(label, args, expected);

    PERFORM pg_temp.check_query('swipe_rate', label, args, 'bucket_start, swipe_count', expected::jsonb)
    FROM (VALUES
        ('Minute buckets across UTC dates', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z','1 minute'$$,
            '[["2099-01-17T09:00:00+00:00",5],["2099-01-17T09:01:00+00:00",3],["2099-01-18T00:00:00+00:00",1],["2099-01-18T09:00:00+00:00",1]]'),
        ('Second bucket combines UTC and offset swipes, excludes end',
            $$'2099-01-17T09:00:05Z','2099-01-17T09:00:20Z','1 second'$$, '[["2099-01-17T09:00:05+00:00",2]]'),
        ('Partial minute only counts swipes inside the window',
            $$'2099-01-17T09:00:20Z','2099-01-17T09:01:00Z','1 minute'$$, '[["2099-01-17T09:00:00+00:00",3]]'),
        ('Empty date range', $$'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z','1 second'$$, '[]')
    ) AS cases(label, args, expected);

    PERFORM pg_temp.check_query('top_skiers', label, args, 'skier_id, total_vertical', expected::jsonb)
    FROM (VALUES
        ('Vertical across resorts and days', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',100$$,
            '[["00042",1034],["00073",482]]'),
        ('Tie after excluding end-boundary swipe', $$'2099-01-17T09:00:05Z','2099-01-17T09:01:40Z',100$$,
            '[["00042",482],["00073",482]]'),
        ('Limit of one cuts through tie', $$'2099-01-17T09:00:05Z','2099-01-17T09:01:40Z',1$$, '[["00042",482]]'),
        ('Empty date range', $$'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z',100$$, '[]'),
        ('Zero limit on a populated window', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',0$$, '[]')
    ) AS cases(label, args, expected);

    PERFORM pg_temp.check_query('top_resorts', label, args, 'resort_id, swipe_count', expected::jsonb)
    FROM (VALUES
        ('Swipe count across days', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',100$$, '[["1",8],["2",2]]'),
        ('Tied counts sorted by resort ID', $$'2099-01-17T09:01:06Z','2099-01-17T09:01:41Z',100$$, '[["1",1],["2",1]]'),
        ('Limit of one cuts through tie', $$'2099-01-17T09:01:06Z','2099-01-17T09:01:41Z',1$$, '[["1",1]]'),
        ('Includes start and excludes end', $$'2099-01-17T09:01:06Z','2099-01-17T09:01:40Z',100$$, '[["1",1]]'),
        ('Empty date range', $$'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z',100$$, '[]'),
        ('Zero limit on a populated window', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',0$$, '[]')
    ) AS cases(label, args, expected);
END;
$tests$;

SET LOCAL TIME ZONE 'America/Los_Angeles';
DO $tests$
BEGIN
    PERFORM pg_temp.check_query('skier_participation', label, args,
        'activity_date, resort_id, unique_skiers, swipe_count', expected::jsonb)
    FROM (VALUES
        ('Per-day UTC groups under a Pacific session timezone', $$'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z'$$,
            '[["2099-01-17","1",2,7],["2099-01-17","2",1,1],["2099-01-18","1",1,1],["2099-01-18","2",1,1]]'),
        ('Midnight swipe belongs to new UTC date', $$'2099-01-18T00:00:00Z','2099-01-18T09:00:05Z'$$,
            '[["2099-01-18","2",1,1]]'),
        ('Midnight swipe excluded by previous window', $$'2099-01-17T23:59:59Z','2099-01-18T00:00:00Z'$$, '[]'),
        ('Empty date range', $$'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z'$$, '[]')
    ) AS cases(label, args, expected);
END;
$tests$;

SELECT row_to_json(report) FROM (
    SELECT function_name, test_case, arguments, expected, actual, status FROM query_results ORDER BY id
) AS report;
ROLLBACK;
