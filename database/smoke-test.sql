\set ON_ERROR_STOP on

BEGIN;

DO $smoke$
DECLARE
    events constant jsonb := '[
        {"eventId":"7b4a9ad7-da74-44a5-8962-111111111111","resortID":"1","dayID":"017","skierID":"990001","liftID":"2","vertical":74,"time":19,"timestamp":"2200-01-01T12:00:00Z","serverId":"smoke"},
        {"eventId":"7b4a9ad7-da74-44a5-8962-222222222222","resortID":"1","dayID":"017","skierID":"990001","liftID":"2","vertical":74,"time":20,"timestamp":"2200-01-01T12:00:01Z","serverId":"smoke"},
        {"eventId":"7b4a9ad7-da74-44a5-8962-333333333333","resortID":"1","dayID":"017","skierID":"990001","liftID":"1","vertical":167,"time":21,"timestamp":"2200-01-01T12:00:01.5Z","serverId":"smoke"},
        {"eventId":"7b4a9ad7-da74-44a5-8962-444444444444","resortID":"2","dayID":"017","skierID":"990001","liftID":"3","vertical":344,"time":22,"timestamp":"2200-01-01T12:01:00Z","serverId":"smoke"},
        {"eventId":"7b4a9ad7-da74-44a5-8962-555555555555","resortID":"1","dayID":"017","skierID":"990002","liftID":"22","vertical":315,"time":23,"timestamp":"2200-01-01T12:01:05Z","serverId":"smoke"}
    ]'::jsonb;
    start_time constant timestamptz := '2200-01-01T12:00:00Z';
    end_time constant timestamptz := '2200-01-01T12:02:00Z';
    inserted_count bigint;
    stats record;
    increments jsonb;
BEGIN
    SELECT count(*) INTO inserted_count
    FROM skitrak.record_swipes(events || jsonb_build_array(events->0 || '{"liftID":"24","vertical":200}'::jsonb));
    IF inserted_count <> 5 THEN
        RAISE EXCEPTION 'Expected five new events, got %', inserted_count;
    END IF;
    IF EXISTS (SELECT 1 FROM skitrak.record_swipes(events))
        OR EXISTS (SELECT 1 FROM skitrak.record_swipes('[]')) THEN
        RAISE EXCEPTION 'Replay or empty batch returned new events';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM skitrak.swipe_events
        WHERE event_id = events->0->>'eventId' AND ride_time = 19 AND vertical = 74
          AND resort_id = '1' AND day_id = '017' AND skier_id = '990001' AND lift_id = 2
          AND event_time = start_time AND server_id = 'smoke'
    ) THEN
        RAISE EXCEPTION 'Raw swipe fields or first occurrence were not preserved';
    END IF;

    SELECT * INTO STRICT stats FROM skitrak.skier_stats('990001')
    WHERE resort_id = '1' AND day_id = '017';
    IF (stats.total_runs, stats.total_vertical, stats.favorite_lift) IS DISTINCT FROM (3, 315, 2) THEN
        RAISE EXCEPTION 'Incorrect skier stats: %', stats;
    END IF;
    IF (SELECT skier_id FROM skitrak.resort_leaderboard('1', '017', 1)) IS DISTINCT FROM '990001' THEN
        RAISE EXCEPTION 'Leaderboard order, tie break or limit failed';
    END IF;
    IF (SELECT last_activity FROM skitrak.visited_resorts('990001') WHERE resort_id = '1')
            IS DISTINCT FROM (start_time + interval '1.5 seconds') THEN
        RAISE EXCEPTION 'Incorrect last activity';
    END IF;
    IF skitrak.active_skier_count(start_time, end_time) <> 2
        OR skitrak.active_skier_count(start_time, start_time + interval '1 second') <> 1
        OR skitrak.active_skier_count(end_time, end_time) <> 0 THEN
        RAISE EXCEPTION 'Distinct count or window boundaries failed';
    END IF;

    IF (SELECT swipe_count FROM skitrak.swipe_rate(start_time, end_time, interval '1 minute')
        WHERE bucket_start = start_time) IS DISTINCT FROM 3
        OR (SELECT swipe_count FROM skitrak.swipe_rate(start_time, end_time, interval '1 second')
            WHERE bucket_start = start_time + interval '1 second') IS DISTINCT FROM 2 THEN
        RAISE EXCEPTION 'Incorrect per-minute or per-second counts';
    END IF;
    IF (SELECT total_vertical FROM skitrak.top_skiers(start_time, end_time, 1) WHERE skier_id = '990001')
            IS DISTINCT FROM 659
        OR (SELECT swipe_count FROM skitrak.top_resorts(start_time, end_time, 1) WHERE resort_id = '1')
            IS DISTINCT FROM 4 THEN
        RAISE EXCEPTION 'Incorrect top skier or resort';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM skitrak.skier_participation(start_time, end_time)
        WHERE activity_date = date '2200-01-01' AND resort_id = '1'
          AND unique_skiers = 2 AND swipe_count = 4
    ) THEN
        RAISE EXCEPTION 'Incorrect participation summary';
    END IF;

    increments := jsonb_build_array(events->0 ||
        '{"eventId":"7b4a9ad7-da74-44a5-8962-666666666666","liftID":"1","vertical":167}'::jsonb);
    PERFORM skitrak.record_swipes(increments);
    PERFORM skitrak.record_swipes(increments);
    SELECT * INTO STRICT stats FROM skitrak.skier_stats('990001')
    WHERE resort_id = '1' AND day_id = '017';
    IF (stats.total_runs, stats.total_vertical, stats.favorite_lift) IS DISTINCT FROM (4, 482, 1) THEN
        RAISE EXCEPTION 'Increment, replay, or favorite lift tie break failed: %', stats;
    END IF;

    BEGIN
        PERFORM skitrak.record_swipes(jsonb_build_array(
            events->0 || '{"eventId":"7b4a9ad7-da74-44a5-8962-777777777777"}'::jsonb,
            events->0 || '{"eventId":"7b4a9ad7-da74-44a5-8962-888888888888","vertical":-1}'::jsonb
        ));
        RAISE EXCEPTION 'Invalid batch unexpectedly succeeded';
    EXCEPTION WHEN invalid_parameter_value THEN
        IF EXISTS (
            SELECT 1 FROM skitrak.swipe_events
            WHERE event_id IN ('7b4a9ad7-da74-44a5-8962-777777777777', '7b4a9ad7-da74-44a5-8962-888888888888')
        ) THEN
            RAISE EXCEPTION 'Invalid batch was partially persisted';
        END IF;
    END;

    RAISE NOTICE 'PostgreSQL write and query smoke tests passed';
END;
$smoke$;

ROLLBACK;
