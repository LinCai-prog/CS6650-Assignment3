-- Accepts a JSON array of A2 swipe messages and returns newly stored event IDs.
CREATE OR REPLACE FUNCTION skitrak.record_swipes(p_events jsonb)
RETURNS SETOF text
LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    invalid_position bigint;
    invalid_field text;
BEGIN
    IF jsonb_typeof(p_events) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'Expected a JSON array of A2 swipe messages' USING ERRCODE = '22023';
    END IF;

    -- jsonb_to_record coerces JSON types and fills missing keys with NULL.
    -- Validate every element, including duplicates, before any write or deduplication.
    SELECT item.position, validation.field
    INTO invalid_position, invalid_field
    FROM jsonb_array_elements(p_events) WITH ORDINALITY AS item(payload, position)
    CROSS JOIN LATERAL (VALUES (CASE
        WHEN jsonb_typeof(item.payload) IS DISTINCT FROM 'object' THEN 'message object'
        WHEN jsonb_typeof(item.payload->'eventId') IS DISTINCT FROM 'string'
            OR item.payload->>'eventId' !~* '^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$' THEN 'eventId'
        WHEN jsonb_typeof(item.payload->'resortID') IS DISTINCT FROM 'string'
            OR item.payload->>'resortID' !~ '^([1-9]|10)$' THEN 'resortID'
        WHEN jsonb_typeof(item.payload->'dayID') IS DISTINCT FROM 'string'
            OR item.payload->>'dayID' !~ '^[0-9]*[1-9][0-9]*$'
            OR NOT pg_input_is_valid(item.payload->>'dayID', 'integer') THEN 'dayID'
        WHEN jsonb_typeof(item.payload->'skierID') IS DISTINCT FROM 'string'
            OR item.payload->>'skierID' !~ '^[0-9]*[1-9][0-9]*$'
            OR NOT pg_input_is_valid(item.payload->>'skierID', 'integer') THEN 'skierID'
        WHEN jsonb_typeof(item.payload->'liftID') IS DISTINCT FROM 'string'
            OR item.payload->>'liftID' !~ '^([1-9]|[1-3][0-9]|40)$' THEN 'liftID'
        WHEN jsonb_typeof(item.payload->'vertical') IS DISTINCT FROM 'number'
            OR item.payload->>'vertical' !~ '^[0-9]+$'
            OR (item.payload->'vertical') NOT BETWEEN '60'::jsonb AND '400'::jsonb THEN 'vertical'
        WHEN jsonb_typeof(item.payload->'time') IS DISTINCT FROM 'number'
            OR item.payload->>'time' !~ '^[0-9]+$'
            OR (item.payload->'time') NOT BETWEEN '1'::jsonb AND '360'::jsonb THEN 'time'
        WHEN jsonb_typeof(item.payload->'timestamp') IS DISTINCT FROM 'string'
            OR item.payload->>'timestamp' !~
                '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$'
            OR NOT pg_input_is_valid(item.payload->>'timestamp', 'timestamp with time zone') THEN 'timestamp'
        WHEN jsonb_typeof(item.payload->'serverId') IS DISTINCT FROM 'string'
            OR item.payload->>'serverId' !~ '[^[:space:]]' THEN 'serverId'
    END)) AS validation(field)
    WHERE validation.field IS NOT NULL
    ORDER BY item.position
    LIMIT 1;

    IF FOUND THEN
        RAISE EXCEPTION 'Invalid or missing % in A2 swipe at array position %', invalid_field, invalid_position
            USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    WITH batch AS (
        SELECT DISTINCT ON (event."eventId")
            event."eventId" AS event_id,
            event."resortID" AS resort_id,
            event."dayID" AS day_id,
            event."skierID" AS skier_id,
            event."liftID" AS lift_id,
            event.vertical,
            event.time AS ride_time,
            event.timestamp AS event_time,
            event."serverId" AS server_id
        FROM jsonb_array_elements(p_events) WITH ORDINALITY AS item(payload, position)
        CROSS JOIN LATERAL jsonb_to_record(item.payload) AS event(
            "eventId" text, "resortID" text, "dayID" text, "skierID" text,
            "liftID" integer, vertical integer, time integer, timestamp timestamptz,
            "serverId" text
        )
        ORDER BY event."eventId", item.position
    ), inserted AS (
        INSERT INTO skitrak.swipe_events (
            event_id, resort_id, day_id, skier_id, lift_id, vertical, ride_time, event_time, server_id
        )
        SELECT event_id, resort_id, day_id, skier_id, lift_id, vertical, ride_time, event_time, server_id
        FROM batch
        ORDER BY event_id COLLATE "C"
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id, resort_id, day_id, skier_id, vertical
    ), updated_totals AS (
        INSERT INTO skitrak.skier_daily_totals AS totals (
            resort_id, day_id, skier_id, run_count, total_vertical
        )
        SELECT resort_id, day_id, skier_id, count(*), sum(vertical)
        FROM inserted
        GROUP BY resort_id, day_id, skier_id
        ORDER BY resort_id, day_id, skier_id
        ON CONFLICT (resort_id, day_id, skier_id) DO UPDATE
        SET run_count = totals.run_count + EXCLUDED.run_count,
            total_vertical = totals.total_vertical + EXCLUDED.total_vertical
    )
    SELECT inserted.event_id FROM inserted;
END;
$$;
