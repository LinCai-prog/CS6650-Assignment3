\set ON_ERROR_STOP on

BEGIN;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL skitrak.synthetic_swipes TO :'synthetic_swipes';

-- Test jsonb_to_record directly, independently of the SkiTrak writer and tables.
DO $parser$
DECLARE
    sample constant jsonb := current_setting('skitrak.synthetic_swipes')::jsonb->1;
    expected_values constant jsonb := '["8ff00880-e928-4f20-a748-000000000002","1","017","00042",2,74,102,"2099-01-17T09:00:05.5+00:00","synthetic-a3-fixture"]';
    expected_types constant text[] := ARRAY['text', 'text', 'text', 'text', 'integer', 'integer',
                                           'integer', 'timestamp with time zone', 'text'];
    actual_values jsonb;
    actual_types text[];
BEGIN
    SELECT jsonb_build_array(r."eventId", r."resortID", r."dayID", r."skierID", r."liftID",
                             r.vertical, r.time, r.timestamp, r."serverId"),
           ARRAY[pg_typeof(r."eventId")::text, pg_typeof(r."resortID")::text, pg_typeof(r."dayID")::text,
                 pg_typeof(r."skierID")::text, pg_typeof(r."liftID")::text, pg_typeof(r.vertical)::text,
                 pg_typeof(r.time)::text, pg_typeof(r.timestamp)::text, pg_typeof(r."serverId")::text]
    INTO actual_values, actual_types
    FROM jsonb_to_record(sample) AS r("eventId" text, "resortID" text, "dayID" text, "skierID" text,
                                     "liftID" integer, vertical integer, time integer,
                                     timestamp timestamptz, "serverId" text);

    IF actual_values IS DISTINCT FROM expected_values OR actual_types IS DISTINCT FROM expected_types THEN
        RAISE EXCEPTION 'Parser expected % (%), got % (%)', expected_values, expected_types, actual_values, actual_types;
    END IF;

    SELECT jsonb_build_array(r.vertical, r."serverId") INTO actual_values
    FROM jsonb_to_record('{"vertical":"74"}') AS r(vertical integer, "serverId" text);
    IF actual_values IS DISTINCT FROM '[74,null]'::jsonb THEN
        RAISE EXCEPTION 'Parser coercion expected [74,null], got %', actual_values;
    END IF;
    RAISE NOTICE 'Independent parser: all nine expected values and types matched; a missing field became NULL';
END;
$parser$;

-- This assertion is shared with later connections to the disposable test database.
CREATE FUNCTION public.assert_synthetic_totals() RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    expected constant jsonb := '[
        ["1","017","00042",4,482], ["1","017","00073",1,200],
        ["1","018","00042",1,104], ["2","017","00042",1,344]
    ]';
    actual jsonb;
BEGIN
    SELECT jsonb_agg(jsonb_build_array(resort_id, day_id, skier_id, run_count, total_vertical)
                     ORDER BY resort_id, day_id, skier_id) INTO actual
    FROM skitrak.skier_daily_totals WHERE skier_id IN ('00042', '00073');
    IF actual IS DISTINCT FROM expected THEN
        RAISE EXCEPTION 'Totals expected %, got %', expected, actual;
    END IF;
END;
$$;

SAVEPOINT full_fixture;
DO $full_fixture$
DECLARE
    inserted bigint;
    raw_count bigint;
BEGIN
    SELECT count(*) INTO inserted
    FROM skitrak.record_swipes(current_setting('skitrak.synthetic_swipes')::jsonb);
    SELECT count(*) INTO raw_count FROM skitrak.swipe_events;
    IF (inserted, raw_count) IS DISTINCT FROM (7, 7) THEN
        RAISE EXCEPTION 'Full fixture: expected 7 inserted and 7 stored, got % and %', inserted, raw_count;
    END IF;
    PERFORM public.assert_synthetic_totals();
    RAISE NOTICE 'Full fixture: expected 7 inserted and 7 stored, actual 7 and 7; all totals matched';
END;
$full_fixture$;
ROLLBACK TO SAVEPOINT full_fixture;

DO $first_batch$
DECLARE
    fixture constant jsonb := current_setting('skitrak.synthetic_swipes')::jsonb;
    inserted bigint;
    first_total jsonb;
BEGIN
    SELECT count(*) INTO inserted FROM skitrak.record_swipes(jsonb_build_array(
        fixture->0, fixture->7, fixture->1, fixture->2, fixture->3));
    IF inserted <> 4 THEN
        RAISE EXCEPTION 'Same-batch duplicate: expected 4 inserts, got %', inserted;
    END IF;
    SELECT jsonb_build_array(run_count, total_vertical) INTO first_total
    FROM skitrak.skier_daily_totals WHERE (resort_id, day_id, skier_id) = ('1', '017', '00042');
    IF first_total IS DISTINCT FROM '[4,482]'::jsonb THEN
        RAISE EXCEPTION 'Same-batch totals: expected [4,482], got %', first_total;
    END IF;
END;
$first_batch$;
COMMIT;

BEGIN;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL skitrak.synthetic_swipes TO :'synthetic_swipes';

DO $batches$
DECLARE
    fixture constant jsonb := current_setting('skitrak.synthetic_swipes')::jsonb;
    inserted bigint;
    expected_raw jsonb;
    actual_raw jsonb;
    actual_buckets jsonb;
    first_total jsonb;
    favorite integer;
BEGIN
    SELECT count(*) INTO inserted FROM skitrak.record_swipes(jsonb_build_array(fixture->0));
    IF inserted <> 0 THEN
        RAISE EXCEPTION 'Separate-batch duplicate: expected 0 inserts, got %', inserted;
    END IF;
    SELECT jsonb_build_array(run_count, total_vertical) INTO first_total
    FROM skitrak.skier_daily_totals WHERE (resort_id, day_id, skier_id) = ('1', '017', '00042');
    IF first_total IS DISTINCT FROM '[4,482]'::jsonb THEN
        RAISE EXCEPTION 'Duplicate totals: expected [4,482], got %', first_total;
    END IF;

    SELECT count(*) INTO inserted FROM skitrak.record_swipes(jsonb_build_array(
        fixture->0, fixture->4, fixture->5, fixture->6, fixture->1));
    IF inserted <> 3 THEN
        RAISE EXCEPTION 'Mixed batch: expected 3 inserts, got %', inserted;
    END IF;

    SELECT jsonb_agg(payload ORDER BY payload->>'eventId') INTO expected_raw
    FROM (
        SELECT DISTINCT event || jsonb_build_object('timestamp', (event->>'timestamp')::timestamptz) AS payload
        FROM jsonb_array_elements(fixture) AS swipes(event)
    ) AS normalized;
    SELECT jsonb_agg(jsonb_build_object(
        'eventId', event_id, 'resortID', resort_id, 'dayID', day_id, 'skierID', skier_id,
        'liftID', lift_id::text, 'vertical', vertical, 'time', ride_time,
        'timestamp', event_time, 'serverId', server_id
    ) ORDER BY event_id) INTO actual_raw FROM skitrak.swipe_events;
    IF jsonb_array_length(expected_raw) <> 7 OR actual_raw IS DISTINCT FROM expected_raw THEN
        RAISE EXCEPTION 'Raw events expected 7 mapped rows %, got %', expected_raw, actual_raw;
    END IF;
    PERFORM public.assert_synthetic_totals();

    SELECT favorite_lift INTO favorite FROM skitrak.skier_stats('00042')
    WHERE (resort_id, day_id) = ('1', '017');
    IF favorite IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'Favorite-lift tie: expected 1, got %', favorite;
    END IF;

    SELECT jsonb_agg(swipe_count ORDER BY bucket_start) INTO actual_buckets
    FROM skitrak.swipe_rate('2099-01-17T00:00:00Z', '2099-01-19T00:00:00Z', interval '1 minute');
    IF actual_buckets IS DISTINCT FROM '[3,3,1]'::jsonb THEN
        RAISE EXCEPTION 'Minute bucket counts: expected [3,3,1], got %', actual_buckets;
    END IF;
    SELECT jsonb_agg(swipe_count ORDER BY bucket_start) INTO actual_buckets
    FROM skitrak.swipe_rate('2099-01-17T00:00:00Z', '2099-01-19T00:00:00Z', interval '1 second');
    IF actual_buckets IS DISTINCT FROM '[2,1,1,1,1,1]'::jsonb THEN
        RAISE EXCEPTION 'Second bucket counts: expected [2,1,1,1,1,1], got %', actual_buckets;
    END IF;
    RAISE NOTICE 'Same-batch, separate-batch and mixed duplicates: expected inserts 4/0/3, actual 4/0/3; 7 raw rows and 4 totals matched';
END;
$batches$;

DO $invalid$
DECLARE
    sample constant jsonb := current_setting('skitrak.synthetic_swipes')::jsonb->0;
    new_swipe constant jsonb := sample || '{"eventId":"8ff00880-e928-4f20-a748-000000000008","skierID":"00086"}';
    bad record;
    failure_message text;
BEGIN
    FOR bad IN
        SELECT fields.key AS field, sample - fields.key AS message FROM jsonb_object_keys(sample) AS fields(key)
        UNION ALL
        SELECT bad_fields.field, sample || bad_fields.patch
        FROM (VALUES
            ('eventId', '{"eventId":"bad-uuid"}'::jsonb),
            ('resortID', '{"resortID":"11"}'),
            ('dayID', '{"dayID":"000"}'),
            ('dayID', '{"dayID":"2147483648"}'),
            ('skierID', '{"skierID":42}'),
            ('skierID', '{"skierID":"-1"}'),
            ('liftID', '{"liftID":"41"}'),
            ('liftID', '{"liftID":2}'),
            ('vertical', '{"vertical":-1}'),
            ('vertical', '{"vertical":401}'),
            ('vertical', '{"vertical":74.5}'),
            ('vertical', '{"vertical":"74"}'),
            ('time', '{"time":0}'),
            ('time', '{"time":361}'),
            ('time', '{"time":"101"}'),
            ('timestamp', '{"timestamp":"2099-02-30T09:00:05Z"}'),
            ('timestamp', '{"timestamp":"2099-01-17T09:00:05"}'),
            ('timestamp', '{"timestamp":"now"}'),
            ('serverId', '{"serverId":null}'),
            ('serverId', '{"serverId":" "}')
        ) AS bad_fields(field, patch)
        UNION ALL
        SELECT 'message object', 'null'::jsonb
    LOOP
        BEGIN
            -- Most invalid cases retain the ID of an event already written in this transaction.
            PERFORM skitrak.record_swipes(jsonb_build_array(new_swipe, bad.message));
            RAISE EXCEPTION 'Expected rejection of invalid or missing %, got success', bad.field;
        EXCEPTION WHEN invalid_parameter_value THEN
            GET STACKED DIAGNOSTICS failure_message = MESSAGE_TEXT;
            IF failure_message IS DISTINCT FROM format('Invalid or missing %s in A2 swipe at array position 2', bad.field) THEN
                RAISE EXCEPTION 'Expected rejection of % at position 2, got %', bad.field, failure_message;
            END IF;
        END;
    END LOOP;

    BEGIN
        PERFORM skitrak.record_swipes(jsonb_build_array(new_swipe, new_swipe - 'serverId'));
        RAISE EXCEPTION 'Expected rejection of an incomplete same-batch duplicate, got success';
    EXCEPTION WHEN invalid_parameter_value THEN
        NULL;
    END;

    FOR bad IN SELECT shape FROM (VALUES (NULL::jsonb), ('null'::jsonb), ('{}'::jsonb), ('1'::jsonb)) AS inputs(shape)
    LOOP
        BEGIN
            PERFORM skitrak.record_swipes(bad.shape);
            RAISE EXCEPTION 'Expected rejection of non-array input %, got success', bad.shape;
        EXCEPTION WHEN invalid_parameter_value THEN
            NULL;
        END;
    END LOOP;

    BEGIN
        PERFORM skitrak.record_swipes('[{"eventId":'::jsonb);
        RAISE EXCEPTION 'Expected invalid JSON syntax to fail, got success';
    EXCEPTION WHEN invalid_text_representation THEN
        NULL;
    END;

    IF EXISTS (SELECT 1 FROM skitrak.record_swipes('[]')) THEN
        RAISE EXCEPTION 'Empty array: expected zero inserts, got one or more';
    END IF;
    IF (SELECT count(*) FROM skitrak.swipe_events) <> 7
        OR (SELECT count(*) FROM skitrak.skier_daily_totals) <> 4 THEN
        RAISE EXCEPTION 'Invalid batches changed state: expected 7 raw rows and 4 totals, got % and %',
            (SELECT count(*) FROM skitrak.swipe_events), (SELECT count(*) FROM skitrak.skier_daily_totals);
    END IF;
    PERFORM public.assert_synthetic_totals();
    RAISE NOTICE 'Invalid values, all nine missing fields, malformed JSON and invalid duplicate payloads were rejected; state matched expectations';
END;
$invalid$;

-- Force the aggregate step to fail after giving the writer a valid raw event.
ALTER TABLE skitrak.skier_daily_totals ADD CONSTRAINT test_block_aggregate CHECK (skier_id <> '00088');
DO $atomic_write$
DECLARE
    sample constant jsonb := current_setting('skitrak.synthetic_swipes')::jsonb->0;
    blocked_swipe constant jsonb := sample || '{"eventId":"8ff00880-e928-4f20-a748-000000000009","skierID":"00088"}';
    failure_constraint text;
BEGIN
    BEGIN
        PERFORM skitrak.record_swipes(jsonb_build_array(blocked_swipe));
        RAISE EXCEPTION 'Expected aggregate constraint failure, got success';
    EXCEPTION WHEN check_violation THEN
        GET STACKED DIAGNOSTICS failure_constraint = CONSTRAINT_NAME;
        IF failure_constraint IS DISTINCT FROM 'test_block_aggregate' THEN
            RAISE EXCEPTION 'Expected test_block_aggregate, got %', failure_constraint;
        END IF;
    END;
    IF EXISTS (SELECT 1 FROM skitrak.swipe_events WHERE event_id = blocked_swipe->>'eventId') THEN
        RAISE EXCEPTION 'Aggregate failure: expected 0 blocked raw rows, got at least 1';
    END IF;
    PERFORM public.assert_synthetic_totals();
    RAISE NOTICE 'Forced aggregate failure rolled back the raw insert';
END;
$atomic_write$;
ALTER TABLE skitrak.skier_daily_totals DROP CONSTRAINT test_block_aggregate;

COMMIT;
