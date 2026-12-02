BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL application_name TO :'writer_name';
DO $$
BEGIN
    IF (SELECT generation FROM skitrak.consumer_owner WHERE singleton FOR SHARE) IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'Expected generation 1';
    END IF;
END $$;
SELECT * FROM skitrak.record_swipes(:'batch'::jsonb);
SELECT :'staging_marker';
-- The driver holds stdin open and sends COMMIT after it observes the waiting takeover.
