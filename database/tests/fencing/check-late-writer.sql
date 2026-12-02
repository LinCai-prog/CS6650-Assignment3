-- The driver opens this generation-1 transaction before takeover and runs this only afterward.
DO $$
BEGIN
    IF (SELECT generation FROM skitrak.consumer_owner WHERE singleton FOR SHARE) IS DISTINCT FROM 2 THEN
        RAISE EXCEPTION 'Old transaction did not observe the new generation';
    END IF;
END $$;
ROLLBACK;
