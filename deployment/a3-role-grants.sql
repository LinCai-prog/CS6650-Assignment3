-- Run only against the intended A3 database after provisioning these login roles.
BEGIN;
GRANT USAGE ON SCHEMA skitrak TO skitrak_reader, skitrak_writer;

GRANT SELECT ON skitrak.swipe_events, skitrak.skier_daily_totals TO skitrak_reader;
GRANT EXECUTE ON FUNCTION skitrak.skier_stats(text), skitrak.resort_leaderboard(text, text, integer),
    skitrak.visited_resorts(text), skitrak.active_skier_count(timestamptz, timestamptz),
    skitrak.swipe_rate(timestamptz, timestamptz, interval), skitrak.top_skiers(timestamptz, timestamptz, integer),
    skitrak.top_resorts(timestamptz, timestamptz, integer), skitrak.skier_participation(timestamptz, timestamptz)
TO skitrak_reader;

GRANT SELECT, INSERT ON skitrak.swipe_events TO skitrak_writer;
GRANT SELECT, INSERT, UPDATE ON skitrak.skier_daily_totals TO skitrak_writer;
GRANT SELECT, UPDATE ON skitrak.consumer_owner, skitrak.consumer_recovery_probe TO skitrak_writer;
GRANT EXECUTE ON FUNCTION skitrak.record_swipes(jsonb) TO skitrak_writer;
COMMIT;
