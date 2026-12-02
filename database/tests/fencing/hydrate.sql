BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT generation FROM skitrak.consumer_owner WHERE singleton;
SELECT event_id FROM skitrak.swipe_events ORDER BY event_id;
SELECT sum(run_count) || '/' || sum(total_vertical) FROM skitrak.skier_daily_totals;
COMMIT;
