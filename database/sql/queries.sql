CREATE OR REPLACE FUNCTION skitrak.skier_stats(p_skier_id text)
RETURNS TABLE (
    resort_id text, day_id text, total_runs bigint, total_vertical bigint, favorite_lift integer
)
LANGUAGE sql STABLE
AS $$
    WITH lift_counts AS (
        SELECT swipe.resort_id, swipe.day_id, swipe.lift_id, count(*) AS rides
        FROM skitrak.swipe_events AS swipe
        WHERE swipe.skier_id = p_skier_id
        GROUP BY swipe.resort_id, swipe.day_id, swipe.lift_id
    ), favorite_lifts AS (
        SELECT DISTINCT ON (lifts.resort_id, lifts.day_id)
            lifts.resort_id, lifts.day_id, lifts.lift_id
        FROM lift_counts AS lifts
        ORDER BY lifts.resort_id, lifts.day_id, lifts.rides DESC, lifts.lift_id
    )
    SELECT totals.resort_id, totals.day_id, totals.run_count, totals.total_vertical, favorite.lift_id
    FROM favorite_lifts AS favorite
    JOIN skitrak.skier_daily_totals AS totals
      ON totals.skier_id = p_skier_id
     AND totals.resort_id = favorite.resort_id
     AND totals.day_id = favorite.day_id
    ORDER BY totals.resort_id, totals.day_id;
$$;

CREATE OR REPLACE FUNCTION skitrak.resort_leaderboard(p_resort_id text, p_day_id text, p_limit integer)
RETURNS TABLE (skier_id text, total_vertical bigint)
LANGUAGE sql STABLE
AS $$
    SELECT totals.skier_id, totals.total_vertical
    FROM skitrak.skier_daily_totals AS totals
    WHERE totals.resort_id = p_resort_id AND totals.day_id = p_day_id
    ORDER BY totals.total_vertical DESC, totals.skier_id
    LIMIT p_limit;
$$;

CREATE OR REPLACE FUNCTION skitrak.visited_resorts(p_skier_id text)
RETURNS TABLE (resort_id text, last_activity timestamptz)
LANGUAGE sql STABLE
AS $$
    SELECT swipe.resort_id, max(swipe.event_time) AS last_activity
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.skier_id = p_skier_id
    GROUP BY swipe.resort_id
    ORDER BY last_activity DESC, swipe.resort_id;
$$;

CREATE OR REPLACE FUNCTION skitrak.active_skier_count(p_start timestamptz, p_end timestamptz)
RETURNS bigint
LANGUAGE sql STABLE
AS $$
    SELECT count(DISTINCT swipe.skier_id)
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.event_time >= p_start AND swipe.event_time < p_end;
$$;

CREATE OR REPLACE FUNCTION skitrak.swipe_rate(p_start timestamptz, p_end timestamptz, p_bucket interval)
RETURNS TABLE (bucket_start timestamptz, swipe_count bigint)
LANGUAGE sql STABLE
AS $$
    SELECT date_bin(p_bucket, swipe.event_time, TIMESTAMPTZ '1970-01-01 00:00:00+00'), count(*)
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.event_time >= p_start AND swipe.event_time < p_end
    GROUP BY 1
    ORDER BY 1;
$$;

CREATE OR REPLACE FUNCTION skitrak.top_skiers(p_start timestamptz, p_end timestamptz, p_limit integer)
RETURNS TABLE (skier_id text, total_vertical bigint)
LANGUAGE sql STABLE
AS $$
    SELECT swipe.skier_id, sum(swipe.vertical)
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.event_time >= p_start AND swipe.event_time < p_end
    GROUP BY swipe.skier_id
    ORDER BY sum(swipe.vertical) DESC, swipe.skier_id
    LIMIT p_limit;
$$;

CREATE OR REPLACE FUNCTION skitrak.top_resorts(p_start timestamptz, p_end timestamptz, p_limit integer)
RETURNS TABLE (resort_id text, swipe_count bigint)
LANGUAGE sql STABLE
AS $$
    SELECT swipe.resort_id, count(*)
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.event_time >= p_start AND swipe.event_time < p_end
    GROUP BY swipe.resort_id
    ORDER BY count(*) DESC, swipe.resort_id
    LIMIT p_limit;
$$;

CREATE OR REPLACE FUNCTION skitrak.skier_participation(p_start timestamptz, p_end timestamptz)
RETURNS TABLE (activity_date date, resort_id text, unique_skiers bigint, swipe_count bigint)
LANGUAGE sql STABLE
AS $$
    SELECT (swipe.event_time AT TIME ZONE 'UTC')::date, swipe.resort_id,
           count(DISTINCT swipe.skier_id), count(*)
    FROM skitrak.swipe_events AS swipe
    WHERE swipe.event_time >= p_start AND swipe.event_time < p_end
    GROUP BY 1, swipe.resort_id
    ORDER BY 1, swipe.resort_id;
$$;
