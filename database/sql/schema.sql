CREATE SCHEMA IF NOT EXISTS skitrak;

CREATE TABLE IF NOT EXISTS skitrak.swipe_events (
    event_id text COLLATE "C" PRIMARY KEY CHECK (btrim(event_id) <> ''),
    resort_id text COLLATE "C" NOT NULL CHECK (btrim(resort_id) <> ''),
    day_id text COLLATE "C" NOT NULL CHECK (day_id ~ '^[0-9]+$'),
    skier_id text COLLATE "C" NOT NULL CHECK (btrim(skier_id) <> ''),
    lift_id integer NOT NULL CHECK (lift_id > 0),
    vertical integer NOT NULL CHECK (vertical > 0),
    ride_time integer NOT NULL CHECK (ride_time >= 0),
    event_time timestamptz NOT NULL CHECK (isfinite(event_time)),
    server_id text NOT NULL CHECK (btrim(server_id) <> '')
);

CREATE TABLE IF NOT EXISTS skitrak.skier_daily_totals (
    resort_id text COLLATE "C" NOT NULL,
    day_id text COLLATE "C" NOT NULL,
    skier_id text COLLATE "C" NOT NULL,
    run_count bigint NOT NULL CHECK (run_count > 0),
    total_vertical bigint NOT NULL CHECK (total_vertical > 0),
    PRIMARY KEY (resort_id, day_id, skier_id)
);

CREATE INDEX IF NOT EXISTS swipe_events_skier_resort_idx
    ON skitrak.swipe_events (skier_id, resort_id, event_time DESC);

CREATE INDEX IF NOT EXISTS swipe_events_time_skier_idx
    ON skitrak.swipe_events (event_time, skier_id);

CREATE INDEX IF NOT EXISTS skier_daily_totals_rank_idx
    ON skitrak.skier_daily_totals (resort_id, day_id, total_vertical DESC, skier_id ASC);
