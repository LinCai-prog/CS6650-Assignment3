CREATE TABLE IF NOT EXISTS skitrak.consumer_recovery_probe (
    singleton boolean PRIMARY KEY CHECK (singleton),
    last_generation bigint NOT NULL DEFAULT 0,
    checked_at timestamptz
);

INSERT INTO skitrak.consumer_recovery_probe (singleton) VALUES (TRUE)
ON CONFLICT (singleton) DO NOTHING;
