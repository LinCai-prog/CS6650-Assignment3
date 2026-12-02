CREATE TABLE IF NOT EXISTS skitrak.consumer_owner (
    singleton boolean PRIMARY KEY CHECK (singleton),
    -- Leave room for every counter in the generation's 1,000,000,000-version range.
    generation bigint NOT NULL CHECK (generation BETWEEN 0 AND 9007198)
);

INSERT INTO skitrak.consumer_owner (singleton, generation) VALUES (TRUE, 0)
ON CONFLICT (singleton) DO NOTHING;
