BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL application_name = 'takeover';
UPDATE skitrak.consumer_owner
SET generation = generation + 1
WHERE singleton AND generation < 9007198
RETURNING generation;
COMMIT;
