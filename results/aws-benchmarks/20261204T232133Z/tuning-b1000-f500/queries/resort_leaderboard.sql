SET default_transaction_read_only=on; SET statement_timeout='12s';
SELECT * FROM skitrak.resort_leaderboard('1', '33', 100);
\timing on
SELECT * FROM skitrak.resort_leaderboard('1', '33', 100);
SELECT * FROM skitrak.resort_leaderboard('2', '33', 100);
SELECT * FROM skitrak.resort_leaderboard('3', '33', 100);
SELECT * FROM skitrak.resort_leaderboard('4', '33', 100);
SELECT * FROM skitrak.resort_leaderboard('5', '33', 100);
