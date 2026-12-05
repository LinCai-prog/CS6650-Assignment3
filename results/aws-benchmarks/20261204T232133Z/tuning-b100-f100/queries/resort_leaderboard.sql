SET default_transaction_read_only=on; SET statement_timeout='12s';
SELECT * FROM skitrak.resort_leaderboard('1', '31', 100);
\timing on
SELECT * FROM skitrak.resort_leaderboard('1', '31', 100);
SELECT * FROM skitrak.resort_leaderboard('2', '31', 100);
SELECT * FROM skitrak.resort_leaderboard('3', '31', 100);
SELECT * FROM skitrak.resort_leaderboard('4', '31', 100);
SELECT * FROM skitrak.resort_leaderboard('5', '31', 100);
