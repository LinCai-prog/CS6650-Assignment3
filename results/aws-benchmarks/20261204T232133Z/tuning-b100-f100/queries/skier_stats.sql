SET default_transaction_read_only=on; SET statement_timeout='12s';
SELECT * FROM skitrak.skier_stats('50111');
\timing on
SELECT * FROM skitrak.skier_stats('50111');
SELECT * FROM skitrak.skier_stats('23293');
SELECT * FROM skitrak.skier_stats('35871');
SELECT * FROM skitrak.skier_stats('36325');
SELECT * FROM skitrak.skier_stats('39648');
