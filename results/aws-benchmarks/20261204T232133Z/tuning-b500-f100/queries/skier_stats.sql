SET default_transaction_read_only=on; SET statement_timeout='12s';
SELECT * FROM skitrak.skier_stats('99254');
\timing on
SELECT * FROM skitrak.skier_stats('99254');
SELECT * FROM skitrak.skier_stats('89606');
SELECT * FROM skitrak.skier_stats('23470');
SELECT * FROM skitrak.skier_stats('3734');
SELECT * FROM skitrak.skier_stats('5945');
