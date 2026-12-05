SET default_transaction_read_only=on; SET statement_timeout='12s';
SELECT * FROM skitrak.visited_resorts('50111');
\timing on
SELECT * FROM skitrak.visited_resorts('50111');
SELECT * FROM skitrak.visited_resorts('23293');
SELECT * FROM skitrak.visited_resorts('35871');
SELECT * FROM skitrak.visited_resorts('36325');
SELECT * FROM skitrak.visited_resorts('39648');
