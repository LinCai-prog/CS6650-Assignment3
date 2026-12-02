SET default_transaction_read_only = on;
SET statement_timeout = '10s';
SELECT * FROM skitrak.skier_stats('52843');
SELECT * FROM skitrak.resort_leaderboard('1', '41', 100);
SELECT * FROM skitrak.visited_resorts('52843');
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\timing on
\echo SAMPLE skier_stats 1
SELECT * FROM skitrak.skier_stats('52843');
\echo SAMPLE resort_leaderboard_100 1
SELECT * FROM skitrak.resort_leaderboard('1', '41', 100);
\echo SAMPLE visited_resorts 1
SELECT * FROM skitrak.visited_resorts('52843');
\echo SAMPLE active_skiers_60s 1
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 1
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 1
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 1
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 1
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 1
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 2
SELECT * FROM skitrak.skier_stats('79921');
\echo SAMPLE resort_leaderboard_100 2
SELECT * FROM skitrak.resort_leaderboard('2', '41', 100);
\echo SAMPLE visited_resorts 2
SELECT * FROM skitrak.visited_resorts('79921');
\echo SAMPLE active_skiers_60s 2
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 2
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 2
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 2
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 2
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 2
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 3
SELECT * FROM skitrak.skier_stats('71441');
\echo SAMPLE resort_leaderboard_100 3
SELECT * FROM skitrak.resort_leaderboard('3', '41', 100);
\echo SAMPLE visited_resorts 3
SELECT * FROM skitrak.visited_resorts('71441');
\echo SAMPLE active_skiers_60s 3
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 3
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 3
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 3
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 3
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 3
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 4
SELECT * FROM skitrak.skier_stats('11704');
\echo SAMPLE resort_leaderboard_100 4
SELECT * FROM skitrak.resort_leaderboard('4', '41', 100);
\echo SAMPLE visited_resorts 4
SELECT * FROM skitrak.visited_resorts('11704');
\echo SAMPLE active_skiers_60s 4
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 4
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 4
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 4
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 4
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 4
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 5
SELECT * FROM skitrak.skier_stats('15780');
\echo SAMPLE resort_leaderboard_100 5
SELECT * FROM skitrak.resort_leaderboard('5', '41', 100);
\echo SAMPLE visited_resorts 5
SELECT * FROM skitrak.visited_resorts('15780');
\echo SAMPLE active_skiers_60s 5
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 5
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 5
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 5
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 5
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 5
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 6
SELECT * FROM skitrak.skier_stats('37274');
\echo SAMPLE resort_leaderboard_100 6
SELECT * FROM skitrak.resort_leaderboard('6', '41', 100);
\echo SAMPLE visited_resorts 6
SELECT * FROM skitrak.visited_resorts('37274');
\echo SAMPLE active_skiers_60s 6
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 6
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 6
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 6
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 6
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 6
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 7
SELECT * FROM skitrak.skier_stats('67339');
\echo SAMPLE resort_leaderboard_100 7
SELECT * FROM skitrak.resort_leaderboard('7', '41', 100);
\echo SAMPLE visited_resorts 7
SELECT * FROM skitrak.visited_resorts('67339');
\echo SAMPLE active_skiers_60s 7
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 7
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 7
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 7
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 7
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 7
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 8
SELECT * FROM skitrak.skier_stats('72450');
\echo SAMPLE resort_leaderboard_100 8
SELECT * FROM skitrak.resort_leaderboard('8', '41', 100);
\echo SAMPLE visited_resorts 8
SELECT * FROM skitrak.visited_resorts('72450');
\echo SAMPLE active_skiers_60s 8
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 8
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 8
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 8
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 8
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 8
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 9
SELECT * FROM skitrak.skier_stats('72766');
\echo SAMPLE resort_leaderboard_100 9
SELECT * FROM skitrak.resort_leaderboard('9', '41', 100);
\echo SAMPLE visited_resorts 9
SELECT * FROM skitrak.visited_resorts('72766');
\echo SAMPLE active_skiers_60s 9
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 9
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 9
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 9
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 9
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 9
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 10
SELECT * FROM skitrak.skier_stats('7398');
\echo SAMPLE resort_leaderboard_100 10
SELECT * FROM skitrak.resort_leaderboard('10', '41', 100);
\echo SAMPLE visited_resorts 10
SELECT * FROM skitrak.visited_resorts('7398');
\echo SAMPLE active_skiers_60s 10
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 10
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 10
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 10
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 10
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 10
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 11
SELECT * FROM skitrak.skier_stats('85548');
\echo SAMPLE resort_leaderboard_100 11
SELECT * FROM skitrak.resort_leaderboard('1', '41', 100);
\echo SAMPLE visited_resorts 11
SELECT * FROM skitrak.visited_resorts('85548');
\echo SAMPLE active_skiers_60s 11
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 11
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 11
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 11
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 11
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 11
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 12
SELECT * FROM skitrak.skier_stats('98993');
\echo SAMPLE resort_leaderboard_100 12
SELECT * FROM skitrak.resort_leaderboard('2', '41', 100);
\echo SAMPLE visited_resorts 12
SELECT * FROM skitrak.visited_resorts('98993');
\echo SAMPLE active_skiers_60s 12
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 12
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 12
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 12
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 12
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 12
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 13
SELECT * FROM skitrak.skier_stats('14331');
\echo SAMPLE resort_leaderboard_100 13
SELECT * FROM skitrak.resort_leaderboard('3', '41', 100);
\echo SAMPLE visited_resorts 13
SELECT * FROM skitrak.visited_resorts('14331');
\echo SAMPLE active_skiers_60s 13
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 13
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 13
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 13
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 13
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 13
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 14
SELECT * FROM skitrak.skier_stats('22469');
\echo SAMPLE resort_leaderboard_100 14
SELECT * FROM skitrak.resort_leaderboard('4', '41', 100);
\echo SAMPLE visited_resorts 14
SELECT * FROM skitrak.visited_resorts('22469');
\echo SAMPLE active_skiers_60s 14
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 14
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 14
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 14
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 14
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 14
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 15
SELECT * FROM skitrak.skier_stats('22808');
\echo SAMPLE resort_leaderboard_100 15
SELECT * FROM skitrak.resort_leaderboard('5', '41', 100);
\echo SAMPLE visited_resorts 15
SELECT * FROM skitrak.visited_resorts('22808');
\echo SAMPLE active_skiers_60s 15
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 15
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 15
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 15
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 15
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 15
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 16
SELECT * FROM skitrak.skier_stats('23047');
\echo SAMPLE resort_leaderboard_100 16
SELECT * FROM skitrak.resort_leaderboard('6', '41', 100);
\echo SAMPLE visited_resorts 16
SELECT * FROM skitrak.visited_resorts('23047');
\echo SAMPLE active_skiers_60s 16
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 16
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 16
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 16
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 16
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 16
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 17
SELECT * FROM skitrak.skier_stats('34725');
\echo SAMPLE resort_leaderboard_100 17
SELECT * FROM skitrak.resort_leaderboard('7', '41', 100);
\echo SAMPLE visited_resorts 17
SELECT * FROM skitrak.visited_resorts('34725');
\echo SAMPLE active_skiers_60s 17
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 17
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 17
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 17
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 17
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 17
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 18
SELECT * FROM skitrak.skier_stats('38296');
\echo SAMPLE resort_leaderboard_100 18
SELECT * FROM skitrak.resort_leaderboard('8', '41', 100);
\echo SAMPLE visited_resorts 18
SELECT * FROM skitrak.visited_resorts('38296');
\echo SAMPLE active_skiers_60s 18
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 18
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 18
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 18
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 18
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 18
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 19
SELECT * FROM skitrak.skier_stats('40706');
\echo SAMPLE resort_leaderboard_100 19
SELECT * FROM skitrak.resort_leaderboard('9', '41', 100);
\echo SAMPLE visited_resorts 19
SELECT * FROM skitrak.visited_resorts('40706');
\echo SAMPLE active_skiers_60s 19
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 19
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 19
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 19
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 19
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 19
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 20
SELECT * FROM skitrak.skier_stats('47324');
\echo SAMPLE resort_leaderboard_100 20
SELECT * FROM skitrak.resort_leaderboard('10', '41', 100);
\echo SAMPLE visited_resorts 20
SELECT * FROM skitrak.visited_resorts('47324');
\echo SAMPLE active_skiers_60s 20
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 20
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 20
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 20
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 20
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 20
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 21
SELECT * FROM skitrak.skier_stats('47800');
\echo SAMPLE resort_leaderboard_100 21
SELECT * FROM skitrak.resort_leaderboard('1', '41', 100);
\echo SAMPLE visited_resorts 21
SELECT * FROM skitrak.visited_resorts('47800');
\echo SAMPLE active_skiers_60s 21
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 21
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 21
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 21
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 21
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 21
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 22
SELECT * FROM skitrak.skier_stats('49471');
\echo SAMPLE resort_leaderboard_100 22
SELECT * FROM skitrak.resort_leaderboard('2', '41', 100);
\echo SAMPLE visited_resorts 22
SELECT * FROM skitrak.visited_resorts('49471');
\echo SAMPLE active_skiers_60s 22
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 22
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 22
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 22
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 22
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 22
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 23
SELECT * FROM skitrak.skier_stats('50474');
\echo SAMPLE resort_leaderboard_100 23
SELECT * FROM skitrak.resort_leaderboard('3', '41', 100);
\echo SAMPLE visited_resorts 23
SELECT * FROM skitrak.visited_resorts('50474');
\echo SAMPLE active_skiers_60s 23
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 23
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 23
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 23
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 23
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 23
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 24
SELECT * FROM skitrak.skier_stats('5085');
\echo SAMPLE resort_leaderboard_100 24
SELECT * FROM skitrak.resort_leaderboard('4', '41', 100);
\echo SAMPLE visited_resorts 24
SELECT * FROM skitrak.visited_resorts('5085');
\echo SAMPLE active_skiers_60s 24
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 24
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 24
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 24
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 24
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 24
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE skier_stats 25
SELECT * FROM skitrak.skier_stats('51406');
\echo SAMPLE resort_leaderboard_100 25
SELECT * FROM skitrak.resort_leaderboard('5', '41', 100);
\echo SAMPLE visited_resorts 25
SELECT * FROM skitrak.visited_resorts('51406');
\echo SAMPLE active_skiers_60s 25
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:05:37.628000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE active_skiers_full_window 25
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
\echo SAMPLE swipe_rate 25
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 25
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE top_resorts 25
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00', 10);
\echo SAMPLE skier_participation 25
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T00:48:40.280000+00:00', TIMESTAMPTZ '2026-12-02T01:07:07.085748+00:00');
