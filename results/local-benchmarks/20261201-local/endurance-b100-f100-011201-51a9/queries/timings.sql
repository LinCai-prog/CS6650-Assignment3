SET default_transaction_read_only = on;
SET statement_timeout = '10s';
SELECT * FROM skitrak.skier_stats('28164');
SELECT * FROM skitrak.resort_leaderboard('1', '42', 100);
SELECT * FROM skitrak.visited_resorts('28164');
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\timing on
\echo SAMPLE skier_stats 1
SELECT * FROM skitrak.skier_stats('28164');
\echo SAMPLE resort_leaderboard_100 1
SELECT * FROM skitrak.resort_leaderboard('1', '42', 100);
\echo SAMPLE visited_resorts 1
SELECT * FROM skitrak.visited_resorts('28164');
\echo SAMPLE active_skiers_60s 1
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 1
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 1
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 1
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 1
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 1
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 2
SELECT * FROM skitrak.skier_stats('38886');
\echo SAMPLE resort_leaderboard_100 2
SELECT * FROM skitrak.resort_leaderboard('2', '42', 100);
\echo SAMPLE visited_resorts 2
SELECT * FROM skitrak.visited_resorts('38886');
\echo SAMPLE active_skiers_60s 2
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 2
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 2
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 2
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 2
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 2
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 3
SELECT * FROM skitrak.skier_stats('55425');
\echo SAMPLE resort_leaderboard_100 3
SELECT * FROM skitrak.resort_leaderboard('3', '42', 100);
\echo SAMPLE visited_resorts 3
SELECT * FROM skitrak.visited_resorts('55425');
\echo SAMPLE active_skiers_60s 3
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 3
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 3
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 3
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 3
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 3
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 4
SELECT * FROM skitrak.skier_stats('73187');
\echo SAMPLE resort_leaderboard_100 4
SELECT * FROM skitrak.resort_leaderboard('4', '42', 100);
\echo SAMPLE visited_resorts 4
SELECT * FROM skitrak.visited_resorts('73187');
\echo SAMPLE active_skiers_60s 4
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 4
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 4
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 4
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 4
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 4
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 5
SELECT * FROM skitrak.skier_stats('97068');
\echo SAMPLE resort_leaderboard_100 5
SELECT * FROM skitrak.resort_leaderboard('5', '42', 100);
\echo SAMPLE visited_resorts 5
SELECT * FROM skitrak.visited_resorts('97068');
\echo SAMPLE active_skiers_60s 5
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 5
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 5
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 5
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 5
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 5
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 6
SELECT * FROM skitrak.skier_stats('21434');
\echo SAMPLE resort_leaderboard_100 6
SELECT * FROM skitrak.resort_leaderboard('6', '42', 100);
\echo SAMPLE visited_resorts 6
SELECT * FROM skitrak.visited_resorts('21434');
\echo SAMPLE active_skiers_60s 6
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 6
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 6
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 6
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 6
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 6
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 7
SELECT * FROM skitrak.skier_stats('27015');
\echo SAMPLE resort_leaderboard_100 7
SELECT * FROM skitrak.resort_leaderboard('7', '42', 100);
\echo SAMPLE visited_resorts 7
SELECT * FROM skitrak.visited_resorts('27015');
\echo SAMPLE active_skiers_60s 7
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 7
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 7
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 7
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 7
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 7
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 8
SELECT * FROM skitrak.skier_stats('28252');
\echo SAMPLE resort_leaderboard_100 8
SELECT * FROM skitrak.resort_leaderboard('8', '42', 100);
\echo SAMPLE visited_resorts 8
SELECT * FROM skitrak.visited_resorts('28252');
\echo SAMPLE active_skiers_60s 8
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 8
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 8
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 8
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 8
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 8
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 9
SELECT * FROM skitrak.skier_stats('61497');
\echo SAMPLE resort_leaderboard_100 9
SELECT * FROM skitrak.resort_leaderboard('9', '42', 100);
\echo SAMPLE visited_resorts 9
SELECT * FROM skitrak.visited_resorts('61497');
\echo SAMPLE active_skiers_60s 9
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 9
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 9
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 9
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 9
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 9
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 10
SELECT * FROM skitrak.skier_stats('6514');
\echo SAMPLE resort_leaderboard_100 10
SELECT * FROM skitrak.resort_leaderboard('10', '42', 100);
\echo SAMPLE visited_resorts 10
SELECT * FROM skitrak.visited_resorts('6514');
\echo SAMPLE active_skiers_60s 10
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 10
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 10
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 10
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 10
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 10
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 11
SELECT * FROM skitrak.skier_stats('66888');
\echo SAMPLE resort_leaderboard_100 11
SELECT * FROM skitrak.resort_leaderboard('1', '42', 100);
\echo SAMPLE visited_resorts 11
SELECT * FROM skitrak.visited_resorts('66888');
\echo SAMPLE active_skiers_60s 11
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 11
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 11
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 11
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 11
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 11
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 12
SELECT * FROM skitrak.skier_stats('75738');
\echo SAMPLE resort_leaderboard_100 12
SELECT * FROM skitrak.resort_leaderboard('2', '42', 100);
\echo SAMPLE visited_resorts 12
SELECT * FROM skitrak.visited_resorts('75738');
\echo SAMPLE active_skiers_60s 12
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 12
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 12
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 12
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 12
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 12
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 13
SELECT * FROM skitrak.skier_stats('79567');
\echo SAMPLE resort_leaderboard_100 13
SELECT * FROM skitrak.resort_leaderboard('3', '42', 100);
\echo SAMPLE visited_resorts 13
SELECT * FROM skitrak.visited_resorts('79567');
\echo SAMPLE active_skiers_60s 13
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 13
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 13
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 13
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 13
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 13
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 14
SELECT * FROM skitrak.skier_stats('81555');
\echo SAMPLE resort_leaderboard_100 14
SELECT * FROM skitrak.resort_leaderboard('4', '42', 100);
\echo SAMPLE visited_resorts 14
SELECT * FROM skitrak.visited_resorts('81555');
\echo SAMPLE active_skiers_60s 14
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 14
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 14
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 14
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 14
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 14
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 15
SELECT * FROM skitrak.skier_stats('9208');
\echo SAMPLE resort_leaderboard_100 15
SELECT * FROM skitrak.resort_leaderboard('5', '42', 100);
\echo SAMPLE visited_resorts 15
SELECT * FROM skitrak.visited_resorts('9208');
\echo SAMPLE active_skiers_60s 15
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 15
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 15
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 15
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 15
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 15
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 16
SELECT * FROM skitrak.skier_stats('97846');
\echo SAMPLE resort_leaderboard_100 16
SELECT * FROM skitrak.resort_leaderboard('6', '42', 100);
\echo SAMPLE visited_resorts 16
SELECT * FROM skitrak.visited_resorts('97846');
\echo SAMPLE active_skiers_60s 16
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 16
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 16
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 16
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 16
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 16
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 17
SELECT * FROM skitrak.skier_stats('2145');
\echo SAMPLE resort_leaderboard_100 17
SELECT * FROM skitrak.resort_leaderboard('7', '42', 100);
\echo SAMPLE visited_resorts 17
SELECT * FROM skitrak.visited_resorts('2145');
\echo SAMPLE active_skiers_60s 17
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 17
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 17
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 17
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 17
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 17
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 18
SELECT * FROM skitrak.skier_stats('33487');
\echo SAMPLE resort_leaderboard_100 18
SELECT * FROM skitrak.resort_leaderboard('8', '42', 100);
\echo SAMPLE visited_resorts 18
SELECT * FROM skitrak.visited_resorts('33487');
\echo SAMPLE active_skiers_60s 18
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 18
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 18
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 18
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 18
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 18
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 19
SELECT * FROM skitrak.skier_stats('50196');
\echo SAMPLE resort_leaderboard_100 19
SELECT * FROM skitrak.resort_leaderboard('9', '42', 100);
\echo SAMPLE visited_resorts 19
SELECT * FROM skitrak.visited_resorts('50196');
\echo SAMPLE active_skiers_60s 19
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 19
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 19
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 19
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 19
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 19
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 20
SELECT * FROM skitrak.skier_stats('53405');
\echo SAMPLE resort_leaderboard_100 20
SELECT * FROM skitrak.resort_leaderboard('10', '42', 100);
\echo SAMPLE visited_resorts 20
SELECT * FROM skitrak.visited_resorts('53405');
\echo SAMPLE active_skiers_60s 20
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 20
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 20
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 20
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 20
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 20
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 21
SELECT * FROM skitrak.skier_stats('56344');
\echo SAMPLE resort_leaderboard_100 21
SELECT * FROM skitrak.resort_leaderboard('1', '42', 100);
\echo SAMPLE visited_resorts 21
SELECT * FROM skitrak.visited_resorts('56344');
\echo SAMPLE active_skiers_60s 21
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 21
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 21
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 21
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 21
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 21
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 22
SELECT * FROM skitrak.skier_stats('57310');
\echo SAMPLE resort_leaderboard_100 22
SELECT * FROM skitrak.resort_leaderboard('2', '42', 100);
\echo SAMPLE visited_resorts 22
SELECT * FROM skitrak.visited_resorts('57310');
\echo SAMPLE active_skiers_60s 22
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 22
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 22
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 22
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 22
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 22
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 23
SELECT * FROM skitrak.skier_stats('62267');
\echo SAMPLE resort_leaderboard_100 23
SELECT * FROM skitrak.resort_leaderboard('3', '42', 100);
\echo SAMPLE visited_resorts 23
SELECT * FROM skitrak.visited_resorts('62267');
\echo SAMPLE active_skiers_60s 23
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 23
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 23
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 23
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 23
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 23
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 24
SELECT * FROM skitrak.skier_stats('6709');
\echo SAMPLE resort_leaderboard_100 24
SELECT * FROM skitrak.resort_leaderboard('4', '42', 100);
\echo SAMPLE visited_resorts 24
SELECT * FROM skitrak.visited_resorts('6709');
\echo SAMPLE active_skiers_60s 24
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 24
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 24
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 24
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 24
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 24
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE skier_stats 25
SELECT * FROM skitrak.skier_stats('68729');
\echo SAMPLE resort_leaderboard_100 25
SELECT * FROM skitrak.resort_leaderboard('5', '42', 100);
\echo SAMPLE visited_resorts 25
SELECT * FROM skitrak.visited_resorts('68729');
\echo SAMPLE active_skiers_60s 25
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:42:57.967000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE active_skiers_full_window 25
SELECT skitrak.active_skier_count(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
\echo SAMPLE swipe_rate 25
SELECT * FROM skitrak.swipe_rate(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', INTERVAL '1 minute');
\echo SAMPLE top_skiers 25
SELECT * FROM skitrak.top_skiers(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE top_resorts 25
SELECT * FROM skitrak.top_resorts(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00', 10);
\echo SAMPLE skier_participation 25
SELECT * FROM skitrak.skier_participation(TIMESTAMPTZ '2026-12-02T01:12:08.776000+00:00', TIMESTAMPTZ '2026-12-02T01:44:36.701463+00:00');
