# PostgreSQL query correctness results

**36/36 cases passed.** Synthetic fixtures loaded 10 unique swipes from 11 messages.

| Function | Case | Arguments | Expected rows | Actual rows | Result |
|---|---|---|---|---|---|
| `skier_stats` | Multiple resorts and days, two lifts tied at two rides | `'00042'` | `[["1","017",4,482,1],["1","018",1,104,7],["2","017",1,344,3],["2","018",1,104,7]]` | `[["1","017",4,482,1],["1","018",1,104,7],["2","017",1,344,3],["2","018",1,104,7]]` | PASS |
| `skier_stats` | Three-way favorite lift tie | `'00073'` | `[["1","017",3,482,10]]` | `[["1","017",3,482,10]]` | PASS |
| `skier_stats` | Unknown skier | `'00999'` | `[]` | `[]` | PASS |
| `resort_leaderboard` | Tied scores sorted by skier ID, limit exceeds size | `'1','017',100` | `[["00042",482],["00073",482]]` | `[["00042",482],["00073",482]]` | PASS |
| `resort_leaderboard` | Limit of one cuts through tie | `'1','017',1` | `[["00042",482]]` | `[["00042",482]]` | PASS |
| `resort_leaderboard` | Same resort, other day | `'1','018',100` | `[["00042",104]]` | `[["00042",104]]` | PASS |
| `resort_leaderboard` | Same day, other resort | `'2','017',100` | `[["00042",344]]` | `[["00042",344]]` | PASS |
| `resort_leaderboard` | Empty partition | `'3','017',100` | `[]` | `[]` | PASS |
| `resort_leaderboard` | Zero limit on a populated partition | `'1','017',0` | `[]` | `[]` | PASS |
| `visited_resorts` | Latest activity per resort, newest first | `'00042'` | `[["1","2099-01-18T09:00:05+00:00"],["2","2099-01-18T00:00:00+00:00"]]` | `[["1","2099-01-18T09:00:05+00:00"],["2","2099-01-18T00:00:00+00:00"]]` | PASS |
| `visited_resorts` | Repeated visits collapsed to one resort | `'00073'` | `[["1","2099-01-17T09:01:06+00:00"]]` | `[["1","2099-01-17T09:01:06+00:00"]]` | PASS |
| `visited_resorts` | Unknown skier | `'00999'` | `[]` | `[]` | PASS |
| `active_skier_count` | Distinct across resorts and days | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z'` | `[[2]]` | `[[2]]` | PASS |
| `active_skier_count` | Includes swipe exactly at start | `'2099-01-17T09:01:00Z','2099-01-17T09:01:00.1Z'` | `[[1]]` | `[[1]]` | PASS |
| `active_skier_count` | Excludes swipe exactly at end | `'2099-01-17T09:01:05Z','2099-01-17T09:01:06Z'` | `[[0]]` | `[[0]]` | PASS |
| `active_skier_count` | Equal start and end on a swipe | `'2099-01-17T09:01:00Z','2099-01-17T09:01:00Z'` | `[[0]]` | `[[0]]` | PASS |
| `active_skier_count` | Empty date range | `'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z'` | `[[0]]` | `[[0]]` | PASS |
| `swipe_rate` | Minute buckets across UTC dates | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z','1 minute'` | `[["2099-01-17T09:00:00+00:00",5],["2099-01-17T09:01:00+00:00",3],["2099-01-18T00:00:00+00:00",1],["2099-01-18T09:00:00+00:00",1]]` | `[["2099-01-17T09:00:00+00:00",5],["2099-01-17T09:01:00+00:00",3],["2099-01-18T00:00:00+00:00",1],["2099-01-18T09:00:00+00:00",1]]` | PASS |
| `swipe_rate` | Second bucket combines UTC and offset swipes, excludes end | `'2099-01-17T09:00:05Z','2099-01-17T09:00:20Z','1 second'` | `[["2099-01-17T09:00:05+00:00",2]]` | `[["2099-01-17T09:00:05+00:00",2]]` | PASS |
| `swipe_rate` | Partial minute only counts swipes inside the window | `'2099-01-17T09:00:20Z','2099-01-17T09:01:00Z','1 minute'` | `[["2099-01-17T09:00:00+00:00",3]]` | `[["2099-01-17T09:00:00+00:00",3]]` | PASS |
| `swipe_rate` | Empty date range | `'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z','1 second'` | `[]` | `[]` | PASS |
| `top_skiers` | Vertical across resorts and days | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',100` | `[["00042",1034],["00073",482]]` | `[["00042",1034],["00073",482]]` | PASS |
| `top_skiers` | Tie after excluding end-boundary swipe | `'2099-01-17T09:00:05Z','2099-01-17T09:01:40Z',100` | `[["00042",482],["00073",482]]` | `[["00042",482],["00073",482]]` | PASS |
| `top_skiers` | Limit of one cuts through tie | `'2099-01-17T09:00:05Z','2099-01-17T09:01:40Z',1` | `[["00042",482]]` | `[["00042",482]]` | PASS |
| `top_skiers` | Empty date range | `'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z',100` | `[]` | `[]` | PASS |
| `top_skiers` | Zero limit on a populated window | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',0` | `[]` | `[]` | PASS |
| `top_resorts` | Swipe count across days | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',100` | `[["1",8],["2",2]]` | `[["1",8],["2",2]]` | PASS |
| `top_resorts` | Tied counts sorted by resort ID | `'2099-01-17T09:01:06Z','2099-01-17T09:01:41Z',100` | `[["1",1],["2",1]]` | `[["1",1],["2",1]]` | PASS |
| `top_resorts` | Limit of one cuts through tie | `'2099-01-17T09:01:06Z','2099-01-17T09:01:41Z',1` | `[["1",1]]` | `[["1",1]]` | PASS |
| `top_resorts` | Includes start and excludes end | `'2099-01-17T09:01:06Z','2099-01-17T09:01:40Z',100` | `[["1",1]]` | `[["1",1]]` | PASS |
| `top_resorts` | Empty date range | `'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z',100` | `[]` | `[]` | PASS |
| `top_resorts` | Zero limit on a populated window | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z',0` | `[]` | `[]` | PASS |
| `skier_participation` | Per-day UTC groups under a Pacific session timezone | `'2099-01-17T00:00:00Z','2099-01-19T00:00:00Z'` | `[["2099-01-17","1",2,7],["2099-01-17","2",1,1],["2099-01-18","1",1,1],["2099-01-18","2",1,1]]` | `[["2099-01-17","1",2,7],["2099-01-17","2",1,1],["2099-01-18","1",1,1],["2099-01-18","2",1,1]]` | PASS |
| `skier_participation` | Midnight swipe belongs to new UTC date | `'2099-01-18T00:00:00Z','2099-01-18T09:00:05Z'` | `[["2099-01-18","2",1,1]]` | `[["2099-01-18","2",1,1]]` | PASS |
| `skier_participation` | Midnight swipe excluded by previous window | `'2099-01-17T23:59:59Z','2099-01-18T00:00:00Z'` | `[]` | `[]` | PASS |
| `skier_participation` | Empty date range | `'2099-01-19T00:00:00Z','2099-01-20T00:00:00Z'` | `[]` | `[]` | PASS |
