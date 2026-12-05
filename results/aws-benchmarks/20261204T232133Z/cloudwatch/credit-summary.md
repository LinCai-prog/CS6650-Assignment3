## AWS CloudWatch CPU credits and instance health

The first and extended exports contribute 1,508 deduplicated datapoints across 36 series for all four EC2 hosts. The inputs label times UTC−8 and use five-minute averages for CPU utilization and credit balances, five-minute sums for usage and surplus charged, and five-minute maxima for instance, system, aggregate and attached-EBS health checks. The table uses the one exported bucket overlapping each incident. [AWS metric definitions](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/viewing_metrics_with_cloudwatch.html)

| AWS incident / host | Bucket start PST | Mean CPU % | Credit balance | Credits used |
| --- | --- | --- | --- | --- |
| Initial stress stop / Ingest 1 | 15:55 | 5.45 | 58.03 | 1.15 |
| Initial stress stop / Ingest 2 | 15:55 | 4.87 | 57.13 | 1.05 |
| Initial stress stop / PostgreSQL | 15:55 | 6.26 | 103.26 | 0.86 |
| Initial stress stop / Processing | 15:55 | 26.80 | 69.06 | 5.06 |
| Corrected stress outage / Ingest 1 | 17:10 | 4.60 | 75.46 | 1.15 |
| Corrected stress outage / Ingest 2 | 17:10 | 4.21 | 75.84 | 1.07 |
| Corrected stress outage / PostgreSQL | 17:10 | 6.37 | 135.50 | 0.91 |
| Corrected stress outage / Processing | 17:10 | 24.63 | 54.64 | 5.49 |
| Successful stress dip / Ingest 1 | 17:50 | 11.23 | 89.93 | 0.93 |
| Successful stress dip / Ingest 2 | 17:50 | 10.15 | 90.46 | 0.87 |
| Successful stress dip / PostgreSQL | 17:50 | 8.46 | 158.33 | 0.73 |
| Successful stress dip / Processing | 17:50 | 52.51 | 71.63 | 4.35 |

Observed surplus balance and surplus charged were zero for all hosts and incident buckets. All 16 corresponding health series had maximum zero. The data weighs against credit depletion and an EC2 status-check-detected outage as explanations. During the corrected outage the one-second broker source and database continued to run, telemetry and HTTP stopped reaching the client, and the Mac logged Wi-Fi transitions. The CloudWatch checks cannot identify the origin of that connectivity disturbance. The initial stop remains unexplained. In the successful dip, five-second guest samples showed Processing CPU fall from 61.9% to 41.1% as realized client sends and database commits fell. The five-minute CloudWatch bucket is broader and cannot resolve the one-minute dip or exclude brief scheduling or transport delays.

The extended CPU and credit series cover the final 1M tail and all five tuning send windows. Processing’s minimum balance in buckets overlapping a tuning run ranged from 66.37 to 67.08 credits across the profiles. Its mean CPU within individual overlapping five-minute buckets peaked at 37.11%. The overlapping tuning buckets reported no surplus or surplus charges. Some buckets cover more than one workload or a setup interval, so the guest samples remain the source for comparisons among profiles. The original and corrected Maximum health exports cover all three incident buckets and all five tuning send windows. Every five-minute maximum for aggregate, instance, system, and attached-EBS health was zero in those windows. The intervening Minimum export remains in the local archive and is excluded from the comparison. CloudWatch health checks report infrastructure alarms at their own sampling cadence and cannot resolve the source of a short HTTP or SSH delay. [Normalized points](credit-samples-normalized.csv) · [Coverage and raw hashes](raw-coverage.json)
