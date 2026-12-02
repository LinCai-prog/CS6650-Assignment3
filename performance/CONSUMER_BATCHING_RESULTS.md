# Consumer batching: stage 2/3 measured results

[完整中文报告](stage23-20261109/REPORT.md) · [逐轮指标](stage23-20261109/results.csv) · [原始证据包](stage23-20261109/raw-evidence.tar.gz)

已完成 26 轮正式测试，360,000 个唯一 eventId 全部入库，新增死信 0。20/40/80 workers 没有解决持续负载的最大 lag；更多 worker 并不增加当前单 SQLite writer 的写入并行度。

当前可重复严格通过的保守受控档位：250 swipes/s、10 workers。30K + 10K 两轮共 40,000 条，最大单 resort 采样深度 7，最大 lag 65 ms，全部逐 ID 核验。500/750/1000/1250 档位在延长至 30K 后出现秒级最大 lag，不能判通过。

这是阶段 2/3 的容量基线，尚非 500K/1M 验收结论。复现需要显式设置 TARGET_RPS=250。服务配置见 [已测 profile](../deployment/tuning-20261109.env)；ingest pool 配置见 [ingest profile](../deployment/ingest-tuning-20261109.env)。
