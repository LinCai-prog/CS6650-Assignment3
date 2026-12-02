# 500K / 10 consumer workers / 4 ingest：独立压测记录

记录编号：500k-r750-20261109。本文件只记录这一轮完整 500K，不合并此前中断轮或 30K 诊断轮。

**结论：本轮每个 resort 队列采样深度均低于 1,000；500,000 个唯一事件全部聚合；新增死信 0；平均 consumer lag 33.718 ms。**

## 运行配置与时间

| 项目 | 本轮值 |
|---|---|
| 本地开始时间 | 2026-11-09T21:06:37.287326-08:00（America/Los_Angeles） |
| 聚合核对完成时间 | 2026-11-09T21:18:14.460438-08:00（America/Los_Angeles） |
| HTTP 发送耗时 | 680.92 秒，约 11 分 21 秒；不含订阅准备和 drain |
| 总请求量 | 500,000：预热 32,000，主阶段 468,000 |
| Consumer workers | **10 个线程，运行于 1 台 processing 主机** |
| Resort 队列 | 10 个，每个队列 1 个 RabbitMQ consumer，保持 resort 内顺序 |
| Ingest | **4 台**，通过 ALB 接收 HTTP，并在本机维护 WebSocket 连接 |
| Client 发送线程 | **主阶段 512，预热 64**；10 指 consumer，不是 client |
| 目标输入速率 | 750 swipes/s |
| 主阶段实际发送速率 | 743.177 swipes/s |
| 整体 HTTP 吞吐量 | 734.300 requests/s |
| Processing 存储 | gp3，操作员确认 6,000 IOPS；未通过 AWS API 独立读取配置 |
| Prefetch / DB batch / DB wait | 50 / 50 / 5 ms |
| ACK batch / flush | 25 / 5 ms |
| Ingest channel pool | 每台 32 |
| Client 阶段超时 | 每阶段 60 分钟 |
| 持久化与数据基线 | SQLite FULL；保留原有数据，非清空后的测试；运行前已保存数据库快照 |

本轮主要门槛是每个 resort 的 Ready + Unacked <1,000。平均 lag 与 100 ms 比较；最大 lag 记录但不作为本轮硬门槛。此记录代表四台 ingest 场景，不替代 1／2 台对比或 1M stress test。

## 完整 client output

[原始 client 控制台输出：500K / 10 consumers / 4 ingest](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/client-output_500k_10consumers_4ingest.log)

- 文件名：`client-output_500k_10consumers_4ingest.log`。
- 保存全部标准输出和错误输出，未删减重试信息，未拼接其他测试轮。
- 与本轮原始 `client-output.log` 字节完全一致。
- SHA-256：`8f82436c0a10baada676331fd7bd43e70dd6ad1a23d880f32ecfa9ac89d7a67e`。
- 最终 HTTP 状态：500,000 次 201；中间重试触发 48 次，其中 502 为 4 次、异常触发 44 次。服务端跳过重复投递 41 次。

[500,000 条逐请求 CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/swipe_metrics_full.csv) 包含 eventId、请求／响应时间、HTTP 状态和阶段。

## 结果与完整性

| 指标 | 结果 |
|---|---:|
| HTTP 最终成功 | 500,000 / 500,000 |
| 数据库唯一事件数 | 3,510,025 → 4,010,025 |
| 逐个 eventId 匹配 | 500,000 / 500,000 |
| 新增死信 | 0；原有死信保留、未重放 |
| 最终 resort 队列／待广播 outbox | 0 / 0 |
| 单 resort 采样峰值 | 117 |
| 10 队列合计采样峰值 | 970 |
| 平均 consumer lag | 33.718 ms |
| Consumer lag P95 / P99 | 97 / 819 ms，直方图上界 |
| 最大 consumer lag | 1709 ms，保留为参考 |
| HTTP 平均 / P95 / P99 | 82.412 / 141.542 / 642.902 ms |
| 真实榜单版本增量／订阅端更新 | 166 / 166；无无效或重复版本 |

Consumer lag 定义为 ingest 创建事件到开始处理本条 SQL；不包括本条事件随后提交、ACK 或 WebSocket 送达耗时。

### 两段延迟

| 阶段 | 样本数 | 平均 ms | 最大 ms | 无效样本 |
|---|---:|---:|---:|---:|
| source-to-receive | 500,000 | 6.805 | 1139.604 | 0 |
| receive-to-sql | 500,000 | 27.413 | 1269.890 | 0 |

两段仅统计成功提交的唯一事件，缺失收件时间为 0。source-to-receive 使用跨主机 UTC 时间；receive-to-sql 使用 consumer 本机单调时钟。不同阶段的最大值可能来自不同事件，不能相加。

## MQ 队列证据

每秒直接采样 Ready + Unacked；最大采样间隔 1.013 秒，覆盖全部流量。采样不能证明两个采样点之间的瞬时峰值。

| 队列 | 最大采样深度 |
|---|---:|
| resort.1 | 89 |
| resort.2 | 80 |
| resort.3 | 98 |
| resort.4 | 112 |
| resort.5 | 100 |
| resort.6 | 109 |
| resort.7 | 117 |
| resort.8 | 86 |
| resort.9 | 98 |
| resort.10 | 107 |

![本轮 resort.7 深度与速率截图](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/screenshots/rabbitmq-resort7-20261109-211222.png)

## ALB metrics showing request distribution

下面是用户提供的 AWS CloudWatch 原生截图。指标为 **RequestCountPerTarget**，target group 为 `cs6650-ingest-tg`，统计 **Sum**，周期 **1 minute**，显示时区 **UTC**。平台约 **11.25K 请求／target／分钟**，与 750 × 60 ÷ 4 = **11,250** 的预期量级一致。

![本轮 ALB RequestCountPerTarget](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/screenshots/alb-request-count-per-target-20261109-212226.png)

[AWS 官方定义](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-cloudwatch-metrics.html)：该指标为 target group 总请求数除以健康 target 数量，使用 Sum 时仍表示每 target 平均量。因此单条曲线不能独立证明四台各自都收到相同数量。截图的 11.25K 是目测近似值，未将其当作精确导出的数据点。

四台各自分布由本轮 ingest 访问日志补充：

| Ingest | POST 尝试数 | 占比 |
|---|---:|---:|
| ingest-1 | 125,008 | 24.9996% |
| ingest-2 | 125,012 | 25.0003% |
| ingest-3 | 125,011 | 25.0001% |
| ingest-4 | 125,010 | 25.0000% |

四台相差最多 4 次 POST，分布接近各 25%。这是后端日志统计，与上面的原生 CloudWatch 截图分开标注；尝试数含重试，不等于唯一事件数。

## 系统指标与输出

| 主机 | 平均 CPU busy | 平均 I/O wait | 进程峰值 RSS MiB | RX / TX MiB |
|---|---:|---:|---:|---:|
| ingest-1 | 5.23% | 0.02% | 170.5 | 75.9 / 86.9 |
| rabbitmq | 40.57% | 0.04% | 205.2 | 240.8 / 275.9 |
| consumer | 15.97% | 17.67% | 188.4 | 213.1 / 42.3 |
| ingest-2 | 3.98% | 0.03% | 167.2 | 75.9 / 87.0 |
| ingest-4 | 3.60% | 0.02% | 217.9 | 76.0 / 87.0 |
| ingest-3 | 4.12% | 0.02% | 168.6 | 75.9 / 87.0 |

Processing 原生 EBS 计数器在监控窗口内：卷 IOPS 超限累计 50.972500 秒，卷吞吐超限 1.382578 秒，实例 IOPS／吞吐超限 0.000000 / 0.000000 秒。它们是采样窗口累计值，不是某条 lag 尖峰的直接归因。

六台服务在结束核对时全部 active；测试期间服务代码和调优参数未变。原始 CPU、内存、网络、磁盘、服务日志、clock/chrony 输出及访问日志均已保留。

## 文件入口

- [完整详细报告](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/REPORT.md)
- [完整 client output](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/client-output_500k_10consumers_4ingest.log)
- [机器可读结果](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/metrics-summary.json)
- [逐个 eventId 核对](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/event-id-verification.json)
- [每秒队列 CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/queue-timeseries.csv)
- [分段延迟 CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/stage-metrics.csv)
- [ALB 截图含义与来源](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/alb-cloudwatch-evidence.json)
- [四台请求分布](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/backend-distribution.json)
- [完整证据包](/Users/lincai/Desktop/CS6650/Assignment2/performance/500k-r750-20261109/raw-evidence.tar.gz)，含本轮截图、原始主机指标、系统输出、日志与运行参数；校验值见 archive-manifest.json。
