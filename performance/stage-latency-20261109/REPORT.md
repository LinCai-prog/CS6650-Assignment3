# Consumer 分段延迟：新增指标与小测试

已完成两段指标的实现、部署和 1,000 条 swipe 验证。大规模压测仍暂停。

## 测量范围

- T0：ingest 在消息中写入的 timestamp，原有字段不变。
- T1：RabbitMQ Java 消息回调入口，先于 ACK 管理、线程池排队、解析和校验。它是应用收到回调的时间，并非网络 socket 到包时间。
- T2：数据库 writer 为本条事件执行第一条 SQL 前。
- `source-to-receive` = T1 − T0，以两台主机的 UTC 时间计算，包含发布、传输、broker 排队和客户端库调度；不是纯 MQ 队列驻留时间。
- `receive-to-sql` 使用同一 consumer 进程内 System.nanoTime 的时间差，包含线程池排队、解析校验、批次等待、writer 等待以及同批前序事件的处理。正常批次等待配置为 5 ms。
- 原来的 consumer lag 定义保持为 T2 − T0。两段平均值带有亚毫秒精度，旧 lag 按每事件整数毫秒截断，因此平均值不必精确相加相等。两段各自的最大值可能来自不同事件，不能直接相加。
- 新时间字段是 consumer 内部 transient 数据，不进入 RabbitMQ 消息、不写数据库。只部署 processing consumer；ingest、ALB、MQ 配置不需要变更。
- 仅在事务成功提交后，对首次聚合的唯一事件记录两段指标；回滚不计数，重复事件不新增样本。缺失收件时间和负的跨主机时间均明确计数，不伪装为 0 ms。

## 简单测试结果

- 本地时间日期：2026-11-09（America/Los_Angeles）。UTC 开始：2026-11-10T04:51:50.001620+00:00；核对完成：2026-11-10T04:52:15.729003+00:00。
- 通过现有 ALB 和四台 ingest，100 swipes/s，共 1,000 条；主阶段 64 个 client 线程，预热 10 个；consumer workers 10，其余调优参数保持原设置。
- HTTP 201：1,000；数据库新增唯一事件：1,000；逐个 eventId 匹配：1,000/1,000；新增死信：0；待广播 outbox：0。
- 原 consumer lag：平均 6.388 ms，最大 57 ms。
- 单 resort 每秒队列采样峰值：1 条；采样覆盖校验通过：True。

| 阶段 | 样本数 | 平均 ms | 最大 ms | ≥100 ms 数 | 无效数 |
|---|---:|---:|---:|---:|---:|
| 事件创建 → consumer 收到 | 1000 | 1.250803 | 7.751000 | 0 | 0 |
| consumer 收到 → 开始 SQL | 1000 | 5.617571 | 54.811862 | 0 | 0 |

两段均覆盖全部 1,000 个事件，缺失收件时间为 0。此次低负载测试中 consumer 内部等待占平均 lag 的主要部分；它验证新增测量正常，不能据此认定先前高负载尖峰的原因，也不能代替 500K／1M 容量验收。

## 验证与部署

- Consumer 测试 73 项、共享模块测试 2 项，合计 75 项全部通过。
- 新测试验证收件时间先于被阻塞线程池执行、跨主机负时间的显式标记、亚毫秒计时、transient 字段不改变消息，以及回滚／去重不重复计数。
- Git diff 空白检查通过。项目源码、编译类及 consumer JAR 已同步。
- Processing 已部署 JAR SHA-256：`e90b53e5dce3ec288c5352d5454607989df08813995d690740a61037d44c90d7`。
- 原 JAR 备份目录：`/opt/cs6650/processing/backups/stage-latency-20261110T045100Z`。部署后六台服务均 active，数据库 schema 不变。

## 时钟检查

以下为测试后 chrony tracking 的原始状态摘要。source-to-receive 依赖主机时钟同步；receive-to-sql 使用单调时钟，不依赖跨主机同步。

| 主机 | System time | Leap status |
|---|---|---|
| ingest-1 | 0.000001793 seconds fast of NTP time | Normal |
| rabbitmq | 0.000002653 seconds fast of NTP time | Normal |
| consumer | 0.000001962 seconds slow of NTP time | Normal |
| ingest-2 | 0.000001619 seconds fast of NTP time | Normal |
| ingest-4 | 0.000006029 seconds fast of NTP time | Normal |
| ingest-3 | 0.000001466 seconds slow of NTP time | Normal |

## 数据入口

- [两段指标 JSON](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/results.json)
- [两段指标 CSV](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/stage-metrics.csv)
- [consumer 最后一条完整指标日志](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/consumer-final-summary.log)
- [完整 client 输出](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/stage-timing-smoke-1000/client-output.log)
- [每条请求与 eventId](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/stage-timing-smoke-1000/swipe_metrics_smoke.csv)
- [逐个 eventId 核对](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/stage-timing-smoke-1000/event-id-verification.json)
- [部署与时钟状态](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/runtime-and-clocks.json)
- [本地构建及测试日志](/Users/lincai/Desktop/CS6650/Assignment2/performance/stage-latency-20261109/build-and-tests.log)

其余原始主机指标、每秒队列、运行配置和部署备份信息一并保存于此目录。未恢复 500K 压测。
