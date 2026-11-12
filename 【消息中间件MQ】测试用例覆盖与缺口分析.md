# 【消息中间件 MQ】测试用例覆盖与缺口分析报告

- **对标规范文件**：`【消息中间件MQ】各测试项分值v1.0-TLQCN-1102.csv`
- **对标工程代码**：`cn-test`（分支：`dev-ht`）
- **分析时间**：2026-11-10

---

## 一、统计与覆盖概览

本测试套件共包含 **64 项**考核指标，累计权重 **100 分**。

| 模块分类 | 指标数量 | 总分值 | 已覆盖项数 (有) | 未覆盖项数 (没有) | 覆盖率 (按项数) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **一、功能测试** | 36 | 51 分 | 21 项 | 15 项 | 58.3% |
| **二、部署模式测试** | 3 | 5 分 | 0 项 | 3 项 | 0.0% |
| **三、高可用测试** | 4 | 8 分 | 1 项 | 3 项 | 25.0% |
| **四、安全性测试** | 3 | 5 分 | 1 项 | 2 项 | 33.3% |
| **五、运维监控** | 5 | 8 分 | 0 项 | 5 项 | 0.0% |
| **六、高级功能** | 7 | 11 分 | 2 项 | 5 项 | 28.6% |
| **七、性能测试** | 6 | 12 分 | 3 项 | 3 项 | 50.0% |
| **合计** | **64** | **100 分** | **28 项** | **36 项** | **43.75%** |

> **注**：
> 1. 部分未覆盖项属于**运维部署注入、平台控制台 UI、Prometheus 告警平台**范畴，通常不属于客户端应用自动化测试用例范围。
> 2. 属于纯客户端业务收发/压测代码层面的缺失项（如单向发送、分区顺序、事务回滚、死信重投、端到端延迟统计等）可在后续重点补充。

---

## 二、详细指标逐项分析表（全量 64 项）

### 1. 功能测试（合计 36 项，51 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 1 | 3.1 | 普通消息发送消费 | 2 | 发送10000条，校验消费数量与内容无丢失重复 | **有** | 调用 [`FunctionTestServiceImpl.syncSendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L172) |
| 2 | 3.2 | 同步发送 | 2 | send 同步发送，正确返回 msgId、queueOffset | **有** | 调用 [`FunctionTestServiceImpl.syncSendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L172) 或 [`RotTestServiceImpl.syncSendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java#L78) |
| 3 | 3.3 | 异步发送 | 2 | send+SendCallback 异步回调发送，全部 onSuccess | **有** | 调用 [`FunctionTestServiceImpl.asyncSendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L227) 或 [`RotTestServiceImpl.asyncSendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java#L129) |
| 4 | 3.4 | 单向发送 | 1 | sendOneway 单向发送，耗时<1ms，消费端收到 | **有** | 调用 [`FunctionTestServiceImpl.onewaySendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（TLQ-CN 原生非阻塞单向发送）与 [`RotTestServiceImpl.onewaySendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java)（RocketMQ 原生 `sendOneway`） |
| 5 | 3.5 | 消息体大小边界 | 2 | 128B~10MB 发送，超限返回明确错误 | **有** | 调用 [`FunctionTestServiceImpl.maxMessageSizeRejectTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L1269)（动态配置 maxMessageSize 并断言超长拒绝） |
| 6 | 3.6 | 全局顺序消息 | 2 | 单队列 Topic，1-10000 序号严格保序 | **有** | 调用 [`FunctionTestServiceImpl.messageOrderTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L665)（非分区单队列 Exclusive 订阅测试） |
| 7 | 3.7 | 分区顺序消息 | 2 | 同 Key 路由同一队列保序，不同 Key 无序 | **有** | 调用 [`FunctionTestServiceImpl.partitionOrderTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（多 Key 发往分区 Topic，Key_Shared 顺序消费，同 Key 严格递增） |
| 8 | 3.8 | 顺序消息失败重试 | 1 | 消费失败 RECONSUME_LATER，重试不破坏顺序 | **有** | 调用 [`FunctionTestServiceImpl.orderMessageRetryTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（模拟指定顺序消息失败后 negativeAcknowledge 重试，最终消费顺序严格不变） |
| 9 | 3.9 | 固定级别延迟消息 | 2 | 设置 delayLevel (如10s)，按时投递，误差±1s | **有** | 调用 [`FunctionTestServiceImpl.delayMessageTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L609)（使用 `deliverAfter` 延时交付） |
| 10 | 3.10 | 多延迟级别并发消息 | 1 | 5s/10s/30s 三组并发发送，按各自延迟先后投递 | **有** | 调用 [`FunctionTestServiceImpl.multiDelayConcurrentTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（并发发送 5s/10s/20s 多档延迟消息，验证按各自时间先后到达且互不干扰） |
| 11 | 3.11 | 事务消息‑提交半消息 | 2 | 半消息本地事务 COMMIT 后消息可见 | **有** | 调用 [`FunctionTestServiceImpl.transactionTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L830) 中的 `txn.commit()` 测试链路 |
| 12 | 3.12 | 事务消息‑回滚半消息 | 2 | 半消息本地事务 ROLLBACK，消费端 30s 收不到 | **有** | 调用 [`FunctionTestServiceImpl.transactionRollbackTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（发送半消息后显式 `txn.abort()` 回滚，验证消费端等待超时不可见） |
| 13 | 3.13 | 事务消息‑状态回查 | 1 | 本地事务 UNKNOWN，Broker 触发回查后 COMMIT 可消费 | **没有** | 未实现事务状态反向回查监听器 `checkLocalTransaction` |
| 14 | 3.14 | 事务消息‑回查超时次数 | 1 | 持续 UNKNOWN 达到最大次数执行丢弃/预设策略 | **没有** | 无事务回查超时次数策略用例 |
| 15 | 3.15 | 集群消费模式 | 2 | 多实例分摊消费，每条消息仅被一个实例消费 | **有** | 调用 [`FunctionTestServiceImpl.subscribeTypeTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L290)（Shared 订阅）或 [`RotTestServiceImpl.consumerPushTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java#L292) |
| 16 | 3.16 | 广播消费模式 | 1 | 同组全部实例均收到全量消息 | **有** | 调用 [`FunctionTestServiceImpl.broadcastConsumeTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L471)（多 Reader 独立全量消费） |
| 17 | 3.17 | Tag 消息过滤 | 1 | 发送 TagA/TagB，仅消费订阅的 TagA | **有** | 调用 [`FunctionTestServiceImpl.messageFilterTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L357) 及 [`RotTestServiceImpl.consumerPushTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java#L292) |
| 18 | 3.18 | SQL92 属性过滤 | 1 | SQL92 表达式过滤属性（如 age>30） | **有** | 调用 [`FunctionTestServiceImpl.messageFilterTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L357)（校验 `TLQ_CN_SQL92_FILTER_EXPRESSION`） |
| 19 | 3.19 | 消费失败消息重试 | 2 | 消费失败 RECONSUME_LATER，阶梯重试 | **有** | 调用 [`FunctionTestServiceImpl.consumerRetryTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（模拟前2次业务消费失败 negativeAcknowledge，第3次成功并确认停止重试） |
| 20 | 3.20 | 死信队列 DLQ | 1 | 达最大重试次数转入 `%DLQ_xxx` 队列 | **有** | 调用 [`FunctionTestServiceImpl.deadLetterQueueTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L533) |
| 21 | 3.21 | 死信消息重新投递 | 1 | DLQ 消息支持重新投送到原 Topic 消费 | **没有** | 代码仅校验了死信入队，未实现取出死信重投原 Topic 的用例 |
| 22 | 3.22 | 重置消费位点 | 1 | 按时间或位点重置，回溯重新消费历史消息 | **有** | 调用 [`FunctionTestServiceImpl.messageSeekTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L419)（使用 `resetCursor` 重置游标） |
| 23 | 3.23 | 同步刷盘可靠性 | 2 | SYNC_FLUSH 模式 kill-9 重启不丢消息 | **没有** | 需服务端配置 SYNC_FLUSH 并结合进程 kill 验证，无对应代码 |
| 24 | 3.24 | 异步刷盘可靠性 | 1 | ASYNC_FLUSH 模式观察缓冲区丢失情况 | **没有** | 无对应测试用例代码 |
| 25 | 3.25 | 主从同步复制可靠性 | 2 | 1主1从同步复制，kill-9 Master 升主数据完整 | **没有** | 无杀节点验证主从数据一致性的测试用例 |
| 26 | 3.26 | 消息幂等能力 | 1 | MessageKey 标识，业务层去重消费 | **有** | 调用 [`FunctionTestServiceImpl.messageIdempotentTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java)（通过 MessageKey 标识，模拟重复投递，业务层基于 Key 防重表精准识别并完成幂等拦截） |
| 27 | 3.27 | 按 MessageId 查询消息 | 1 | 通过 MsgId 查询消息详情与存储 Broker | **没有** | 无调用查询接口的测试代码 |
| 28 | 3.28 | 按 MessageKey 查询消息 | 1 | 根据业务 Key 批量查询消息列表 | **没有** | 无按 Key 查询消息列表的代码 |
| 29 | 3.29 | 按时间范围查询消息 | 1 | 指定 T_start-T_end 查询消息集合 | **没有** | 无按时间范围查询消息列表的代码 |
| 30 | 3.30 | 消息全链路轨迹追踪 | 1 | 开启 enableMsgTrace 查询轨迹链路 | **没有** | 无消息轨迹采集与查询测试代码 |
| 31 | 3.31 | Topic&ConsumerGroup 管理 | 1 | 管理接口增删查 Topic/Group，查看位点积压 | **没有** | 底层仅在辅助方法调用了创建/删除 Topic，无专门的完整增删查管与积压查看的独立测试用例 |
| 32 | 3.32 | ACL 发送消费权限管控 | 1 | 鉴权管控，无权限用户返回错误码 | **没有** | 无测试非法账号/权限不足被拦截的用例代码 |
| 33 | 3.33 | RocketMQ 原生 SDK 兼容 | 2 | 原生 DefaultMQProducer/Consumer 无缝直连 | **有** | 调用 [`RotTestServiceImpl`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java)（原生 RocketMQ 客户端直连收发） |
| 34 | 3.34 | 多编程语言 SDK 支持 | 1 | 提供 Go、Python、C++ 客户端收发 | **没有** | 当前工程为纯 Java，无 Go/Python/C++ 客户端用例代码 |
| 35 | 3.35 | SpringBoot Starter 兼容 | 2 | `rocketmq-spring-boot-starter` 注解/模板收发 | **没有** | 工程未引入 Starter 依赖，无对应测试代码 |
| 36 | 3.36 | 配置项兼容 | 1 | 标准 yml 配置识别生效，对齐 4.7.1 | **没有** | 无配置项兼容性校验用例 |

---

### 2. 部署模式测试（合计 3 项，5 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 37 | 4.1 | 集群模式部署 | 2 | 部署集群，验证收发可用 | **没有** | 属环境运维部署项，客户端代码无自动化用例 |
| 38 | 4.2 | 主从模式部署 | 2 | 部署主从，验证收发可用 | **没有** | 属环境运维部署项，客户端代码无自动化用例 |
| 39 | 4.3 | 最大连接数配置限制 | 1 | 超出 max-client-num 拒绝新连接 | **没有** | 无并发创建大量连接直至被拦截拒绝的测试用例 |

---

### 3. 高可用测试（合计 4 项，8 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 40 | 5.1 | 节点故障自动切换 | 2 | kill -9 Broker，故障检测<5s，切换<30s 业务不中断 | **没有** | 现有 [`FunctionTestServiceImpl.failoverTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L765) 仅测试主备订阅复制，无 kill -9 故障注入与切换时延检测用例 |
| 41 | 5.2 | 集群在线扩缩容 | 2 | 在线新增 Broker 节点，压测消息不中断 | **没有** | 属集群运维操作，无对应测试代码 |
| 42 | 5.3 | 消费端积压 / 流量积压机制 | 1 | 消费积压时自动触发生产端流量控制与限流 | **有** | 调用 [`FunctionTestServiceImpl.backpressureTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L1442)（慢消费积压下验证 Producer 阻塞限流与堆内存防 OOM） |
| 43 | 5.4 | 消息持久化 | 3 | Broker 重启后消息不丢，支持开关 | **没有** | 需服务端重启验证，代码中无自动化测试用例 |

---

### 4. 安全性测试（合计 3 项，5 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 44 | 6.1 | 账号认证 + IP 白名单 | 2 | 非法账号 / 非白名单 IP 拒绝接入 | **没有** | 无测试非法连接被拒绝的用例代码 |
| 45 | 6.2 | 高危操作管控 | 1 | 禁用删除、清空等高危接口 | **没有** | 无测试管理端高危接口被禁用的用例代码 |
| 46 | 6.3 | SSL/TLS 传输加密 | 2 | 开启 SSL/TLS 加密传输收发消息 | **有** | 调用 [`FunctionTestServiceImpl.gmTlsTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L740)（基于 Kona SSL 的国密 TLS 通道加密传输测试） |

---

### 5. 运维监控（合计 5 项，8 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 47 | 7.1 | Web 控制台功能 | 3 | 控制台页面完整操作与展示 | **没有** | 属 Web UI 管理端功能，非代码用例 |
| 48 | 7.2 | 监控指标与告警 | 2 | TPS、延迟、积压监控与阈值告警 | **没有** | 属监控告警中间件配置，非客户端代码用例 |
| 49 | 7.3 | 运行日志管理 | 1 | 服务端日志完整、支持检索 | **没有** | 属服务端日志规范检查，非客户端代码用例 |
| 50 | 7.4 | 客户端 & 消费位点监控 | 1 | 控制台查看客户端列表与消费位点 | **没有** | 属控制台展示验证，非客户端代码用例 |
| 51 | 7.5 | 可观测性集成 | 1 | 对接 Prometheus 采集指标 | **没有** | 属 Prometheus 监控集成验证，非客户端代码用例 |

---

### 6. 高级功能（合计 7 项，11 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 52 | 8.1 | 版本升级、补丁回退 | 2 | 版本升级与回退流程正常 | **没有** | 属平台运维操作，无对应自动化测试代码 |
| 53 | 8.2 | 数据灾备同步 | 2 | 全量/增量灾备同步验证 | **没有** | 属灾备子系统验证，无对应代码 |
| 54 | 8.3 | 同城双活 | 2 | 双活集群策略同步与监控 | **没有** | 属同城双活架构方案验证，无对应代码 |
| 55 | 8.4 | 备份策略与恢复记录 | 2 | 创建备份策略并执行恢复 | **没有** | 属平台备份管理功能，无对应代码 |
| 56 | 8.5 | 按时间位点回溯消费 | 1 | 指定时间位点回溯消费历史消息 | **有** | 调用 [`FunctionTestServiceImpl.messageSeekTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L419)（重置游标重新消费） |
| 57 | 8.6 | 任意时间定时消息 | 1 | 指定未来任意时间戳投递，误差≤1s | **有** | 调用 [`FunctionTestServiceImpl.scheduledMessageTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java#L634)（使用 `.deliverAt(timestamp)` 精确指定时间点） |
| 58 | 8.7 | 参数配置与版本回滚 | 1 | 配置克隆编辑、版本对比与回滚 | **没有** | 属配置中心能力验证，无对应测试代码 |

---

### 7. 性能测试（合计 6 项，12 分）

| 序号 | 标题序号 | 最终指标项 | 权重 | 测试依据与达标值 | 代码覆盖 | 对应调用用例 / 缺失说明 |
| :---: | :---: | :--- | :---: | :--- | :---: | :--- |
| 59 | 9.1 | 纯发送吞吐量 | 2 | 单 Topic 同步/异步、多体大小、多线程压测 TPS | **有** | 调用 [`PerfTestServiceImpl.syncPerfTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/PerfTestServiceImpl.java#L203) 与 [`asyncPerfTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/PerfTestServiceImpl.java#L255) |
| 60 | 9.2 | 收发平衡极限吞吐量 | 2 | Producer+Consumer 同时并发寻找积压拐点 TPS | **有** | 调用 [`PerfTestServiceImpl.startTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/PerfTestServiceImpl.java#L122)（配合 `perf-case-configs` 发送端+消费端并发执行） |
| 61 | 9.3 | 端到端 S2C 延迟 | 2 | 消息体嵌入时间戳，统计平均与 P99 延迟 (<15ms) | **没有** | 现有压测仅统计 TPS 与 MB/s，未将时间戳打入 Body 计算端到端耗时与 P99 分位数 |
| 62 | 9.4 | 多 Topic 并发衰减 | 2 | 1/10/50/100 Topic 并发压测与 TPS 衰减比 | **没有** | 现有压测仅固定在单个 Topic 上执行，无多 Topic 梯度并发用例 |
| 63 | 9.5 | 顺序、事务消息性能 | 2 | 顺序/事务消息吞吐量及相对于普通消息的衰减比 | **有** | 调用 [`PerfTestServiceImpl.txPerfTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/PerfTestServiceImpl.java)（已补充事务消息专属生产提交压测代码，支持多线程高并发事务提交、吞吐量及 Avg/P99 延迟统计） |
| 64 | 9.6 | 长时间稳定性 24h | 2 | 70% 负载持续 24h，采集 TPS 波动与资源监控 | **没有** | 虽然修改配置文件持续时长可压测 24h，但无按 5 分钟定时采样、计算 TPS 波动率 (<5%) 的自动化长稳评估用例 |

---

## 三、代码补充建议（按优先级与工程实施度排序）

若后续需要进一步提高测试覆盖度并支撑 POC 评审，建议按以下梯队补充代码：

### 第一梯队（纯客户端业务代码，已全部完成落地与充分性加固）
1. [x] **单向发送 (`sendOneway`)**：已在 [`RotTestServiceImpl.onewaySendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/RotTestServiceImpl.java) 与 [`FunctionTestServiceImpl.onewaySendTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java) 中完成落地（对应 3.4）。
2. [x] **分区顺序消息**：已在 [`FunctionTestServiceImpl.partitionOrderTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java) 实现多 Key 发往分区 Topic，校验同 Key 严格保序递增（对应 3.7）。
3. [x] **消费重试代码填充**：已在 [`FunctionTestServiceImpl.consumerRetryTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java) 落地模拟前 2 次业务消费失败并在第 3 次成功确认（对应 3.19）。
4. [x] **事务回滚用例**：已在 [`FunctionTestServiceImpl.transactionRollbackTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java) 显式调用 `txn.abort()` 并验证消费端不可见（对应 3.12）。
5. [x] **多延迟并发投递**：已在 [`FunctionTestServiceImpl.multiDelayConcurrentTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/FunctionTestServiceImpl.java) 完成 5s/10s/20s 并发延迟测试（对应 3.10）。
6. [x] **多协议充分性验证加固**：针对 AMQP、Kafka、MQTT、JMS、RocketMQ 的 16 项协议用例完成了防伪改造（双队列广播、负向过滤反证、倒置分配时序、跨客户端隔离、位点锁定等），详见技术文档 [`docs/03-多协议测试功能充分性审查与加固优化文档.md`](file:///D:/Tongtech_data/02-data/cn-test/docs/03-多协议测试功能充分性审查与加固优化文档.md)。

### 第二梯队（性能统计完善）
1. **端到端延迟统计 (S2C RT)**：在压测消息体中嵌入生产者纳秒级时间戳，消费端取出计算差值，并在每秒/采样周期内统计平均时延与 P99 延迟（对应 9.3）。
2. **多 Topic 并发性能**：改造压测生成器支持配置 Topic 列表（1、10、50、100），统计多 Topic 下的总吞吐与衰减比（对应 9.4）。
3. [x] **顺序与事务压测**：已在 [`PerfTestServiceImpl.txPerfTest()`](file:///D:/Tongtech_data/02-data/cn-test/src/main/java/com/tongtech/cntest/service/PerfTestServiceImpl.java) 补充事务消息专属生产提交压测分支（对应 9.5）。

### 第三梯队（需配合服务端平台或运维配合）
1. **管理 API / 消息查询**：通过 Admin API 或 REST API 实现根据 MsgId、MessageKey、时间段查询消息（对应 3.27~3.29, 3.31）。
2. **RocketMQ Starter 测试**：在子模块或新工程中引入 `rocketmq-spring-boot-starter` 验证注解收发（对应 3.35）。
3. **故障注入类**：kill -9 节点检测主备切换、主从复制一致性（对应 5.1, 3.25）。
