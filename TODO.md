# cn-test 待办与状态

> 更新时间：2026-12-07　基线：`e87b4a7`（已推送 `origin/dev-ht`）

## 一、当前状态结论

**工具本身正常，共 49 个用例。** 最近一次全量连 136 集群复跑（2026-12-03，迁模板后）：function 26 过 / 1 跳过（桩）/ 3 环境问题 / 1 进程消失（backpressureTest）；perf 3 过 / 1 环境问题。剩余失败全部指向服务端行为或环境，待 TLQ-CN 侧确认。

| 项 | 结果 |
|---|---|
| `mvn -o -q test` | 通过（37 个单测全绿，含用例注册一致性/排序校验） |
| 全量 run-batch（2026-12-03，136 集群） | function 26 SUCCESS / 1 SKIPPED / 3 FAILED（环境）/ 1 进程消失；perf 3 SUCCESS / 1 FAILED（环境） |
| 本轮改动复跑（2026-12-04，136 集群） | messageSeekTest 6/6 过（seekIndex 1/3/5、msgNum 6/10）、messageCompressionTest 4 种算法全过、subscribeTypeTest 6 条与 30 条×3 消费者均过 |
| 工作区 | 12-04 的 3 个提交与 12-07 的 `e87b4a7` 均已推送 `origin/dev-ht`；当前未提交的是 12-07 AMQP 默认交换机用例加固（`AotTestServiceImpl.java`、本文件、`README.md`），以及 `application.yml` 的本地改动（集群地址、界面切过的用例开关，不入提交） |

### 本轮改动（2026-12-04，已提交未推送）

| 文件 | 改动 |
|---|---|
| `BasicSendCases.java` | 新增 `messageCompressionTest`（消息压缩传输）：同一批 20 条×4KB 可压缩消息分别用不压缩 / 压缩（默认 LZ4，可选 ZLIB/ZSTD/SNAPPY）发送到对照主题，读取 Broker 主题统计 `bytesInCounter`，断言"内容逐条一致"且"压缩后入站字节 ≤ 1/minRatio（默认 2.0）"。136 集群实测：不压缩 82660B；LZ4 2669B（31.0x）、ZLIB 2808B（29.4x）、ZSTD 2592B（31.9x）、SNAPPY 6018B（13.7x） |
| `SubscribeCases.java` | `subscribeTypeTest` 的 Shared 子项补"按 MessageId 去重后条数 = 投递总数 = 发送数"，真正断言"同一条消息只被其中一个消费者消费"（原断言 `totalReceived >= count`，重复投递也会通过）。实测 30 条×3 消费者：投递 30、去重 30 |
| `SeekAndOrderCases.java` | `messageSeekTest` 在按位点回溯之后增加**按时间戳回溯**：`resetCursor(topic, sub, publishTime[目标消息])`，断言回溯首条 = 目标（或其后一条）、严格保序、后续消息完整重投。为此生产者改用关闭 batching 的 `createDelayProducer`（每条消息独占一个 entry，批消息会以整个 entry 为回溯粒度），时间目标取消息元数据里的 `publishTime`（不受测试机与 Broker 时钟偏差影响）。**实测注意**：回溯前必须等客户端的"分组确认"（毫秒级延迟批量发送）送达 Broker 并处理完，否则 `resetCursor` 与迟到的 ACK 竞争，重投会漏最后一条甚至全部不重投（加 500ms 结算等待后 6/6 稳定） |
| `application.yml`、`TlqcnProperties.java` | 新增开关 `enabled-message-compression-test` 与对应字段 `enabledMessageCompressionTest`。yml 里另有本地把 `service-url` / `service-http-url` 指到 136 集群的改动（以及界面切过的用例开关），未提交、保留在工作区 |
| `README.md` | 4.1 用例清单同步；第 10 节「新增一个用例」改为模板写法 |
| `TestCaseDescriptor.java`、`TestCaseRegistrationConsistencyTest.java` | 注册一致性校验补充"开关键 / 参数 cfg 路径必须能解析到 `TlqcnProperties` 的 Java 字段" |
| `TestCase.java`、`TestCaseMeta.java`、`TestCaseRegistry.java` + 9 个 function 用例类、`README.md` | 用例前端排列顺序按上次对话的 20 项功能覆盖检查清单重排：`@TestCase` 新增 `order`，注册表排序改为 分类 → order → key（`/api/test/cases` 顺序即页签卡片顺序，也是全选执行的调度顺序）。FUNCTION 页签前 18 个 = 清单顺序（同步/异步发送 10/20、广播 30、订阅模式 40、压缩 50、回溯 60、重试 70、过滤 80、TTL 90、死信 100、顺序 110/120、延时/定时 130/140、优先级 150、断线重连 160、国密 170/180），清单之外的 11 个扩展用例排在其后（200–300）；协议/压测页签未设 order，仍按 key 字母序。单测新增"同分类 order 不重复""排序遵循 order→key""FUNCTION 前 18 个与清单一致"三条校验 |

### 历史改动（2026-12-01，已提交）

| 文件 | 改动 |
|---|---|
| `SeekAndOrderCases.java` | orderMessageRetryTest 去掉 `receiverQueueSize(0)`（与 `receive(timeout)` 互斥，永远抛异常） |
| `SubscribeCases.java` | Failover 子项按"实际有消费计数的节点"识别活跃消费者再下线，不再硬编码 consumer_0；下线前等前半段送达、下线后等 1s 让备节点晋升 |
| `TtlDelayCases.java` | multiDelayConcurrentTest 新增"每条到达时间 ≥ 延迟档位 − 1.5s"校验（原只判数量+单调，是假阳性）；新增 `parseDelayLevel` |
| `TtlDelayCasesTest.java` | 新增，覆盖 `parseDelayLevel` |
| `application.yml` | Kafka `→ 10.10.22.133:9292`，AMQP `→ 10.10.22.133:5682`，MQTT `→ tcp://10.10.22.133:5684`（原均为 10.10.83.85） |

### 历史复跑结果（2026-12-01）

| 用例 | 修复前 | 修复后 | 说明 |
|---|---|---|---|
| orderMessageRetryTest | FAILED（客户端异常） | **SUCCESS** 4.7s | 序列 [0..5] 保序 |
| subscribeTypeTest | FAILED（Failover=false） | **SUCCESS** 10.7s | 四类订阅全部通过 |
| multiDelayConcurrentTest | SUCCESS（假阳性） | **FAILED**（正确识别） | 3s/6s 档 0.04s 即到达 → 服务端未按档位延迟 |
| gmMessageTest | FAILED（找不到 pem） | **SUCCESS** 0.7s | pem 复制到启动目录即可 |
| kotSyncSendTest / kotSimpleConsumerTest | FAILED（分不到分区） | **SUCCESS** 1.8s / 4.6s | 新地址 9292 生效 |
| aotDirect / Fanout / Topic | FAILED（握手超时） | **SUCCESS** | 新地址 5682 生效 |
| aotDefaultExchangeTest | FAILED | FAILED | 见下 A-3 |

## 二、剩余失败分类（全部服务端 / 环境侧，需 TLQ-CN 确认）

**A. TLQ-CN 本体（10.10.22.133:33054）**

1. **延迟/定时消息提前投递**：`deliverAfter(5s)` 0.00s 到达；`deliverAt(now+5s)` 立即到达；多档 3s/6s 档 0.04s 到达、9s 档 3.2s 到达。
   **已定论：测试机与 broker 时钟不同步**（两套集群 27256/6652 与 33054 现象一致，实际到达 ≈ max(0, 设定 − 6s)；已排除订阅模式——三处均为 Shared，也用 `enableBatching(false)` 实验排除了批处理）。不再排查；用例逻辑正确，校时后即可通过。
   附带改动：`FunctionTestSupport.createDelayProducer()` 显式关闭 batching，三个延迟/定时用例改用它（无害，保留）。
2. **属性过滤未生效**：messageFilterTest Tag / SQL92 订阅收到全部 6 条。
3. **AMQP 默认交换机：broker 处理层缺陷**（aotDefaultExchangeTest）。用独立探针（`target/equiv/amqp-probe/Probe2.java`，RabbitMQ Java Client 5.25，confirm + mandatory + ReturnListener）对 `10.10.22.133:5682/vhost1` 做最小化验证，结果：
   - 对照组正常：显式 direct 交换机 declare + bind + publish → **ACK**；consume → 收到 1 条；`confirmSelect` 本身正常。
   - **向 `""`（默认交换机）`basic.publish` → 既不 ack 也不 basic.return 也不 nack**，随后**该连接上所有 RPC 全部超时、close 失败、心跳丢失**——broker 端连接被卡死。
   - `exchange.declare(passive)` `""` → broker **不发任何 AMQP 关闭帧直接断 socket**（客户端 EOF）。
   - `queue1_default` 的任何 `queue.declare`（passive / durable / 非 durable）在**新连接**上也永久不回包——队列在 broker 侧处于卡死状态，需重启/清理。
   - 期望语义（RabbitMQ 0-9-1）：默认交换机对每个队列按队列名隐式绑定；`rk=队列名` 必须路由到该队列；不可路由时 `mandatory=true` 应回 `basic.return(312 NO_ROUTE)`；confirm 模式必须 ack/nack。
   - 结论：**服务端 AMQP handler 的默认交换机分支未实现且会把连接挂死**，属 broker bug，需 AMQP 协议处理层修复；修复前 `queue1_default` 需在 broker 侧清理。
   - 工具侧加固（**2026-12-07 已完成**，见下条）：`createConnection` 设 `channelRpcTimeout=5s`；默认交换机用例改用 confirm + mandatory + ReturnListener；资源关闭加上限，超时后带超时强制中断连接。
   - **2026-12-07 复测：卡死状态仍在（已持续 6 天）。** 独立探针（`target/probe/AqpProbe.java`，每步独立连接、3s 超时）对 `vhost1` 与 `default` 两个 vhost 验证：新建 / 删除其他队列 0.4s 内正常返回；`queue1_default` 的 passive / durable `queue.declare` 与 `queue.delete` 均不回包，客户端无法自行清理。AMQP 队列对应的底层 topic 为 `persistent://public/<vhost>/__amqp_queue__<队列名>`（管理端 `http://10.10.22.133:30857`），该 topic 的 stats / internalStats 正常（0 条消息），说明卡点在 AMQP 协议处理层而非存储层。按命名判断，133 上还留有 12-01 排查探针的残留（`__amqp_queue__probe_90733`、`__amqp_queue__probe2_24438`、`__amqp_queue__probe2_5702`、`__amqp_exchange__probe2_x_24738`、`__amqp_queue__queue1_default_probe_default`），建议服务端一并清理。
   - **换队列名复测（用例参数 `queue=queue2`，15:52 / 15:53 两个 vhost）**：`queue2_default` 声明正常，但向默认交换机 `""` 投递 10 条后消费端 0 条、队列内也无消息，该连接随后卡死（关闭两个通道各超时 10s，连接约 50s 后报 connection error），用例整体约 68s 后被看门狗熔断。结论：**默认交换机不投递 + 连接挂死**的缺陷仍在；与 `queue1_default` 不同，`queue2_default` 事后仍可正常声明 / 删除，换队列名只是把失败点从"声明超时"变成"0 条消费"，用例结论不变。
   - **工具侧加固后复测（2026-12-07 16:17，133 集群，vhost1）**：三个 AMQP 资源（两个通道 + 连接）的关闭各自最多等待 3s，超时即带超时强制中断连接（无参的 `connection.abort()` 内部是无超时且不可中断的等待，连接卡死时仍会卡住，必须用 `abort(timeout)`）。结果：默认配置（`queue1_default`）**5.5s** 失败，失败原因直接给出 `queue.declare` 超时；`queue=queue2` **11.3s** 失败（5s confirm 超时 + 3s 通道关闭超时 + 3s 中断），失败原因为"5000ms 内未收到 broker 的 publisher confirm"，不再被拖到 60s 看门狗；aotDirectExchangeTest 回归 0.85s 通过。用例结论仍是 FAIL，根因在服务端，本项只是让失败变快、原因更明确。
4. **gmTlsTest**：桩实现 SKIPPED，需 `tlqcn+ssl` 环境与国密双证书。

> 已解决：MQTT motSimpleTest 改到 `tcp://10.10.22.133:5684` 后 SUCCESS（10/10，QoS=1）。至此 48 个用例中仅剩 4 个服务端行为失败（delay / scheduled / filter / aotDefault）+ 1 个 SKIPPED 桩。

## 三、待办

### P1
1. 向 TLQ-CN 侧确认 A-2（属性过滤）、A-3（AMQP 默认交换机）；确认后决定修环境重跑还是用例降级为"仅度量"/POC 清单标注。延迟消息（A-1）为时钟不同步，测试机校时后重跑即可。
2. 真实容灾切换验证（failoverTest 目前只验证主备各自收发，未真正让主节点下线）。
3. ~~提交本轮改动（建议 `fix(cases): ...` 与 `chore(config): ...` 分两个 commit）~~ 已完成（2026-12-03 提交并推送 `2b6b090`、`3b00707`）。
4. 环境确认：136 集群 broker 返回 "Transactions are not enabled"，transactionTest / transactionRollbackTest 在 `enableTransaction(true).build()` 阶段阻塞至看门狗熔断；需服务端开启事务或换集群复跑。
5. backpressureTest（msgSize=32KB、60s 高压生产）在 smoke JVM 中运行约 2s 后进程直接消失（无 hs_err、stderr 为空），需单独排查是内存压力还是客户端 native 崩溃。

### P2 — 技术债
5. ~~rot/kot/mot/aot/jms 仍走"改共享配置 + 恢复"机制~~ 已完成（2026-12-03）：五个协议用例改为 `CaseParams` 显式传参、客户端按用例创建/关闭，`applyOverrideParams` 与各 Service 的 `refreshParams/startTest` 已删除；协议用例参数列表新增 `url`（JMS 为 broker/web service url）可在界面/REST 临时覆盖。待办：RocketMQ 环境恢复后复跑 rot 五个用例确认。
6. 国密 pem 密钥路径改绝对路径或 classpath 资源，避免受启动目录影响。
7. 功能用例消费者创建/关闭内联，可抽 `ConsumerHarness`（可选）。
7a. ~~function/perf 用例手写 logCaseStart/try-catch/logVerdict/logCaseEnd，逐步迁到 `CaseTemplate`~~ 已完成（2026-12-03）：function 10 个 Cases 类 28 个用例全部改为 `CaseTemplate.run(..., scope -> {...})`，用例体只保留步骤与判定，`scope.step/send/receive` 替代手工日志调用；桩用例通过 `scope.skip(reason)` 记为 SKIPPED（gmTlsTest）。perf 4 个用例改用 `PerfMetricsSupport.runPerfCase`（同一套"开始→用例体→判定→结束→异常兜底"与迟到判定守卫，横幅同时写生产/消费两份日志）。连 136 集群复跑：function 26 过 / 1 跳过（桩）/ 3 环境问题（transactionTest、transactionRollbackTest：服务端返回 "Transactions are not enabled"，`enableTransaction(true).build()` 阻塞至看门狗熔断；messageFilterTest：服务端过滤不生效）；backpressureTest 运行约 2s 后 smoke JVM 进程消失（无 hs_err、无 System.exit，待单独排查，与模板无关）。perf 4 个中 perfSyncTest / perfAsyncTest / perfS2cTest 过（各 600s），perfTxTest 与 transactionTest 同因服务端 "Transactions are not enabled" 阻塞至看门狗熔断（660s）。
8. perfS2cTest 结果 summary "关键数据"段重复拼接，小修。

### P3
9. 各协议补充用例（对照《测试用例覆盖与缺口分析》）。
10. `/api/connectivity/check` 纳入用例体系与报告。

## 四、验证入口速查

- 单测：`mvn -q -o test`；打包：`mvn -q -o package -DskipTests`；交付包：`.\package.ps1`（同步 `package\` 并生成 `target\cn-test-pkg.tar`）
- 等价性复跑：`target\equiv\compare-cases.ps1`（端口 18082）
- 冒烟启动（`target\smoke` 下，需先复制两个 pem 进去）：`java -jar ..\cn-test-0.0.1.jar --server.port=18085 --tlqcn.function-test-config.enabled=false --tlqcn.console.token=<token> --tlqcn.runner.result-dir=results`
- 单用例：`POST /api/test/run/{caseKey}` body `{"overrideParams":{...}}`；全量（不受开关限制）：`POST /api/test/run-batch` body `{"caseKeys":[...],"caseOverrides":{...}}`
- 查某次 run 的真实结果用 `GET /api/test/runs`；`GET /api/test/results` 会把持久化的历史结果一起返回，注意按时间区分
- 头 `X-Console-Token`；状态 `GET /api/test/status`（`isBusy`）
