# TLQ-CN 测试平台 (cn-test) 技术文档

## 1. 项目概述

`cn-test` 是针对东方通云原生消息中间件（**TongLINK/Q Cloud-Native，简称 TLQ-CN**）构建的自动化功能验证、性能基准压测以及多协议生态兼容性测试套件。

- **统一调度器**（`TestRunnerService`）：所有用例（功能 / 协议 / 压测）经同一链路执行，带结果登记、看门狗超时熔断、失败重跑、临时参数快照恢复。
- **Web 控制台**（`http://<host>:8081/`）：用例看板、参数临时覆盖、全局配置编辑、连通性预检、实时日志、报告导出。
- **结果落盘与报告**：每次调度为一个 Run（含环境快照），结果持久化到 `results/results.json`，可导出 Markdown / HTML 报告。

### 核心技术栈
- **开发语言 & 基础框架**：Java 17、Spring Boot 3.3.0、Lombok
- **TLQ-CN 原生客户端**：`tlqcn-client-all` (10.0.5.0)、`tlqcn-client-gm` (10.0.5.0)
- **国密与安全通信**：Tencent Kona Suite (`kona-crypto`, `kona-pkix`, `kona-ssl`, `kona-provider` 1.0.9)
- **多协议适配客户端**：
  - **RocketMQ (Rot)**：`rocketmq-client` 5.3.1、`rocketmq-client-java` 5.0.7
  - **AMQP / RabbitMQ (Aot)**：`amqp-client` 5.25.0
  - **Kafka (Kot)**：`kafka-clients` 3.2.0
  - **MQTT (Mot)**：`org.eclipse.paho.client.mqttv3` 1.2.5
  - **JMS (Jms)**：`tlqcn-jms-all` 10.0.5.0
- **文档与监控**：SpringDoc OpenAPI 2.0.4、Logback 多通道 Marker 日志隔离

---

## 2. 项目目录结构

```text
cn-test/
├── package.ps1                           # 交付包一键打包脚本（产物：package\ 与 target\cn-test-pkg.tar）
├── pom.xml                               # Maven 依赖与分离式打包配置
├── gm_PrivateKey.pem / gm_PublicKey.pem  # 国密 SM2 公私钥（测试用）
├── docs/                                 # 设计说明、POC 用例覆盖分析、多协议充分性评审
├── results/                              # 运行后生成：results.json（结果落盘，重启可恢复）
└── src/
    ├── main/
    │   ├── java/com/tongtech/cntest/
    │   │   ├── CnTestApplication.java        # Spring Boot 启动主类
    │   │   ├── config/                       # TlqcnProperties 配置映射、客户端 Bean、控制台鉴权过滤器
    │   │   ├── controller/                   # REST 接口：用例执行、配置、日志、连通性预检、报告
    │   │   ├── model/                        # TestCaseMeta / TestResult / TestRun 等模型
    │   │   ├── registry/                     # TestResultRegistry（状态与结果）+ JSON 落盘
    │   │   ├── report/                       # TestReportService（Markdown / HTML 报告）
    │   │   ├── runner/                       # TestRunnerService 调度器 + TestCaseRegistry 注解扫描
    │   │   │   └── annotation/               # @TestCase / @Param / CaseCategory（用例声明）
    │   │   ├── service/                      # 各协议测试逻辑实现（api/ 下为接口）
    │   │   │   ├── function/                 # 原生功能：FunctionTestSupport + 9 个按主题拆分的用例类
    │   │   │   └── perf/                    # 压测：PerfMetricsSupport / PerfTestSupport + 4 个用例类
    │   │   ├── start/FunctionTestStarter.java# ApplicationReadyEvent → 委托调度器做启动自跑
    │   │   └── utils/                        # TestLogHelper、CaseContext、YamlConfigHelper、PriorityUtil 等
    │   └── resources/
    │       ├── application.yml               # 全局测试参数与开关
    │       ├── logback-spring.xml            # 基于 Marker 的分流日志
    │       └── static/index.html             # Web 控制台（单文件）
    └── test/java/                            # 单元测试：调度器看门狗/判定/参数恢复、报告、配置工具
```

---

## 3. 执行模型（重要）

```
启动自跑 / 控制台 / REST ──► TestRunnerService ──► dispatcher 线程（逐用例）
                                                   │  绑定 CaseContext，应用临时参数(快照)
                                                   ▼
                                            worker 线程执行 dispatchCase()
                                                   │  用例内部 logVerdict() 写入 CaseContext
                                                   ▼
                                   聚合判定 → TestResultRegistry 落账 → results.json
                                                   │
                                                   └─ finally：解除上下文、恢复临时参数
```

**判定规则**（`TestRunnerService.finishCase`）：
- 用例内所有 `logVerdict` 取 **AND**，任一失败即 FAILED；摘要取最后一条并附失败条数与关键数据。
- **未产出任何判定 → FAILED**（防止桩用例 / 断言未执行被误记为通过）。
- `logSkipped()` → **SKIPPED**（桩用例或环境不满足，不计入通过，也不进入失败重跑）。
- 用例抛异常或超过看门狗时限 → FAILED。

**看门狗时限** = `max(tlqcn.runner.watchdog-timeout-sec, 按用例参数估算的固有等待)`；含 TTL / 延时 / 重试 / 容灾切换 / 背压的用例会自动放宽；界面显式传 `watchdogTimeoutSec` 时以界面为准。压测用例时限 = 压测时长 + 60s。

**临时参数**：控制台输入框中的值仅对本次执行生效，执行结束自动恢复全局配置；**空白值视为未填写，不覆盖默认值**。失败重跑（`run-failed`）会沿用首次执行时的临时参数。

**Run**：每次调度（单用例 / 批量 / 全部开启 / 启动自跑 / 失败重跑）生成一个 Run（`runId` 形如 `20261201-102737-001`），记录触发方式、计划用例、通过/失败/跳过/未执行计数与环境快照（集群地址、各协议入口、主机、JDK；不含 token/密码）。

---

## 4. 核心功能与测试模块

### 4.1 TLQ-CN 原生功能测试 (`service/function/`)
按主题拆分为 9 个 `@Component` 用例类（`BasicSendCases`、`SubscribeCases`、`SeekAndOrderCases`、`TtlDelayCases`、`RetryAckCases`、`GmCases`、`TransactionCases`、`FailoverCases`、`LimitsCases`），共享抽象基类 `FunctionTestSupport`（客户端/管理端、配置→运行参数、topic 清理）。用例方法签名统一为 `void xxx(CaseParams p)`，首句 `prepare(p)` 读取生效参数，**不再修改共享配置对象**。
1. **基础消息收发**：同步发送、异步回调发送、单向发送、批量发送。
2. **消费与订阅模型**：订阅类型（`Exclusive` / `Shared` / `Failover` / `Key_Shared`）、广播消费、手动 ACK/NACK、无活跃连接非持久订阅自动删除。
3. **高级消息特性**：属性过滤、Seek 回溯、TTL、死信队列、消费者重试、延迟/多档延时并发、定时消息、分区顺序、顺序消息失败重试、优先级队列、幂等、分布式事务与回滚。
4. **安全与国密**：SM2/SM4 消息体加解密 (`gmMessageTest`)；`gmTlsTest` **当前为桩实现，记为 SKIPPED**，需配置 `tlqcn+ssl` 服务地址与国密双证书环境后才具备真实验证条件。
5. **高可用容灾**：`failoverTest` 通过强制切换验证备集群可收发（切换参数取自 `tlqcn.client.failover-config`）。
6. **边界保护与稳定性**：超大消息拒绝 (`maxMessageSizeRejectTest`)、背压与内存防护 (`backpressureTest`，参数取自 `backpressure-test-config`)。

### 4.2 多协议兼容适配测试
- **Rot (RocketMQ on TLQ)**：同步 / 异步 / 单向发送、Push / Pull 消费、Tag 过滤。
- **Aot (AMQP on TLQ)**：Default / Direct / Fanout / Topic 交换机路由与绑定。
- **Kot (Kafka on TLQ)**：分区生产与 Simple Consumer 拉取。
- **Mot (MQTT on TLQ)**：QoS 0/1/2 发布与订阅。
- **Jms (JMS on TLQ)**：JMS 1.1 / 2.0 规范 P2P 与 Pub/Sub。

### 4.3 性能压力测试 (`service/perf/`)
- 4 个用例类 `PerfSyncCases` / `PerfAsyncCases` / `PerfS2cCases` / `PerfTxCases`，继承 `PerfTestSupport`（配置、客户端重建、生产者/消费者创建与关闭、周期指标报告线程、topic 清理）→ `PerfMetricsSupport`（进程级计数器、限流采样、生产/消费双日志横幅）。
- 矩阵化用例（生产者数、消费者数、分区数、包体大小、同步/异步、发后消费等）。
- 周期上报吞吐（`msg/s`, `MB/s`）与 Avg/P99 时延；每个压测用例作为普通用例在控制台 / 启动自跑 / REST 统一触发并落账（原独立 `cron` 定时入口已移除）。

---

## 5. 配置说明 (`application.yml`，前缀 `tlqcn`)

> 配置键一律使用**小写短横线**（如 `rot-test-config`、`aot-test-config`）。控制台「全局配置」保存后会回写到 `config/application.yml`（生产）或 `src/main/resources/application.yml`（开发，从 classpath 运行时）。

### 5.1 调度与控制台
```yaml
tlqcn:
  runner:
    watchdog-timeout-sec: 60      # 全局看门狗时限（含固有等待的用例会自动放宽）
    result-dir: results           # 结果落盘目录（results.json）
    max-history-size: 200         # 历史记录保留条数
  console:
    token: ""                     # 控制台访问令牌；留空=不鉴权。配置后所有 /api/** 需携带 X-Console-Token
```

### 5.2 连接与客户端 (`tlqcn.client`)
```yaml
  client:
    service-url: tlqcn://10.10.22.133:33054          # TLQ-CN 服务地址
    service-http-url: http://10.10.22.133:30857      # 管理地址（TlqcnAdmin 创建/清理 Topic）
    authentication:
      enabled: false
      token:
    failover-config:                                 # 主备容灾（failoverTest 读取）
      primary-url: tlqcn://...
      secondary-url: tlqcn://...
      delay: 30
      switch-back-delay: 60
      check-interval: 2000
      check-topic: "persistent://public/default/check_topic"
```

### 5.3 原生功能测试 (`tlqcn.function-test-config`)
每个用例一个开关，`enabled` 为模块总开关（启动自跑时生效；控制台可单独执行任一已开启用例）。`topic` / `msg-num` / `consumer-num` / `topic-partition-num` 为**所有功能用例共享的默认参数**，代码不再硬编码覆盖。
```yaml
  function-test-config:
    enabled: true
    topic: "persistent://public/default/testTopic7"
    public-key-path: gm_PublicKey.pem
    private-key-path: gm_PrivateKey.pem
    consumer-num: 1
    topic-partition-num: 3
    msg-num: 500
    enabled-sync-send-test: false
    enabled-async-send-test: false
    enabled-oneway-send-test: false
    enabled-subscribe-type-test: false
    enabled-message-filter-test: true
    enabled-message-seek-test: false
    enabled-broadcast-consume-test: false
    enabled-message-ttl-test: false
    enabled-dead-letter-queue-test: false
    enabled-consumer-retry-test: false
    enabled-delay-message-test: false
    enabled-multi-delay-concurrent-test: false
    enabled-scheduled-message-test: false
    enabled-message-order-test: false
    enabled-partition-order-test: false
    enabled-order-message-retry-test: true
    enabled-message-idempotent-test: true
    enabled-gm-message-test: true
    enabled-gm-tls-test: true                      # 桩用例，执行结果为 SKIPPED
    enabled-message-priority-test: true
    enabled-failover-test: false
    enabled-transaction-test: false
    enabled-transaction-rollback-test: false
    enabled-batch-send-test: false
    enabled-manual-ack-test: true
    enabled-auto-delete-sub-test: true
    enabled-max-message-size-reject-test: true
    enabled-backpressure-test: false
    backpressure-test-config:                      # 背压用例参数唯一来源
      max-pending-messages: 50
      msg-size: 32768
      test-duration-ms: 60000
      slow-consume-sleep-ms: 200
      receiver-queue-size: 10
      heap-growth-limit-mb: 128
      heap-max-usage-ratio: 0.80
      block-if-queue-full: true
      send-timeout-sec: 30
      heap-sample-interval-ms: 2000
      block-threshold-ms: 100
      avg-send-cost-threshold-ms: 50
```

### 5.4 多协议适配测试
```yaml
  rot-test-config:            # RocketMQ
    enabled: true
    url: 10.10.22.162:30779;10.10.22.162:30780
    topic: test1
    producer-group: group1
    consumer-group: group1
    tag: ""
    msg-num: 20
    enabled-sync-send-test / enabled-async-send-test / enabled-oneway-send-test
    enabled-consumer-pull-test / enabled-consumer-push-test

  aot-test-config:            # AMQP
    enabled: true
    url: 10.10.83.85:5682
    virtual-host: vhost1
    username / password
    exchange-name / queue-name / routing-keys
    topic / msg-num
    enabled-default-exchange-test / enabled-direct-exchange-test
    enabled-fanout-exchange-test / enabled-topic-exchange-test

  kot-test-config:            # Kafka
    enabled: true
    url: 10.10.83.85:9092
    topic / msg-num
    enabled-sync-send-test / enabled-simple-consumer-test

  mot-test-config:            # MQTT
    enabled: true
    url: tcp://10.10.83.85:5684
    topic / msg-num / qos
    enabled-simple-test

  jms-test-config:            # JMS
    enabled: false
    broker-service-url: pulsar://...
    web-service-url: http://...
    topic / msg-num
    enabled-jms1-p2p-test / enabled-jms1-pub-sub-test / enabled-jms2-p2p-test / enabled-jms2-pub-sub-test
```

### 5.5 性能压测 (`tlqcn.perf-param-configs` & `perf-case-configs`)
```yaml
  perf-param-configs:
    enabled: false
    topic: "persistent://public/default/perf_topic"
    enable-perf-sync-test: true
    enable-perf-async-test: true
    batching-max-publish-delay: 10
    batching-max-messages: 1000
    test-time-per-case: 600000        # 单用例运行时长（毫秒），控制台可用 testTimePerCase 临时覆盖
    log-interval: 10000
    case-interval: 60000
    close-time: 600000
  perf-case-configs:                  # 每项一组压测矩阵
    - producer-num: 1
      consumer-num: 1
      topic-partition-num: 1
      msg-size: 8
      per-producer-thread-num: 1
      consume-after-send: false
      sync-ack: false
```

---

## 6. 使用方式

### 6.1 编译与运行
环境：**JDK 17**、**Maven 3.8+**（内网需可解析 `tlqcn-*` 依赖）。

```bash
# 本地运行
./mvnw spring-boot:run

# 单元测试（不依赖真实集群）
./mvnw test

# 分离式打包：依赖 → lib/，配置 → resources-application/
mvn clean package -DskipTests
java -Xms1g -Xmx2g -Dloader.path=lib/ -jar cn-test-0.0.1.jar

# 交付包一键打包（Windows）：编译 → 同步 package\（thin jar + lib + 外置配置 + 密钥 + usage.md）→ target\cn-test-pkg.tar
.\package.ps1            # -SkipBuild 仅重新同步；-NoTar 不生成 tar
```

### 6.2 控制台
浏览器打开 `http://<host>:8081/`（默认 `server.port=8081`，`server.address=0.0.0.0`，请按需在 yml 中改为内网地址或 `127.0.0.1`）。

| 区域 | 功能 |
| :--- | :--- |
| 顶部统计卡 | 总数 / 通过 / 失败 / 运行中，点击可按状态筛选 |
| 用例卡片 | 勾选批量执行；卡片内输入框为**本次执行的临时参数**（留空用默认值）；「执行」单独运行 |
| 重跑失败用例 | 一键重跑全部 FAILED 用例，沿用首次执行的临时参数 |
| 复制简报 | 生成文本简报到剪贴板（含失败 / 跳过清单） |
| 导出报告 (MD / HTML) | 下载最近一次 Run 的报告：环境信息、按分类总览、失败/跳过详情与执行参数 |
| 连通性预检 | 对所有配置协议的地址做端口探测，执行前先排除网络问题 |
| 实时日志 | 按模块查看 `logs/*.log` 尾部，失败用例可直接展开取证 |
| 全局配置 | 编辑并保存 `application.yml` 中的连接与参数；用例开关单独保存 |

状态含义：`SUCCESS` 通过 · `FAILED` 失败（含超时熔断 / 异常 / 无判定） · `SKIPPED` 跳过（桩用例或环境不满足，不计入通过） · `RUNNING` 执行中。

### 6.3 启动自跑
应用就绪后 `FunctionTestStarter` 调用 `TestRunnerService.runStartupCases()`：执行所有**用例开关为 true 且所属模块总开关 `enabled: true`** 的用例（功能、各协议、压测均支持），与控制台触发走同一条链路，结果同样登记、落盘并可在看板查看。压测模块没有独立的 `cron` 入口，定时需求请用外部调度调用 `POST /api/test/run-all` 或启动自跑。

### 6.4 REST 接口（`/api/**`，启用令牌时需请求头 `X-Console-Token`）
| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| GET | `/api/test/cases` | 用例元数据（分类、POC 编号、默认参数、开关） |
| GET | `/api/test/results` | 各用例最新结果 |
| GET | `/api/test/status` | 调度状态（是否忙、当前用例、当前 Run） |
| GET | `/api/test/runs` | 历史运行批次 |
| GET | `/api/test/history?limit=200` | 历史执行记录 |
| GET | `/api/test/report?runId=&format=md\|html` | 导出报告（`runId` 为空取最近一次） |
| POST | `/api/test/run/{caseKey}` | 执行单用例，body `{ "overrideParams": { "msgNum": 10 } }` |
| POST | `/api/test/run-batch` | 批量执行，body `{ "caseKeys": [...], "caseOverrides": { caseKey: {...} } }` |
| POST | `/api/test/run-all` | 执行全部已开启用例 |
| POST | `/api/test/run-failed` | 重跑全部失败用例 |
| POST | `/api/test/stop` | 终止当前执行 |
| POST | `/api/test/clear` | 清空看板与历史 |
| GET/PUT | `/api/config` | 读取 / 保存全局配置（令牌字段只写不读） |
| POST | `/api/config/case-switch` | 保存用例开关 |
| GET | `/api/logs/tail?type=function\|protocol\|perf\|application&lines=200` | 日志尾部（另有 `/api/logs/download`） |
| POST | `/api/logs/clear` | 清空应用日志 |
| GET | `/api/connectivity/check` | 一键连通性预检 |
| GET | `/api/console/ping` | 是否需要令牌（不需鉴权） |

---

## 7. 结果持久化与报告

- 每次状态变化都会原子写入 `tlqcn.runner.result-dir/results.json`（含 runs、各用例最新结果、历史）。应用重启自动恢复；重启时仍在 RUNNING 的记录会被标记为「应用重启，用例执行被中断」。
- 报告以 Run 为单位：无 Run 记录时按当前看板合成。未执行到的用例以 `NOT_RUN` 体现在报告中。
- `results/` 已加入 `.gitignore`，不要提交运行产物。

---

## 8. 日志输出

`logback-spring.xml` 通过 SLF4J Marker 将各模块日志分流到 `logs/`：

| 日志文件 | Marker / Logger | 内容 |
| :--- | :--- | :--- |
| `logs/application.log` | Root | 启动与系统运行日志（含 `[TestRunner]` 调度记录） |
| `logs/function_test.log` | `FUNCTION_TEST` | 原生功能测试过程、断言与 `[用例判定]` 结论 |
| `logs/protocol_test.log` | `PROTOCOL_TEST` | 各协议连接、发送、消费验证 |
| `logs/perf_producer_test.log` | `PERF_PRODUCER_TEST` | 压测生产者吞吐指标 |
| `logs/perf_consumer_test.log` | `PERF_CONSUMER_TEST` | 压测消费者吞吐指标 |

每条用例结论以 `[用例判定] 【成功 PASS】/【失败 FAIL】/【跳过 SKIPPED】` 横幅标识，摘要与关键数据同时写入结果与报告。

---

## 9. 典型场景

**A. 仅验证背压与内存稳定性**：`function-test-config.enabled=true`，只开 `enabled-backpressure-test`，按需调整 `backpressure-test-config.test-duration-ms`，启动后看板或 `logs/function_test.log` 中确认 `blocked > 0` 且 `growth <= limitMb`。

**B. 验证 RocketMQ / AMQP 协议兼容**：关闭 `function-test-config.enabled`，开启 `rot-test-config.enabled` / `aot-test-config.enabled` 及对应用例开关，先在控制台做连通性预检，再「执行全部开启用例」。

**C. 临时换 topic 跑一次**：在用例卡片输入框填 `topic` 后点「执行」；执行结束自动恢复，不会影响后续用例。

**D. 交付测试报告**：批量执行完成 → 「导出报告 (HTML)」；或 `GET /api/test/report?format=md&runId=xxx` 导出指定批次。

---

## 10. 开发指南：新增一个用例

用例通过 `@TestCase` 注解注册，由 `TestCaseRegistry` 启动时扫描所有 Spring Bean 自动收集；**不再需要改调度器、控制器或任何 switch 表**。

1. 在对应 `*TestServiceImpl`（或任意 Spring Bean）中实现方法，方法上方加注解：

   ```java
   @TestCase(key = "myNewTest",                        // 全局唯一
             name = "我的新用例",                        // 控制台显示名
             category = CaseCategory.FUNCTION,          // FUNCTION/ROT/AOT/KOT/MOT/JMS/PERF，决定所属配置模块与排序
             poc = "POC x.y",
             desc = "一句话说明验证点",
             switchKey = "enabled-my-new-test",         // 对应 <module>-test-config 下的开关键（可省略 = 无独立开关）
             timeoutSec = 180,                          // 固有等待较长的用例声明最短看门狗时限（默认 0 = 取全局配置）
             params = {                                  // 可在界面临时覆盖的参数，默认值取 yml
                 @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
                 @Param(key = "topic", cfg = "tlqcn.function-test-config.topic") })
   public void myNewTest() {
       refreshParams();                                 // 读取临时覆盖参数
       boolean ok = ...;
       TestLogHelper.logVerdict(LOG, MARKER, "POC x.y", "我的新用例", ok, "...", null);
   }
   ```

   - `cfg` 路径即 yml 键（短横线写法），`fallback` 仅在配置项为 null（或 `positive=true` 且 ≤0）时生效。
   - 需要计算型默认参数时用 `paramsProvider = "myParams"` 指向一个返回 `Map<String,Object>` 的方法（参考 `SubscribeCases#subscribeTypeParams`）。
   - 方法签名 `void m()` 或 `void m(CaseParams p)`；桩实现用 `TestLogHelper.logSkipped(...)`。
2. 在 `application.yml` 对应模块下补 `enabled-my-new-test: false` 及参数默认值。
3. 仅当用例时长依赖参数（如 TTL 秒数）时，才在 `TestRunnerService.estimateCaseMinTimeoutSec` 增加参数估算分支。
4. 补单测：`TestCaseRegistrationConsistencyTest` 会自动校验 key 唯一、开关键与 `cfg` 路径在 yml 中存在；判定/看门狗行为参考 `TestRunnerServiceWatchdogTest`（用最小 Spring 容器 + `@TestCase` 假用例）。
