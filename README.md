# TLQ-CN 测试平台 (cn-test) 技术文档

## 1. 项目概述

`cn-test` 是针对东方通云原生消息中间件（**TongLINK/Q Cloud-Native，简称 TLQ-CN**）构建的自动化功能验证、性能基准压测以及多协议生态兼容性测试套件。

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
- **网络底层**：Netty 4.1.82.Final
- **文档与监控**：SpringDoc OpenAPI 2.0.4、Logback 多通道 Marker 日志隔离

---

## 2. 项目目录结构

```text
cn-test/
├── pom.xml                               # Maven 依赖与多模块/分离式打包配置
├── gm_PrivateKey.pem                     # 国密 SM2 私钥文件
├── gm_PublicKey.pem                      # 国密 SM2 公钥文件
└── src/
    ├── main/
    │   ├── java/com/tongtech/cntest/
    │   │   ├── CnTestApplication.java   # Spring Boot 启动主类 (@EnableScheduling, @EnableConfigurationProperties)
    │   │   ├── config/                  # 配置管理模块
    │   │   │   ├── TlqcnProperties.java # 映射 tlqcn.* 层次化配置项的数据类
    │   │   │   └── TlqcnClientConfig.java# TlqcnClient、TlqcnAdmin 及压测线程池 Bean 实例化
    │   │   ├── service/                 # 业务测试逻辑实现
    │   │   │   ├── api/                 # 测试服务接口定义
    │   │   │   │   ├── FunctionTestService.java # 原生功能测试接口（21项功能用例）
    │   │   │   │   ├── PerfTestService.java     # 性能吞吐压测接口
    │   │   │   │   ├── RotTestService.java      # RocketMQ 协议测试接口
    │   │   │   │   ├── AotTestService.java      # AMQP (RabbitMQ) 协议测试接口
    │   │   │   │   ├── KotTestService.java      # Kafka 协议测试接口
    │   │   │   │   ├── MotTestService.java      # MQTT 协议测试接口
    │   │   │   │   └── JmsTestService.java      # JMS 规范测试接口
    │   │   │   ├── FunctionTestServiceImpl.java # 原生功能与极端边界测试实现（重点）
    │   │   │   ├── PerfTestServiceImpl.java     # 多用例并发性能测试与指标统计
    │   │   │   ├── RotTestServiceImpl.java      # RocketMQ 同步/异步/Push/Pull/Tag 过滤实现
    │   │   │   ├── AotTestServiceImpl.java      # AMQP Default/Direct/Fanout/Topic 交换机实现
    │   │   │   ├── KotTestServiceImpl.java      # Kafka 生产者与 Simple Consumer 实现
    │   │   │   ├── MotTestServiceImpl.java      # MQTT Paho 客户端发布与订阅实现
    │   │   │   └── JmsTestServiceImpl.java      # JMS 1.1/2.0 P2P 与 Pub/Sub 规范实现
    │   │   ├── start/                   # 触发器模块
    │   │   │   ├── FunctionTestStarter.java # 监听 ApplicationReadyEvent 触发原生功能测试
    │   │   │   └── ProtocolTestStart.java   # 监听 ApplicationReadyEvent 触发协议适配测试
    │   │   └── utils/                   # 工具类
    │   │       ├── PaddingDecimalFormat.java# 吞吐量对齐格式化
    │   │       ├── PriorityUtil.java        # 多优先级队列发送与消费工具
    │   │       └── RawFileKeyReader.java    # 国密公私钥读取解析工具
    │   └── resources/
    │       ├── application.yml          # 全局测试参数与开关配置文件
    │       └── logback-spring.xml       # 基于 Marker 的分流日志配置
    └── test/
        └── java/com/tongtech/cntest/
            └── CnTestApplicationTests.java
```

---

## 3. 核心功能与测试模块

### 3.1 TLQ-CN 原生功能测试 (`FunctionTestService`)
覆盖了 TLQ-CN 绝大多数企业级特性与极端场景：
1. **基础消息收发**：同步发送 (`syncSendTest`)、异步回调发送 (`asyncSendTest`)、批量发送 (`batchSendTest`)。
2. **消费与订阅模型**：订阅类型测试 (`Exclusive`, `Shared`, `Failover`, `Key_Shared`)、广播消费 (`broadcastConsumeTest`)、手动确认与退回重新入队 (`manualAckTest`)、无活跃连接非持久订阅自动删除 (`autoDeleteSubTest`)。
3. **高级消息特性**：消息过滤属性匹配 (`messageFilterTest`)、消息回溯重放 (`messageSeekTest`)、消息存活时间到期剔除 (`messageTtlTest`)、死信队列隔离 (`deadLetterQueueTest`)、消费者重试退避 (`consumerRetryTest`)、延迟交付 (`delayMessageTest`)、定时触发 (`scheduledMessageTest`)、分区顺序保证 (`messageOrderTest`)、多优先级队列消费 (`messagePriorityTest`)、分布式事务 (`transactionTest`)。
4. **安全与国密**：国密 SM2/SM4 消息体加解密 (`gmMessageTest`)、基于 Kona Provider 的国密 TLS 通道传输 (`gmTlsTest`)。
5. **高可用容灾**：主备集群切换与自动回切验证 (`failoverTest`)。
6. **边界保护与稳定性**：
   - **超长消息拒绝** (`maxMessageSizeRejectTest`)：拦截超出 `maxMessageSize` 的消息并按策略快速报错拒绝。
   - **背压控制与内存防护** (`backpressureTest`)：当消费者处理极慢、生产者高速推送时，验证 Producer 内部 `maxPendingMessages` 队列满时能否阻塞/受控限流，防止堆内存无限制增长引发 OOM。

### 3.2 多协议兼容适配测试 (`ProtocolTestStart`)
- **Rot (RocketMQ on TLQ)**：验证应用以原生 RocketMQ Client 接入 TLQ-CN 时的 PushConsumer/PullConsumer、Tag 过滤及同步/异步收发能力。
- **Aot (AMQP on TLQ)**：验证以 RabbitMQ AMQP Client 接入时的 Virtual Host、Exchange（Direct、Fanout、Topic、Default）路由与绑定行为。
- **Kot (Kafka on TLQ)**：验证以原生 Kafka Client 接入时的 Topic 分区生产与拉取消费行为。
- **Mot (MQTT on TLQ)**：验证 IoT 设备通过 MQTT 协议 (QoS 0/1/2) 发布与订阅 TLQ-CN 消息。
- **JMS (JMS on TLQ)**：验证企业级 Java 应用遵循 JMS 1.1 / 2.0 规范使用 P2P 队列及 Pub/Sub 主题。

### 3.3 性能压力测试 (`PerfTestService`)
- 支持矩阵化用例测试（可配置多组不同的生产者数量、消费者数量、分区数、消息包体大小如 8B / 1KB、同步/异步、发送后消费等）。
- 定时上报吞吐量指标（`msg/s`, `MB/s`）至独立的性能日志。

---

## 4. 配置方式说明 (`application.yml`)

项目采用模块化开关式设计，所有行为均在 `src/main/resources/application.yml` 中由 `tlqcn` 前缀进行控制。

### 4.1 基础连接与客户端配置 (`tlqcn.client`)
```yaml
tlqcn:
  client:
    # TLQ-CN 服务端集群服务地址（基于 pulsar/tlqcn 协议）
    service-url: tlqcn://10.10.22.174:6651,10.10.22.175:6651,10.10.22.176:6651
    # 服务端管理 HTTP 地址（用于 TlqcnAdmin 创建/清理 Topic）
    service-http-url: http://10.10.22.174:8081,10.10.22.175:8081,10.10.22.176:8081
    # 鉴权 Token
    authentication:
      enabled: false
      token:
    # 主备容灾切换配置
    failover-config:
      primary-url: tlqcn://10.10.22.174:6651,10.10.22.175:6651,10.10.22.176:6651
      primary-http-url: http://10.10.22.174:8081,10.10.22.175:8081,10.10.22.176:8081
      secondary-url: tlqcn://10.10.22.175:6650
      secondary-http-url: http://10.10.22.175:8080
      delay: 30
      switch-back-delay: 60
      check-interval: 2000
      check-topic: "persistent://public/default/check_topic"
```

### 4.2 原生功能测试配置 (`tlqcn.function-test-config`)
每一个测试项都有独立的布尔开关，便于单独验证或组合测试：
```yaml
  function-test-config:
    enabled: true                               # 功能测试总开关（true 时应用启动自动执行）
    topic: "persistent://public/default/testTopic7"
    public-key-path: gm_PublicKey.pem
    private-key-path: gm_PrivateKey.pem
    consumer-num: 1
    topic-partition-num: 3
    msg-num: 500
    
    # 细分子用例开关
    enabled-sync-send-test: false               # 同步发送测试
    enabled-async--send-test: false             # 异步发送测试
    enabled-subscribe-type-test: false          # 订阅模式测试
    enabled-message-filter-test: false          # 消息属性过滤
    enabled-message-seek-test: false            # Seek 回溯重放
    enabled-broadcast-consume-test: false       # 广播消费
    enabled-message-ttl-test: false             # 消息存活时间 TTL
    enabled-dead-letter-queue-test: false       # 死信队列
    enabled-consumer-retry-test: false          # 消费失败重试
    enabled-delay-message-test: false           # 延迟消息
    enabled-scheduled-message-test: false       # 定时消息
    enabled-message-order-test: false           # 顺序消息
    enabled-gm-message-test: false              # 国密消息加解密
    enabled-gm-tls-test: false                  # 国密 TLS 通信
    enabled-message-priority-test: false        # 优先级队列
    enabled-failover-test: false                # 主备自动切换
    enabled-batch-send-test: false              # 批量发送
    enabled-manual-ack-test: false              # 手动 ACK/NACK
    enabled-auto-delete-sub-test: false         # 自动删除非持久订阅
    enabled-max-message-size-reject-test: false # 超大消息拒绝测试
    enabled-backpressure-test: true             # 背压防 OOM 稳定性测试
    
    # 背压测试专属参数
    backpressure-test-config:
      max-pending-messages: 50                  # 生产者等待发送队列上限（越小越易触发背压）
      msg-size: 32768                           # 单条消息大小（32KB）
      test-duration-ms: 60000                   # 持续压测时间（60秒）
      slow-consume-sleep-ms: 200                # 模拟慢消费者休眠（200毫秒/条）
      receiver-queue-size: 10                   # 消费者端接收队列大小
      heap-growth-limit-mb: 128                 # 允许的最大堆增长量（超出判定异常）
      heap-max-usage-ratio: 0.80                # 堆内存占最大堆上限比例
      block-if-queue-full: true                 # 队列满时阻塞（true 为背压限流，false 为快速失败）
      send-timeout-sec: 30                      # 发送超时时间
      heap-sample-interval-ms: 2000             # 堆采样周期
      block-threshold-ms: 100                   # 单次 send 耗时超过该阈值即计为阻塞
      avg-send-cost-threshold-ms: 50            # 平均耗时阈值
```

### 4.3 多协议适配测试配置
```yaml
  # RocketMQ 兼容测试
  Rot-test-config:
    enabled: true
    url: 10.10.22.162:30779;10.10.22.162:30780;10.10.22.162:30781
    topic: test1
    producer-group: group1
    consumer-group: group1
    tag: ""
    msg-num: 20
    enabled-sync-send-test: false
    enabled-async-send-test: false
    enabled-consumer-pull-test: false
    enabled-consumer-push-test: true

  # AMQP / RabbitMQ 兼容测试
  Aot-test-config:
    enabled: true
    url: 10.10.22.162:15783
    topic: aot_test1
    msg-num: 10
    virtual-host: vhost1
    routing-keys: lazy.orange.elephant,quick.brown.fox,orange
    exchange-name: exchange1
    queue-name: queue1
    enabled-defaul-exchange-test: true
    enabled-direct-exchange-test: false
    enabled-fanout-exchange-test: false
    enabled-topic-exchange-test: false

  # Kafka 兼容测试
  Kot-test-config:
    enabled: true
    url: rot1104.tlqcn:19095,rot1104.tlqcn:19096,rot1104.tlqcn:19097
    topic: test3
    msg-num: 10
    enabled-sync-send-test: false
    enabled-simple-consumer-test: true

  # MQTT 兼容测试
  Mot-test-config:
    enabled: true
    url: tcp://10.10.22.162:15685
    topic: persistent://public/default/mqtt-topic1
    msg-num: 10
    qos: 1
    enabled-simple-test: true

  # JMS 兼容测试
  Jms-test-config:
    enabled: false
    broker-service-url: pulsar://10.10.22.174:6650,10.10.22.175:6650,10.10.22.176:6650
    web-service-url: http://10.10.22.162:8080,10.10.22.175:8080,10.10.22.176:8080
    topic: persistent://public/default/jms-topic1
    msg-num: 10
    enabled-jms1-P2P-test: true
    enabled-jms1-Pub-Sub-test: false
    enabled-jms2-P2P-test: false
    enabled-jms2-Pub-Sub-test: false
```

### 4.4 性能压测配置 (`tlqcn.perf-param-configs` & `perf-case-configs`)
```yaml
  perf-param-configs:
    enabled: false
    topic: "persistent://public/default/perf_topic"
    enable-perf-sync-test: true
    enable-perf-async-test: true
    batching-max-publish-delay: 10
    batching-max-messages: 1000
    test-time-per-case: 600000                  # 单用例运行持续时间（毫秒）
    log-interval: 10000                         # 性能统计日志输出间隔（10秒）
    case-interval: 60000                        # 用例之间切换冷却时间
    close-time: 600000
    cron: 0 10 16 * * ?                         # 支持 Cron 表达式定时触发
  perf-case-configs:
    - producer-num: 1
      consumer-num: 1
      topic-partition-num: 1
      msg-size: 8
      per-producer-thread-num: 1
      consume-after-send: false
      sync-ack: false
    - producer-num: 1
      consumer-num: 1
      topic-partition-num: 1
      msg-size: 1024
      per-producer-thread-num: 1
      consume-after-send: false
      sync-ack: false
```

---

## 5. 使用方式与运行步骤

### 5.1 本地编译与运行
确保本地环境已安装 **JDK 17** 及 **Maven 3.8+**。

1. **设置目标集群配置**：
   修改 `src/main/resources/application.yml`，填入可访问的 TLQ-CN 集群连接地址及各协议暴露端口。
2. **选择要开启的测试项**：
   将要执行的测试（例如 `tlqcn.function-test-config.enabled: true`，以及具体的 `enabled-backpressure-test: true` 等）设为 `true`。
3. **本地启动**：
   ```bash
   # 使用 Maven Wrapper 启动
   ./mvnw spring-boot:run

   # 或通过编译运行
   ./mvnw clean compile
   java -jar ...
   ```
4. **触发机制**：
   - `FunctionTestStarter` 和 `ProtocolTestStart` 注册了 Spring 的 `@EventListener(ApplicationReadyEvent.class)`，在 Spring Boot 容器完成初始化准备完毕后，自动开始执行所有处于 `enabled: true` 的测试流程。
   - 性能测试可通过 `PerfTestServiceImpl` 上的 `@Scheduled` 自动触发。

### 5.2 生产打包与分离部署
`pom.xml` 中配置了外置依赖和外置配置文件的分离打包方案（`maven-dependency-plugin` + `maven-resources-plugin` + `maven-jar-plugin`）：
1. 依赖库拷贝至 `lib/` 目录；
2. 配置文件排除并抽取至 `resources-application/` 目录；
3. 执行打包：
   ```bash
   mvn clean package -DskipTests
   ```
4. 部署启动命令示例：
   ```bash
   java -Xms1g -Xmx2g -Dloader.path=lib/ -jar cn-test-0.0.1.jar
   ```

---

## 6. 日志输出与测试结果分析

项目通过 `logback-spring.xml` 将不同测试模块的日志通过 SLF4J Marker 机制分流存储到 `logs/` 目录下，便于排查与分析：

| 日志文件名 | 对应的 Marker / Logger | 内容说明 |
| :--- | :--- | :--- |
| `logs/application.log` | 全部 Root 日志 | Spring Boot 启动与全量系统运行日志 |
| `logs/function_test.log` | `FUNCTION_TEST` Marker | 原生功能测试全过程记录，包含每项功能的通过/失败断言及判定结果 |
| `logs/protocol_test.log` | `PROTOCOL_TEST` Marker | RocketMQ、AMQP、Kafka、MQTT、JMS 各适配协议的连接、发送、消费验证日志 |
| `logs/perf_producer_test.log` | `PERF_PRODUCER_TEST` Marker | 压测生产者吞吐量指标（`msg/s`, `MB/s`, 累计发送量） |
| `logs/perf_consumer_test.log` | `PERF_CONSUMER_TEST` Marker | 压测消费者消费速率指标（`msg/s`, `MB/s`, 累计消费量） |

---

## 7. 典型场景使用示例

### 场景 A：仅验证原生背压与内存稳定性
1. 将 `tlqcn.function-test-config.enabled` 设为 `true`；
2. 将除 `enabled-backpressure-test: true` 外的其他子开关全部设为 `false`；
3. 启动应用，查看 `logs/function_test.log`：
   观察生产者是否在 pending 达到上限后产生阻塞延迟 (`blocked > 0`)，观察堆内存是否有界 (`growth <= limitMb`)，确认未发生 OOM 且判定通过。

### 场景 B：验证 RocketMQ / AMQP 协议兼容
1. 将 `tlqcn.function-test-config.enabled` 设为 `false`；
2. 将 `tlqcn.Rot-test-config.enabled` 与 `tlqcn.Aot-test-config.enabled` 设为 `true`，配置正确的 Broker IP 与端口；
3. 启动应用，查看 `logs/protocol_test.log`，观察 Push/Pull 消费与交换机绑定是否按预期收到消息。
