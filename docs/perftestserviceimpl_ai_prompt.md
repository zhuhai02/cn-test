# Role & Task
你是一位资深 Java 并发编程与云原生消息中间件（Apache Pulsar / TLQ-CN）性能压测专家。请根据以下列出的缺陷清单与重构规范，对 `com.tongtech.cntest.service.PerfTestServiceImpl` 进行全面重构，输出完整、可直接编译运行的 Java 源码。

---

## 一、 核心硬性约束（Constraints）
1. **环境规范**：基于 JDK 17 与 Spring Boot 3，生命周期注解必须使用 `jakarta.annotation.PreDestroy`（严格禁止使用已废弃的 `javax.*`）。
2. **保持接口签名不变**：严格实现 `PerfTestService` 接口，保留 `refreshParams()`、`startTest()`、`syncPerfTest(...)`、`asyncPerfTest(...)`、`txPerfTest(...)` 的方法签名与 `@Scheduled` 注解。
3. **保留日志与埋点规范**：保留 `TestLogHelper` 的所有阶段与裁决调用（`logCaseStart`、`logStep`、`logVerdict`、`logCaseEnd`）以及 `producerLog` 和 `consumerLog` 的 `Marker` 输出格式。
4. **彻底消除并发死锁、单例误杀、资源泄漏与指标失真**：严格落实第二部分的 10 项改造要求。

---

## 二、 必须修复的 10 项缺陷与重构指令

### 1. 修复 `ConcurrentLinkedQueue.size()` 引发的 $O(N)$ 性能退化
* **问题**：每次发送消息都会调用 `latencySamples.size() < 10000`，在单节点超高吞吐（如数万 TPS）下遍历并发链表严重消耗 CPU，压低客户端发压极限。
* **重构**：
  * 新增静态原子计数器 `private static final AtomicLong sampleCount = new AtomicLong(0);`。
  * 封装 `recordLatency(long costNs)`：通过 `if (sampleCount.get() < 10000 && sampleCount.incrementAndGet() <= 10000) { latencySamples.offer(costNs); }` 实现 $O(1)$ 无锁限流采样。
  * `startMetricsReporter` 每次抽空队列后执行 `sampleCount.set(0);` 重置当前采样窗口配额。

### 2. 消除父子任务共用线程池导致的阻塞与伪等待
* **问题**：外层调度任务在线程池中通过 `while (!isStop) Thread.sleep(1000)` 占用线程，不仅浪费线程资源，在线程容量受限时极易引发线程饥饿死锁。
* **重构**：
  * 外层调度禁止提交空等任务；直接将真正执行发送与拉取的工作任务提交至 `perfTestExecutorService`。
  * 使用 `CountDownLatch` 跟踪所有并发工作线程的退出状态；主线程在等待测试到期后安全 `await` 工作线程退出，再统一关闭 Producer/Consumer，彻底消除发送中关闭客户端导致的 `AlreadyClosedException`。

### 3. 严格保护 Spring 容器单例，消除 `Client already closed` 级联崩溃
* **问题**：在 `rebuildTlqcnClient` 中若无条件 `oldClient.close()`，会把 Spring 容器启动时注入的全局单例 Bean 关闭，导致其他用例与后续压测直接崩溃。
* **重构**：
  * 保存启动注入的初始引用 `private final TlqcnClient initialSpringClient;`。
  * 在重建客户端时，仅当 `oldClient != null && oldClient != initialSpringClient` 时才调用 `oldClient.close()`。
  * 在 `createProducer` 与 `startConsume` 中增加自愈机制：若捕获到 `AlreadyClosedException`，自动触发一次 `rebuildTlqcnClient` 并无感重试。

### 4. 修正均值 TPS 与吞吐量时间分母（精准剥离无效耗时）
* **问题**：
  1. `duration` 包含了 `finally` 资源回收的额外等待耗时，导致最终汇总 TPS 偏低；
  2. `consumeAfterSend == true`（先发后收）时，实际只生产了 `testTime / 2`，分母却使用了总时长，导致生产 TPS 直接腰斩。
* **重构**：
  * 显式记录 `produceStartTime` 与 `produceEndTime`。
  * 当生产终止信号触发的瞬间记录 `produceEndTime`（剥离后续清理耗时）。
  * 生产 TPS 严格以 `(produceEndTime - produceStartTime) / 1000.0` 计算；若存在消费阶段，以独立记录的消费时长计算消费 TPS。

### 5. 拆分生产与消费独立控制信号，消除先发后收模式竞态冲突
* **问题**：`consumeAfterSend` 先将 `isStop` 设为 `true` 停生产，睡眠后再设为 `false` 启消费，导致生产者与消费者生命周期相互干扰，产生竞态冲突。
* **重构**：
  * 拆分为两个独立的原子标志：
    * `private final AtomicBoolean isProduceStop = new AtomicBoolean(false);`
    * `private final AtomicBoolean isConsumeStop = new AtomicBoolean(false);`
  * 循环条件兼顾外部中断：`while (!isProduceStop.get() && !Thread.currentThread().isInterrupted())`。

### 6. 消除 `syncSend` 循环高频内存分配与 `asyncSend` 静默丢异常
* **重构**：
  * `syncSend` 在循环外预先分配并复用 `byte[] payload = new byte[msgSize];`，杜绝产生海量碎片对象引发频繁 Young GC。
  * `asyncSend` 必须附加 `.exceptionally(ex -> { log.error("异步发送异常", ex); return null; })`，确保异常显式暴露并计入失败统计。

### 7. 完善 `txSend`（事务压测）认证配置、异常回滚与死循环退避保护
* **重构**：
  * 统一封装 `buildClient(String url, boolean enableTransaction)`，确保 `txClient` 完整携带 `AuthenticationFactory.token(...)` 与 IO/Listener 线程池参数。
  * 在 `runTxSendLoop` 中若发送或提交异常，显式调用 `txn.abort()`；并在 catch 块中休眠 10ms（`Thread.sleep(10)`），防止断网时每秒数十万次狂刷错误日志打崩磁盘。

### 8. 严密化测试裁决逻辑（消除假阳性 PASS）
* **重构**：
  * 废弃原先 `pass = totalProduced > 0` 的粗糙判定。
  * 生产判定：`totalProduced > 0 && sendFailCount.get() == 0`；若为消费关联测试，追加判定 `totalConsumed > 0`。

### 9. 修正编号、变量命名与重置逻辑
* **重构**：
  * 将 `asyncPerfTest` 的用例编号从错误的 `"POC-9.1"` 纠正为 `"POC-9.2"`。
  * 纠正拼写：将 `consummerNum` 修正为 `consumerNumCount`。
  * 抽取通用的 `resetMetrics()` 方法，在每个测试开始前统一重置计数器与样本队列。

### 10. 资源优雅回收
* **重构**：
  * 增加 `@PreDestroy public void destroy()` 方法，在应用卸载时停止指标上报并安全关闭私有客户端。
