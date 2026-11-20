package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.service.FunctionTestServiceImpl;
import com.tongtech.cntest.service.api.*;
import com.tongtech.cntest.utils.TestLogHelper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 统一测试用例注册与调度执行服务
 */
@Slf4j
@Service
public class TestRunnerService {

    private final FunctionTestService functionTestService;
    private final RotTestService rotTestService;
    private final AotTestService aotTestService;
    private final KotTestService kotTestService;
    private final MotTestService motTestService;
    private final JmsTestService jmsTestService;
    private final PerfTestService perfTestService;
    private final TlqcnProperties tlqcnProperties;
    private final TestResultRegistry testResultRegistry;

    private final Map<String, TestCaseMeta> registeredCases = new LinkedHashMap<>();
    private ExecutorService executorService = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "test-runner-dispatcher");
        t.setDaemon(true);
        return t;
    });
    /**
     * 单个用例执行工作线程池，配合看门狗超时监控与隔离熔断
     */
    private ExecutorService caseWorkerExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "test-case-worker");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private volatile Future<?> currentTask = null;
    private volatile String currentRunningCaseKey = null;

    @Autowired
    public TestRunnerService(FunctionTestService functionTestService,
                             RotTestService rotTestService,
                             AotTestService aotTestService,
                             KotTestService kotTestService,
                             MotTestService motTestService,
                             JmsTestService jmsTestService,
                             PerfTestService perfTestService,
                             TlqcnProperties tlqcnProperties,
                             TestResultRegistry testResultRegistry) {
        this.functionTestService = functionTestService;
        this.rotTestService = rotTestService;
        this.aotTestService = aotTestService;
        this.kotTestService = kotTestService;
        this.motTestService = motTestService;
        this.jmsTestService = jmsTestService;
        this.perfTestService = perfTestService;
        this.tlqcnProperties = tlqcnProperties;
        this.testResultRegistry = testResultRegistry;
    }

    @PostConstruct
    public void init() {
        registerAllCases();
    }

    /**
     * 获取所有注册的用例元数据列表
     */
    public List<TestCaseMeta> getAllCases() {
        // 动态根据最新的 TlqcnProperties 刷新开关状态
        refreshCaseEnabledStatus();
        return new ArrayList<>(registeredCases.values());
    }

    /**
     * 获取当前是否正在执行测试
     */
    public boolean isBusy() {
        return isRunning.get();
    }

    /**
     * 获取当前正在执行的用例Key
     */
    public String getCurrentRunningCaseKey() {
        return currentRunningCaseKey;
    }

    /**
     * 获取指定用例的元数据
     */
    public TestCaseMeta getCaseMeta(String caseKey) {
        return registeredCases.get(caseKey);
    }

    /**
     * 异步执行单个测试用例
     */
    public CompletableFuture<Void> runSingleCase(String caseKey, Map<String, Object> overrideParams) {
        if (!registeredCases.containsKey(caseKey)) {
            throw new IllegalArgumentException("未找到用例: " + caseKey);
        }

        CompletableFuture<Void> future = new CompletableFuture<>();
        if (!isRunning.compareAndSet(false, true)) {
            future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
            return future;
        }

        currentRunningCaseKey = caseKey;
        currentTask = executorService.submit(() -> {
            try {
                executeInternal(caseKey, overrideParams);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            } finally {
                isRunning.set(false);
                currentRunningCaseKey = null;
                currentTask = null;
            }
        });

        return future;
    }

    /**
     * 批量执行一组用例
     */
    public CompletableFuture<Void> runBatchCases(List<String> caseKeys) {
        return runBatchCases(caseKeys, null);
    }

    /**
     * 批量执行一组用例（支持个性化参数覆盖）
     */
    public CompletableFuture<Void> runBatchCases(List<String> caseKeys, Map<String, Map<String, Object>> caseOverrides) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        if (!isRunning.compareAndSet(false, true)) {
            future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
            return future;
        }

        currentTask = executorService.submit(() -> {
            try {
                for (String caseKey : caseKeys) {
                    if (Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    if (registeredCases.containsKey(caseKey)) {
                        currentRunningCaseKey = caseKey;
                        Map<String, Object> override = (caseOverrides != null) ? caseOverrides.get(caseKey) : null;
                        executeInternal(caseKey, override);
                    }
                }
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            } finally {
                isRunning.set(false);
                currentRunningCaseKey = null;
                currentTask = null;
            }
        });

        return future;
    }

    /**
     * 执行所有已开启（enabled=true）的用例
     */
    public CompletableFuture<Void> runAllEnabledCases() {
        List<String> enabledKeys = new ArrayList<>();
        refreshCaseEnabledStatus();
        for (TestCaseMeta meta : registeredCases.values()) {
            if (meta.isEnabled()) {
                enabledKeys.add(meta.getCaseKey());
            }
        }
        return runBatchCases(enabledKeys);
    }

    /**
     * 中止当前正在运行的测试任务
     */
    public synchronized boolean stopCurrentTest() {
        if (currentTask != null && !currentTask.isDone()) {
            currentTask.cancel(true);
            recycleWorkerExecutor();
            if (currentRunningCaseKey != null) {
                testResultRegistry.recordFailure(currentRunningCaseKey, 0, "用户手动终止执行", null);
            }
            try {
                executorService.shutdownNow();
            } catch (Exception ignored) {
            }
            this.executorService = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "test-runner-dispatcher");
                t.setDaemon(true);
                return t;
            });
            isRunning.set(false);
            currentRunningCaseKey = null;
            currentTask = null;
            return true;
        }
        return false;
    }

    /**
     * 重建单个用例执行工作线程池，防止超时阻塞线程污染后续任务
     */
    private synchronized void recycleWorkerExecutor() {
        if (caseWorkerExecutor != null) {
            try {
                caseWorkerExecutor.shutdownNow();
            } catch (Exception ignored) {
            }
        }
        caseWorkerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "test-case-worker");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * 计算指定用例的看门狗超时时限 (毫秒)
     */
    private long calculateWatchdogTimeoutMs(TestCaseMeta meta, Map<String, Object> params) {
        if (params != null && params.containsKey("watchdogTimeoutSec")) {
            try {
                long sec = Long.parseLong(String.valueOf(params.get("watchdogTimeoutSec")));
                if (sec > 0) return sec * 1000L;
            } catch (Exception ignored) {
            }
        }
        if (meta != null && "PERF".equalsIgnoreCase(meta.getCategory())) {
            long testDurationMs = 600_000L;
            if (params != null && params.containsKey("testTimePerCase")) {
                try {
                    testDurationMs = Long.parseLong(String.valueOf(params.get("testTimePerCase")));
                } catch (Exception ignored) {
                }
            }
            // 压测场景缓冲 60 秒用于资源释放与统计收敛
            return testDurationMs + 60_000L;
        }
        return tlqcnProperties.getWatchdogTimeoutSec() * 1000L;
    }

    /**
     * 内部执行单个用例的核心调度逻辑（具备看门狗超时熔断与专有日志捕获）
     */
    private void executeInternal(String caseKey, Map<String, Object> overrideParams) {
        TestCaseMeta meta = registeredCases.get(caseKey);
        if (meta == null) {
            log.error("========== [TestRunner] 未找到注册用例: {} ==========", caseKey);
            testResultRegistry.recordFailure(caseKey, 0, "未注册的用例Key: " + caseKey, overrideParams);
            return;
        }
        Map<String, Object> effectiveParams = new LinkedHashMap<>();
        if (meta.getParams() != null) {
            effectiveParams.putAll(meta.getParams());
        }
        if (overrideParams != null && !overrideParams.isEmpty()) {
            effectiveParams.putAll(overrideParams);
        }
        applyOverrideParams(caseKey, effectiveParams);

        long watchdogTimeoutMs = calculateWatchdogTimeoutMs(meta, effectiveParams);
        testResultRegistry.startRunning(caseKey, effectiveParams);
        TestLogHelper.recordSummary(null);
        TestLogHelper.getAndClearPass();
        long start = System.currentTimeMillis();

        try {
            log.info("========== [TestRunner] 开始调度用例: {} ({}) [看门狗时限: {}s] ==========",
                    meta.getName(), caseKey, watchdogTimeoutMs / 1000);

            // 提交至工作线程池并接受看门狗超时守护
            Future<?> workerFuture = caseWorkerExecutor.submit(() -> {
                dispatchCase(caseKey, effectiveParams);
            });

            try {
                workerFuture.get(watchdogTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException te) {
                workerFuture.cancel(true);
                long duration = System.currentTimeMillis() - start;
                String timeoutSummary = String.format("用例执行超时熔断: 耗时超过看门狗时限 %d 秒", watchdogTimeoutMs / 1000);
                log.error("========== [TestRunner] {} : {} ({}) ==========", timeoutSummary, meta.getName(), caseKey);
                testResultRegistry.recordFailure(caseKey, duration, timeoutSummary, effectiveParams);
                recycleWorkerExecutor();
                return;
            } catch (ExecutionException ee) {
                Throwable cause = ee.getCause() != null ? ee.getCause() : ee;
                throw cause;
            }

            long duration = System.currentTimeMillis() - start;
            String detailedSummary = TestLogHelper.getAndClearSummary();
            Boolean pass = TestLogHelper.getAndClearPass();
            if (detailedSummary == null || detailedSummary.isBlank()) {
                detailedSummary = meta.getName() + " 执行完成";
            }
            if (pass != null && !pass) {
                testResultRegistry.recordFailure(caseKey, duration, detailedSummary, effectiveParams);
                log.warn("========== [TestRunner] 用例判定未通过: {} ({}) 耗时: {}ms 结论: {} ==========",
                        meta.getName(), caseKey, duration, detailedSummary);
            } else {
                testResultRegistry.recordSuccess(caseKey, duration, detailedSummary, effectiveParams);
                log.info("========== [TestRunner] 用例执行完成: {} ({}) 耗时: {}ms 结论: {} ==========",
                        meta.getName(), caseKey, duration, detailedSummary);
            }
        } catch (Throwable e) {
            long duration = System.currentTimeMillis() - start;
            String errorMsg = e.getMessage() != null ? e.getMessage() : e.toString();
            String detailedSummary = TestLogHelper.getAndClearSummary();
            TestLogHelper.getAndClearPass();
            if (detailedSummary != null && !detailedSummary.isBlank()) {
                errorMsg = detailedSummary + " | 异常: " + errorMsg;
            }
            testResultRegistry.recordFailure(caseKey, duration, errorMsg, effectiveParams);
            log.error("========== [TestRunner] 用例执行异常: {} ({}) 耗时: {}ms ==========", meta.getName(), caseKey, duration, e);
        }
    }

    /**
     * 将临时参数应用到运行时对象并通知对应协议 Service 重新加载
     */
    private void applyOverrideParams(String caseKey, Map<String, Object> overrideParams) {
        if (overrideParams == null || overrideParams.isEmpty()) {
            return;
        }

        if (caseKey.startsWith("rot")) {
            TlqcnProperties.RotTestConfig rot = tlqcnProperties.getRotTestConfig();
            if (rot != null) {
                if (overrideParams.containsKey("topic")) rot.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("msgNum")) {
                    try { rot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("url")) rot.setUrl(String.valueOf(overrideParams.get("url")));
                if (overrideParams.containsKey("tag")) rot.setTag(String.valueOf(overrideParams.get("tag")));
                if (overrideParams.containsKey("consumerGroup")) rot.setConsumerGroup(String.valueOf(overrideParams.get("consumerGroup")));
                if (overrideParams.containsKey("producerGroup")) rot.setProducerGroup(String.valueOf(overrideParams.get("producerGroup")));
            }
            rotTestService.refreshParams();
        } else if (caseKey.startsWith("kot")) {
            TlqcnProperties.KotTestConfig kot = tlqcnProperties.getKotTestConfig();
            if (kot != null) {
                if (overrideParams.containsKey("topic")) kot.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("msgNum")) {
                    try { kot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("url")) kot.setUrl(String.valueOf(overrideParams.get("url")));
            }
            kotTestService.refreshParams();
        } else if (caseKey.startsWith("mot")) {
            TlqcnProperties.MotTestConfig mot = tlqcnProperties.getMotTestConfig();
            if (mot != null) {
                if (overrideParams.containsKey("topic")) mot.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("msgNum")) {
                    try { mot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("url")) mot.setUrl(String.valueOf(overrideParams.get("url")));
                if (overrideParams.containsKey("qos")) {
                    try { mot.setQos(Integer.parseInt(String.valueOf(overrideParams.get("qos")))); } catch (Exception ignored) {}
                }
            }
            motTestService.refreshParams();
        } else if (caseKey.startsWith("aot")) {
            TlqcnProperties.AotTestConfig aot = tlqcnProperties.getAotTestConfig();
            if (aot != null) {
                if (overrideParams.containsKey("topic")) aot.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("virtualHost")) aot.setVirtualHost(String.valueOf(overrideParams.get("virtualHost")));
                if (overrideParams.containsKey("username")) aot.setUsername(String.valueOf(overrideParams.get("username")));
                if (overrideParams.containsKey("password")) aot.setPassword(String.valueOf(overrideParams.get("password")));
                if (overrideParams.containsKey("exchange")) aot.setExchangeName(String.valueOf(overrideParams.get("exchange")));
                if (overrideParams.containsKey("queue")) aot.setQueueName(String.valueOf(overrideParams.get("queue")));
                if (overrideParams.containsKey("msgNum")) {
                    try { aot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("url")) aot.setUrl(String.valueOf(overrideParams.get("url")));
                if (overrideParams.containsKey("routingKey")) aot.setRoutingKeys(String.valueOf(overrideParams.get("routingKey")));
                if (overrideParams.containsKey("routingKeys")) aot.setRoutingKeys(String.valueOf(overrideParams.get("routingKeys")));
            }
            aotTestService.refreshParams();
        } else if (caseKey.startsWith("jms")) {
            TlqcnProperties.JmsTestConfig jms = tlqcnProperties.getJmsTestConfig();
            if (jms != null) {
                if (overrideParams.containsKey("topic")) jms.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("msgNum")) {
                    try { jms.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("brokerServiceUrl")) jms.setBrokerServiceUrl(String.valueOf(overrideParams.get("brokerServiceUrl")));
                if (overrideParams.containsKey("webServiceUrl")) jms.setWebServiceUrl(String.valueOf(overrideParams.get("webServiceUrl")));
            }
            jmsTestService.refreshParams();
        } else if (caseKey.startsWith("perf")) {
            TlqcnProperties.PerfParamConfig perf = tlqcnProperties.getPerfParamConfigs();
            if (perf != null) {
                if (overrideParams.containsKey("topic")) perf.setTopic(String.valueOf(overrideParams.get("topic")));
                if (overrideParams.containsKey("testTimePerCase")) {
                    try { perf.setTestTimePerCase(Long.parseLong(String.valueOf(overrideParams.get("testTimePerCase")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("logInterval")) {
                    try { perf.setLogInterval(Long.parseLong(String.valueOf(overrideParams.get("logInterval")))); } catch (Exception ignored) {}
                }
                if (overrideParams.containsKey("s2cRtThresholdMs")) {
                    try {
                        String s = String.valueOf(overrideParams.get("s2cRtThresholdMs")).trim();
                        perf.setS2cRtThresholdMs(s.isEmpty() ? 0.0 : Double.parseDouble(s));
                    } catch (Exception ignored) {}
                }
            }
            if (overrideParams.containsKey("topicPartitionNum") || overrideParams.containsKey("partitionNum")) {
                List<TlqcnProperties.PerfCaseConfig> perfCaseConfigs = tlqcnProperties.getPerfCaseConfigs();
                if (perfCaseConfigs != null && !perfCaseConfigs.isEmpty()) {
                    try {
                        int pNum = overrideParams.containsKey("topicPartitionNum")
                                ? Integer.parseInt(String.valueOf(overrideParams.get("topicPartitionNum")).trim())
                                : Integer.parseInt(String.valueOf(overrideParams.get("partitionNum")).trim());
                        if (pNum > 0) {
                            for (TlqcnProperties.PerfCaseConfig pc : perfCaseConfigs) {
                                pc.setTopicPartitionNum(pNum);
                            }
                        }
                    } catch (Exception ignored) {}
                }
            }
            perfTestService.refreshParams();
        } else {
            TlqcnProperties.FunctionTestConfig funcConfig = tlqcnProperties.getFunctionTestConfig();
            if (funcConfig != null) {
                if (overrideParams.containsKey("topic")) {
                    funcConfig.setTopic(String.valueOf(overrideParams.get("topic")));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        funcConfig.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("consumerNum")) {
                    try {
                        funcConfig.setConsumerNum(Integer.parseInt(String.valueOf(overrideParams.get("consumerNum"))));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("topicPartitionNum")) {
                    try {
                        funcConfig.setTopicPartitionNum(Integer.parseInt(String.valueOf(overrideParams.get("topicPartitionNum"))));
                    } catch (Exception ignored) {
                    }
                }
            }
            if ("messageTtlTest".equals(caseKey) && overrideParams.containsKey("ttlSec")) {
                try {
                    int customTtl = Integer.parseInt(String.valueOf(overrideParams.get("ttlSec")));
                    if (customTtl > 0) {
                        functionTestService.setTtlSec(customTtl);
                    }
                } catch (Exception ignored) {
                }
            }
            functionTestService.setCustomCaseParams(overrideParams);
            functionTestService.refreshParams();
        }
    }

    /**
     * 根据 caseKey 分发调用对应的方法
     */
    private void dispatchCase(String caseKey, Map<String, Object> params) {
        switch (caseKey) {
            // ----- 原生功能测试 -----
            case "syncSendTest": functionTestService.syncSendTest(); break;
            case "asyncSendTest": functionTestService.asyncSendTest(); break;
            case "onewaySendTest": functionTestService.onewaySendTest(); break;
            case "subscribeTypeTest": functionTestService.subscribeTypeTest(); break;
            case "messageFilterTest": functionTestService.messageFilterTest(); break;
            case "messageSeekTest": functionTestService.messageSeekTest(); break;
            case "broadcastConsumeTest": functionTestService.broadcastConsumeTest(); break;
            case "messageTtlTest": functionTestService.messageTtlTest(); break;
            case "deadLetterQueueTest": functionTestService.deadLetterQueueTest(); break;
            case "consumerRetryTest": functionTestService.consumerRetryTest(); break;
            case "delayMessageTest": functionTestService.delayMessageTest(); break;
            case "multiDelayConcurrentTest": functionTestService.multiDelayConcurrentTest(); break;
            case "scheduledMessageTest": functionTestService.scheduledMessageTest(); break;
            case "messageOrderTest": functionTestService.messageOrderTest(); break;
            case "partitionOrderTest": functionTestService.partitionOrderTest(); break;
            case "orderMessageRetryTest": functionTestService.orderMessageRetryTest(); break;
            case "gmMessageTest": functionTestService.gmMessageTest(); break;
            case "gmTlsTest": functionTestService.gmTlsTest(); break;
            case "messagePriorityTest": functionTestService.messagePriorityTest(); break;
            case "failoverTest": functionTestService.failoverTest(); break;
            case "transactionTest": functionTestService.transactionTest(); break;
            case "transactionRollbackTest": functionTestService.transactionRollbackTest(); break;
            case "messageIdempotentTest": functionTestService.messageIdempotentTest(); break;
            case "batchSendTest": functionTestService.batchSendTest(); break;
            case "manualAckTest": functionTestService.manualAckTest(); break;
            case "autoDeleteSubTest": functionTestService.autoDeleteSubTest(); break;
            case "maxMessageSizeRejectTest": functionTestService.maxMessageSizeRejectTest(); break;
            case "backpressureTest": functionTestService.backpressureTest(); break;

            // ----- RocketMQ 协议测试 -----
            case "rotSyncSendTest": rotTestService.syncSendTest(); break;
            case "rotAsyncSendTest": rotTestService.asyncSendTest(); break;
            case "rotOnewaySendTest": rotTestService.onewaySendTest(); break;
            case "rotConsumerPullTest": rotTestService.consumerPullTest(); break;
            case "rotConsumerPushTest": rotTestService.consumerPushTest(); break;

            // ----- AMQP / RabbitMQ 协议测试 -----
            case "aotDefaultExchangeTest": aotTestService.defaultExchangeTest(); break;
            case "aotDirectExchangeTest": aotTestService.directExchangeTest(); break;
            case "aotFanoutExchangeTest": aotTestService.fanoutExchangeTest(); break;
            case "aotTopicExchangeTest": aotTestService.topicExchangeTest(); break;

            // ----- Kafka 协议测试 -----
            case "kotSyncSendTest": kotTestService.syncSendTest(); break;
            case "kotSimpleConsumerTest": kotTestService.simpleConsumerTest(); break;

            // ----- MQTT 协议测试 -----
            case "motSimpleTest": motTestService.simpleTest(); break;

            // ----- JMS 规范测试 -----
            case "jms1P2PTest": jmsTestService.jms1P2PTest(); break;
            case "jms1PubSubTest": jmsTestService.jms1PubSubTest(); break;
            case "jms2P2PTest": jmsTestService.jms2P2PTest(); break;
            case "jms2PubSubTest": jmsTestService.jms2PubSubTest(); break;

            // ----- 性能基准压测 -----
            case "perfSyncTest": runPerfTest(0, params); break;
            case "perfAsyncTest": runPerfTest(1, params); break;
            case "perfS2cTest": runPerfTest(3, params); break;
            case "perfTxTest": runPerfTest(2, params); break;

            default:
                throw new UnsupportedOperationException("未实现的用例分发: " + caseKey);
        }
    }

    private void runPerfTest(int mode, Map<String, Object> params) {
        List<TlqcnProperties.PerfCaseConfig> configs = tlqcnProperties.getPerfCaseConfigs();
        TlqcnProperties.PerfCaseConfig c = (configs != null && !configs.isEmpty()) ? configs.get(0) : new TlqcnProperties.PerfCaseConfig();

        int producerNum = getInt(params, "producerNum", c.getProducerNum() > 0 ? c.getProducerNum() : 1);
        int consumerNum = getInt(params, "consumerNum", c.getConsumerNum() > 0 ? c.getConsumerNum() : 1);
        int topicPartitionNum = getInt(params, "topicPartitionNum", -1);
        if (topicPartitionNum <= 0) {
            topicPartitionNum = getInt(params, "partitionNum", c.getTopicPartitionNum() > 0 ? c.getTopicPartitionNum() : 3);
        }
        int msgSize = getInt(params, "msgSize", c.getMsgSize() > 0 ? c.getMsgSize() : 1024);
        int perProducerThreadNum = getInt(params, "perProducerThreadNum", c.getPerProducerThreadNum() > 0 ? c.getPerProducerThreadNum() : 1);
        boolean consumeAfterSend = c.isConsumeAfterSend();
        boolean syncAck = c.isSyncAck();
        if (params != null && params.containsKey("consumeAfterSend")) {
            consumeAfterSend = Boolean.parseBoolean(String.valueOf(params.get("consumeAfterSend")));
        }
        if (params != null && params.containsKey("syncAck")) {
            syncAck = Boolean.parseBoolean(String.valueOf(params.get("syncAck")));
        }

        if (mode == 0) {
            perfTestService.syncPerfTest(producerNum, consumerNum, topicPartitionNum,
                    msgSize, perProducerThreadNum, consumeAfterSend, syncAck);
        } else if (mode == 1) {
            perfTestService.asyncPerfTest(producerNum, consumerNum, topicPartitionNum,
                    msgSize, perProducerThreadNum, consumeAfterSend, syncAck);
        } else if (mode == 2) {
            perfTestService.txPerfTest(producerNum, consumerNum, topicPartitionNum,
                    msgSize, perProducerThreadNum, consumeAfterSend, syncAck);
        } else if (mode == 3) {
            double defaultThreshold = (c.getS2cRtThresholdMs() > 0) ? c.getS2cRtThresholdMs()
                    : ((tlqcnProperties.getPerfParamConfigs() != null && tlqcnProperties.getPerfParamConfigs().getS2cRtThresholdMs() > 0)
                    ? tlqcnProperties.getPerfParamConfigs().getS2cRtThresholdMs() : 0.0);
            double s2cThreshold = getDouble(params, "s2cRtThresholdMs", defaultThreshold);
            perfTestService.s2cPerfTest(producerNum, consumerNum, topicPartitionNum,
                    msgSize, perProducerThreadNum, consumeAfterSend, syncAck, s2cThreshold);
        }
    }

    private int getInt(Map<String, Object> params, String key, int defaultVal) {
        if (params == null || !params.containsKey(key)) return defaultVal;
        try {
            return Integer.parseInt(String.valueOf(params.get(key)).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    private double getDouble(Map<String, Object> params, String key, double defaultVal) {
        if (params == null || !params.containsKey(key)) return defaultVal;
        try {
            return Double.parseDouble(String.valueOf(params.get(key)).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    /**
     * 注册所有用例元数据
     */
    private void registerAllCases() {
        // 1. 原生功能测试
        addCase("syncSendTest", "同步发送测试", "FUNCTION", "POC 1.2", "Producer.send 同步发送，验证 SendResult 与 MessageId");
        addCase("asyncSendTest", "异步发送测试", "FUNCTION", "POC 1.3", "Producer.sendAsync 异步回调，验证 CompletableFuture 回调机制");
        addCase("onewaySendTest", "单向发送测试", "FUNCTION", "POC 1.4", "非阻塞单向发送，调用耗时 <1ms，消费端全量接收");
        addCase("subscribeTypeTest", "订阅模式测试", "FUNCTION", "POC 5.1", "Exclusive(独占)、Failover(主备)、Shared(共享)、Key_Shared(按Key保序)");
        addCase("messageFilterTest", "属性与SQL92过滤", "FUNCTION", "POC 5.3 & 5.4", "基于 Property 标签过滤与 SQL92 表达式服务端精准过滤");
        addCase("messageSeekTest", "消息回溯消费测试", "FUNCTION", "POC 5.8 & 8.5", "通过 Admin API 重置游标 Cursor / 位点，回溯消费历史消息");
        addCase("broadcastConsumeTest", "广播消费测试", "FUNCTION", "POC 5.2", "多个 Reader 实例独立并行消费全量消息");
        addCase("messageTtlTest", "消息存活时间测试 (TTL)", "FUNCTION", "POC 5.7", "设置消息 TTL，超时未消费自动过期失效");
        addCase("deadLetterQueueTest", "死信队列测试 (DLQ)", "FUNCTION", "POC 5.6", "持续消费失败达到最大重试次数后转入 %DLQ% 隔离队列");
        addCase("consumerRetryTest", "消费失败重试测试", "FUNCTION", "POC 5.5", "negativeAcknowledge 触发阶梯递增退避重试并在最终成功");
        addCase("delayMessageTest", "固定级别延时消息", "FUNCTION", "POC 3.1", "使用 deliverAfter 延迟指定秒数投递，验证准时到达");
        addCase("multiDelayConcurrentTest", "多延时级别并发测试", "FUNCTION", "POC 3.2", "5s/10s/20s 三档延迟并发发送，准时到达且互不干扰");
        addCase("scheduledMessageTest", "任意时间定时消息", "FUNCTION", "POC 8.6", "使用 deliverAt(timestamp) 精确指定未来时间戳准时投递");
        addCase("messageOrderTest", "全局顺序消息测试", "FUNCTION", "POC 2.1", "非分区单队列 Exclusive 订阅，1~10000 序号严格保序");
        addCase("partitionOrderTest", "分区顺序消息测试", "FUNCTION", "POC 2.2", "多 Key 发往分区 Topic，Key_Shared 消费同 Key 保序、不同 Key 并发");
        addCase("orderMessageRetryTest", "顺序消息重试测试", "FUNCTION", "POC 2.3", "顺序消费模拟中间某条失败重试，重试完成后顺序严格不乱");
        addCase("gmMessageTest", "国密算法消息加解密", "FUNCTION", "POC 6.1 & 6.2", "基于 Kona Crypto SM2/SM4 算法的消息端到端加密与验签");
        addCase("gmTlsTest", "国密 TLS 传输通道", "FUNCTION", "POC 6.3", "基于 Kona SSL 国密 TLS 通道加密传输收发");
        addCase("messagePriorityTest", "消息优先级测试", "FUNCTION", "POC 3.20", "高优先级消息队列优先拉取与消费验证");
        addCase("failoverTest", "集群容灾自动切换", "FUNCTION", "POC 5.1", "模拟主节点故障自动切换至从备节点，业务不中断");
        addCase("transactionTest", "事务消息提交测试", "FUNCTION", "POC 3.11", "开启两阶段事务生产，成功 commit 后消费端可见");
        addCase("transactionRollbackTest", "事务消息回滚测试", "FUNCTION", "POC 3.12", "开启两阶段事务生产，执行 abort 回滚后消费端不可见");
        addCase("messageIdempotentTest", "消息幂等防重测试", "FUNCTION", "POC 3.26", "基于 MessageKey 标识，模拟重复投递被业务层精准拦截");
        addCase("batchSendTest", "批量消息发送测试", "FUNCTION", "POC 3.13", "多条消息打包批量发送，验证高吞吐与消费完整性");
        addCase("manualAckTest", "手动确认与拒绝 (ACK/NACK)", "FUNCTION", "POC 3.17", "单条与批量手动 ACK 删除消息，NACK 重新投递");
        addCase("autoDeleteSubTest", "自动删除订阅测试", "FUNCTION", "POC 3.18", "NonDurable 订阅在消费者断开后自动删除，Durable 对照保留");
        addCase("maxMessageSizeRejectTest", "消息超长拒绝测试", "FUNCTION", "POC 3.5", "设置 maxMessageSize，验证超大消息按策略拒绝");
        addCase("backpressureTest", "生产端背压限流测试", "FUNCTION", "POC 5.3", "慢消费积压下验证 Producer 阻塞限流与堆内存防 OOM");

        // 2. RocketMQ 适配
        addCase("rotSyncSendTest", "RocketMQ 同步发送", "ROT", "POC 3.2", "原生 DefaultMQProducer 同步发送");
        addCase("rotAsyncSendTest", "RocketMQ 异步发送", "ROT", "POC 3.3", "原生 DefaultMQProducer send+SendCallback 异步回调");
        addCase("rotOnewaySendTest", "RocketMQ 单向发送", "ROT", "POC 3.4", "原生 DefaultMQProducer sendOneway 单向快速发送");
        addCase("rotConsumerPullTest", "RocketMQ 拉取消费", "ROT", "POC 3.14", "原生 DefaultLitePullConsumer 批量拉取消费");
        addCase("rotConsumerPushTest", "RocketMQ 推送消费", "ROT", "POC 3.15", "原生 DefaultMQPushConsumer 监听器推送消费");

        // 3. AMQP / RabbitMQ 适配
        addCase("aotDefaultExchangeTest", "AMQP 默认交换机路由", "AOT", "POC 4.1", "RabbitMQ 原生 client 发送到默认交换机并路由到同名队列");
        addCase("aotDirectExchangeTest", "AMQP 直连交换机路由", "AOT", "POC 4.2", "Direct Exchange 精准 routingKey 绑定路由");
        addCase("aotFanoutExchangeTest", "AMQP 广播交换机路由", "AOT", "POC 4.3", "Fanout Exchange 忽略路由键广播到所有绑定队列");
        addCase("aotTopicExchangeTest", "AMQP 通配符主题路由", "AOT", "POC 4.4", "Topic Exchange 基于 * 和 # 通配符模糊匹配路由");

        // 4. Kafka 适配
        addCase("kotSyncSendTest", "Kafka 原生同步发送", "KOT", "POC 4.5", "KafkaProducer 同步发送 Record 并校验 RecordMetadata");
        addCase("kotSimpleConsumerTest", "Kafka 原生拉取消费", "KOT", "POC 4.6", "KafkaConsumer poll 循环消费消息并提交 offset");

        // 5. MQTT 适配
        addCase("motSimpleTest", "MQTT 原生发布订阅", "MOT", "POC 4.7", "Eclipse Paho MqttClient 发布与订阅消息");

        // 6. JMS 规范适配
        addCase("jms1P2PTest", "JMS 1.1 点对点 (P2P Queue)", "JMS", "POC 4.8", "QueueConnection / QueueSession 点对点队列收发");
        addCase("jms1PubSubTest", "JMS 1.1 发布订阅 (Pub/Sub)", "JMS", "POC 4.9", "TopicConnection / TopicSession 发布订阅主题收发");
        addCase("jms2P2PTest", "JMS 2.0 点对点 (P2P Queue)", "JMS", "POC 4.10", "JMSContext 简化 API 点对点队列收发");
        addCase("jms2PubSubTest", "JMS 2.0 发布订阅 (Pub/Sub)", "JMS", "POC 4.11", "JMSContext 简化 API 发布订阅主题收发");

        // 7. 性能基准压测
        addCase("perfSyncTest", "纯普通消息同步压测", "PERF", "POC 9.1", "多线程同步发送高并发吞吐量与时延压测");
        addCase("perfAsyncTest", "纯普通消息异步压测", "PERF", "POC 9.2", "多线程异步并发大吞吐发送压测");
        addCase("perfS2cTest", "端到端生产到消费时延压测", "PERF", "POC 9.3", "端到端生产到消费 S2C 传输时延压测，实时统计 Avg/P99 RT 验证 <15ms 达标值");
        addCase("perfTxTest", "事务消息性能压测", "PERF", "POC 9.5", "事务消息两阶段提交吞吐量与 Avg/P99 提交时延压测");

        refreshCaseEnabledStatus();
    }

    private Map<String, Object> buildCaseDefaultParams(String caseKey, String category) {
        Map<String, Object> p = new LinkedHashMap<>();
        String defaultFuncTopic = (tlqcnProperties.getFunctionTestConfig() != null) ? tlqcnProperties.getFunctionTestConfig().getTopic() : "testTopic7";
        int defaultFuncMsgNum = (tlqcnProperties.getFunctionTestConfig() != null) ? tlqcnProperties.getFunctionTestConfig().getMsgNum() : 10;
        int defaultConsumerNum = (tlqcnProperties.getFunctionTestConfig() != null) ? tlqcnProperties.getFunctionTestConfig().getConsumerNum() : 1;
        int defaultPartitions = (tlqcnProperties.getFunctionTestConfig() != null) ? tlqcnProperties.getFunctionTestConfig().getTopicPartitionNum() : 3;

        switch (caseKey) {
            case "syncSendTest":
            case "asyncSendTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", defaultFuncMsgNum);
                p.put("consumerNum", defaultConsumerNum);
                break;
            case "onewaySendTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 20);
                break;
            case "subscribeTypeTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", Math.max(defaultFuncMsgNum, 10));
                p.put("consumerNum", defaultConsumerNum > 1 ? defaultConsumerNum : 2);
                break;
            case "messageFilterTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 10);
                p.put("sqlExpr", "tag1 IS NOT NULL AND (tag1 IN ('123', '345'))");
                break;
            case "messageSeekTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 10);
                p.put("seekIndex", 5);
                break;
            case "broadcastConsumeTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 10);
                p.put("readerCount", 3);
                break;
            case "messageTtlTest":
                p.put("topic", defaultFuncTopic);
                p.put("ttlSec", 10);
                break;
            case "deadLetterQueueTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 5);
                p.put("maxRedeliveries", 2);
                break;
            case "consumerRetryTest":
                p.put("topic", defaultFuncTopic);
                p.put("maxRetry", 3);
                p.put("nackDelaySec", 2);
                break;
            case "delayMessageTest":
                p.put("topic", defaultFuncTopic);
                p.put("delaySec", 5);
                break;
            case "multiDelayConcurrentTest":
                p.put("topic", defaultFuncTopic);
                p.put("delays", "3,6,9");
                p.put("countPerLevel", 2);
                break;
            case "scheduledMessageTest":
                p.put("topic", defaultFuncTopic);
                p.put("scheduleDelaySec", 5);
                break;
            case "messageOrderTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 10);
                break;
            case "partitionOrderTest":
                p.put("topic", defaultFuncTopic);
                p.put("partitionNum", defaultPartitions);
                p.put("msgPerKey", 10);
                break;
            case "orderMessageRetryTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 10);
                p.put("failSeq", 3);
                break;
            case "gmMessageTest":
                p.put("topic", defaultFuncTopic);
                p.put("publicKeyPath", tlqcnProperties.getFunctionTestConfig() != null && tlqcnProperties.getFunctionTestConfig().getPublicKeyPath() != null ? tlqcnProperties.getFunctionTestConfig().getPublicKeyPath() : "");
                p.put("privateKeyPath", tlqcnProperties.getFunctionTestConfig() != null && tlqcnProperties.getFunctionTestConfig().getPrivateKeyPath() != null ? tlqcnProperties.getFunctionTestConfig().getPrivateKeyPath() : "");
                break;
            case "gmTlsTest":
                p.put("serviceUrl", tlqcnProperties.getClient() != null && tlqcnProperties.getClient().getServiceUrl() != null ? tlqcnProperties.getClient().getServiceUrl() : "");
                break;
            case "messagePriorityTest":
                p.put("topic", defaultFuncTopic);
                p.put("priorityCount", 3);
                break;
            case "failoverTest":
                p.put("topic", defaultFuncTopic);
                p.put("msgNum", 5);
                break;
            case "transactionTest":
            case "transactionRollbackTest":
            case "messageIdempotentTest":
            case "autoDeleteSubTest":
                p.put("topic", defaultFuncTopic);
                break;
            case "batchSendTest":
                p.put("topic", defaultFuncTopic);
                p.put("batchSize", 500);
                break;
            case "manualAckTest":
                p.put("topic", defaultFuncTopic);
                p.put("nackDelaySec", 3);
                break;
            case "maxMessageSizeRejectTest":
                p.put("topic", defaultFuncTopic);
                p.put("maxSizeByte", 1024);
                break;
            case "backpressureTest":
                p.put("topic", defaultFuncTopic);
                p.put("maxPending", 50);
                p.put("msgSize", 32768);
                p.put("testDurationMs", 10000);
                p.put("slowConsumeSleepMs", 200);
                break;

            // ROT
            case "rotSyncSendTest":
            case "rotAsyncSendTest":
            case "rotOnewaySendTest":
                if (tlqcnProperties.getRotTestConfig() != null) {
                    p.put("topic", tlqcnProperties.getRotTestConfig().getTopic());
                    p.put("msgNum", tlqcnProperties.getRotTestConfig().getMsgNum());
                    p.put("tag", tlqcnProperties.getRotTestConfig().getTag() != null ? tlqcnProperties.getRotTestConfig().getTag() : "*");
                }
                break;
            case "rotConsumerPullTest":
            case "rotConsumerPushTest":
                if (tlqcnProperties.getRotTestConfig() != null) {
                    p.put("topic", tlqcnProperties.getRotTestConfig().getTopic());
                    p.put("msgNum", tlqcnProperties.getRotTestConfig().getMsgNum());
                    p.put("tag", tlqcnProperties.getRotTestConfig().getTag() != null ? tlqcnProperties.getRotTestConfig().getTag() : "*");
                    p.put("consumerGroup", tlqcnProperties.getRotTestConfig().getConsumerGroup());
                }
                break;

            // AOT
            case "aotDefaultExchangeTest":
            case "aotFanoutExchangeTest":
                if (tlqcnProperties.getAotTestConfig() != null) {
                    p.put("virtualHost", tlqcnProperties.getAotTestConfig().getVirtualHost() != null ? tlqcnProperties.getAotTestConfig().getVirtualHost() : "/");
                    p.put("username", tlqcnProperties.getAotTestConfig().getUsername() != null ? tlqcnProperties.getAotTestConfig().getUsername() : "guest");
                    p.put("exchange", tlqcnProperties.getAotTestConfig().getExchangeName());
                    p.put("queue", tlqcnProperties.getAotTestConfig().getQueueName());
                    p.put("msgNum", tlqcnProperties.getAotTestConfig().getMsgNum());
                }
                break;
            case "aotDirectExchangeTest":
            case "aotTopicExchangeTest":
                if (tlqcnProperties.getAotTestConfig() != null) {
                    p.put("virtualHost", tlqcnProperties.getAotTestConfig().getVirtualHost() != null ? tlqcnProperties.getAotTestConfig().getVirtualHost() : "/");
                    p.put("username", tlqcnProperties.getAotTestConfig().getUsername() != null ? tlqcnProperties.getAotTestConfig().getUsername() : "guest");
                    p.put("exchange", tlqcnProperties.getAotTestConfig().getExchangeName());
                    p.put("queue", tlqcnProperties.getAotTestConfig().getQueueName());
                    p.put("routingKey", tlqcnProperties.getAotTestConfig().getRoutingKeys() != null ? tlqcnProperties.getAotTestConfig().getRoutingKeys() : "test.key");
                    p.put("msgNum", tlqcnProperties.getAotTestConfig().getMsgNum());
                }
                break;

            // KOT
            case "kotSyncSendTest":
            case "kotSimpleConsumerTest":
                if (tlqcnProperties.getKotTestConfig() != null) {
                    p.put("topic", tlqcnProperties.getKotTestConfig().getTopic());
                    p.put("msgNum", tlqcnProperties.getKotTestConfig().getMsgNum());
                }
                break;

            // MOT
            case "motSimpleTest":
                if (tlqcnProperties.getMotTestConfig() != null) {
                    p.put("topic", tlqcnProperties.getMotTestConfig().getTopic());
                    p.put("msgNum", tlqcnProperties.getMotTestConfig().getMsgNum());
                    p.put("qos", tlqcnProperties.getMotTestConfig().getQos());
                }
                break;

            // JMS
            case "jms1P2PTest":
            case "jms1PubSubTest":
            case "jms2P2PTest":
            case "jms2PubSubTest":
                if (tlqcnProperties.getJmsTestConfig() != null) {
                    p.put("topic", tlqcnProperties.getJmsTestConfig().getTopic());
                    p.put("msgNum", tlqcnProperties.getJmsTestConfig().getMsgNum());
                }
                break;

            // PERF
            case "perfSyncTest":
            case "perfAsyncTest":
            case "perfS2cTest":
            case "perfTxTest":
                if (tlqcnProperties.getPerfParamConfigs() != null) {
                    p.put("topic", tlqcnProperties.getPerfParamConfigs().getTopic());
                    p.put("testTimePerCase", tlqcnProperties.getPerfParamConfigs().getTestTimePerCase());
                }
                List<TlqcnProperties.PerfCaseConfig> perfConfigs = tlqcnProperties.getPerfCaseConfigs();
                if (perfConfigs != null && !perfConfigs.isEmpty()) {
                    TlqcnProperties.PerfCaseConfig pc = perfConfigs.get(0);
                    p.put("producerNum", pc.getProducerNum());
                    p.put("consumerNum", pc.getConsumerNum());
                    p.put("topicPartitionNum", pc.getTopicPartitionNum());
                    p.put("msgSize", pc.getMsgSize());
                    p.put("perProducerThreadNum", pc.getPerProducerThreadNum());
                }
                if ("perfS2cTest".equals(caseKey)) {
                    double threshold = 0.0;
                    if (perfConfigs != null && !perfConfigs.isEmpty() && perfConfigs.get(0).getS2cRtThresholdMs() > 0) {
                        threshold = perfConfigs.get(0).getS2cRtThresholdMs();
                    } else if (tlqcnProperties.getPerfParamConfigs() != null && tlqcnProperties.getPerfParamConfigs().getS2cRtThresholdMs() > 0) {
                        threshold = tlqcnProperties.getPerfParamConfigs().getS2cRtThresholdMs();
                    }
                    p.put("s2cRtThresholdMs", threshold > 0 ? threshold : "");
                }
                break;

            default:
                if ("FUNCTION".equals(category)) {
                    p.put("topic", defaultFuncTopic);
                    p.put("msgNum", defaultFuncMsgNum);
                }
                break;
        }
        return p;
    }

    private void addCase(String caseKey, String name, String category, String pocSection, String description) {
        Map<String, Object> defaultParams = buildCaseDefaultParams(caseKey, category);

        TestCaseMeta meta = TestCaseMeta.builder()
                .caseKey(caseKey)
                .name(name)
                .category(category)
                .pocSection(pocSection)
                .description(description)
                .enabled(false)
                .params(defaultParams)
                .build();

        registeredCases.put(caseKey, meta);
    }

    /**
     * 刷新所有注册用例的默认参数与启用开关（根据当前生效的 TlqcnProperties）
     */
    public void refreshAllCaseParams() {
        refreshCaseEnabledStatus();
        for (TestCaseMeta meta : registeredCases.values()) {
            Map<String, Object> refreshed = buildCaseDefaultParams(meta.getCaseKey(), meta.getCategory());
            meta.setParams(refreshed);
        }
    }

    /**
     * 根据当前的 TlqcnProperties 刷新用例 enabled 开关
     */
    public void refreshCaseEnabledStatus() {
        TlqcnProperties.FunctionTestConfig fc = tlqcnProperties.getFunctionTestConfig();
        if (fc != null) {
            setCaseEnabled("syncSendTest", fc.isEnabledSyncSendTest());
            setCaseEnabled("asyncSendTest", fc.isEnabledAsyncSendTest());
            setCaseEnabled("onewaySendTest", fc.isEnabledOnewaySendTest());
            setCaseEnabled("subscribeTypeTest", fc.isEnabledSubscribeTypeTest());
            setCaseEnabled("messageFilterTest", fc.isEnabledMessageFilterTest());
            setCaseEnabled("messageSeekTest", fc.isEnabledMessageSeekTest());
            setCaseEnabled("broadcastConsumeTest", fc.isEnabledBroadcastConsumeTest());
            setCaseEnabled("messageTtlTest", fc.isEnabledMessageTtlTest());
            setCaseEnabled("deadLetterQueueTest", fc.isEnabledDeadLetterQueueTest());
            setCaseEnabled("consumerRetryTest", fc.isEnabledConsumerRetryTest());
            setCaseEnabled("delayMessageTest", fc.isEnabledDelayMessageTest());
            setCaseEnabled("multiDelayConcurrentTest", fc.isEnabledMultiDelayConcurrentTest());
            setCaseEnabled("scheduledMessageTest", fc.isEnabledScheduledMessageTest());
            setCaseEnabled("messageOrderTest", fc.isEnabledMessageOrderTest());
            setCaseEnabled("partitionOrderTest", fc.isEnabledPartitionOrderTest());
            setCaseEnabled("orderMessageRetryTest", fc.isEnabledOrderMessageRetryTest());
            setCaseEnabled("gmMessageTest", fc.isEnabledGmMessageTest());
            setCaseEnabled("gmTlsTest", fc.isEnabledGmTlsTest());
            setCaseEnabled("messagePriorityTest", fc.isEnabledMessagePriorityTest());
            setCaseEnabled("failoverTest", fc.isEnabledFailoverTest());
            setCaseEnabled("transactionTest", fc.isEnabledTransactionTest());
            setCaseEnabled("transactionRollbackTest", fc.isEnabledTransactionRollbackTest());
            setCaseEnabled("messageIdempotentTest", fc.isEnabledMessageIdempotentTest());
            setCaseEnabled("batchSendTest", fc.isEnabledBatchSendTest());
            setCaseEnabled("manualAckTest", fc.isEnabledManualAckTest());
            setCaseEnabled("autoDeleteSubTest", fc.isEnabledAutoDeleteSubTest());
            setCaseEnabled("maxMessageSizeRejectTest", fc.isEnabledMaxMessageSizeRejectTest());
            setCaseEnabled("backpressureTest", fc.isEnabledBackpressureTest());
        }

        TlqcnProperties.RotTestConfig rc = tlqcnProperties.getRotTestConfig();
        if (rc != null) {
            setCaseEnabled("rotSyncSendTest", rc.isEnabledSyncSendTest());
            setCaseEnabled("rotAsyncSendTest", rc.isEnabledAsyncSendTest());
            setCaseEnabled("rotOnewaySendTest", rc.isEnabledOnewaySendTest());
            setCaseEnabled("rotConsumerPullTest", rc.isEnabledConsumerPullTest());
            setCaseEnabled("rotConsumerPushTest", rc.isEnabledConsumerPushTest());
        }

        TlqcnProperties.AotTestConfig ac = tlqcnProperties.getAotTestConfig();
        if (ac != null) {
            setCaseEnabled("aotDefaultExchangeTest", ac.isEnabledDefaultExchangeTest() || ac.isEnabledDefaulExchangeTest());
            setCaseEnabled("aotDirectExchangeTest", ac.isEnabledDirectExchangeTest());
            setCaseEnabled("aotFanoutExchangeTest", ac.isEnabledFanoutExchangeTest());
            setCaseEnabled("aotTopicExchangeTest", ac.isEnabledTopicExchangeTest());
        }

        TlqcnProperties.KotTestConfig kc = tlqcnProperties.getKotTestConfig();
        if (kc != null) {
            setCaseEnabled("kotSyncSendTest", kc.isEnabledSyncSendTest());
            setCaseEnabled("kotSimpleConsumerTest", kc.isEnabledSimpleConsumerTest());
        }

        TlqcnProperties.MotTestConfig mc = tlqcnProperties.getMotTestConfig();
        if (mc != null) {
            setCaseEnabled("motSimpleTest", mc.isEnabledSimpleTest());
        }

        TlqcnProperties.JmsTestConfig jc = tlqcnProperties.getJmsTestConfig();
        if (jc != null) {
            setCaseEnabled("jms1P2PTest", jc.isEnabledJms1P2PTest());
            setCaseEnabled("jms1PubSubTest", jc.isEnabledJms1PubSubTest());
            setCaseEnabled("jms2P2PTest", jc.isEnabledJms2P2PTest());
            setCaseEnabled("jms2PubSubTest", jc.isEnabledJms2PubSubTest());
        }

        TlqcnProperties.PerfParamConfig pc = tlqcnProperties.getPerfParamConfigs();
        if (pc != null) {
            setCaseEnabled("perfSyncTest", pc.isEnablePerfSyncTest());
            setCaseEnabled("perfAsyncTest", pc.isEnablePerfAsyncTest());
            setCaseEnabled("perfS2cTest", pc.isEnablePerfS2cTest());
            setCaseEnabled("perfTxTest", pc.isEnablePerfTxTest());
        }
    }

    private void setCaseEnabled(String caseKey, boolean enabled) {
        TestCaseMeta meta = registeredCases.get(caseKey);
        if (meta != null) {
            meta.setEnabled(enabled);
        }
    }

    /**
     * 容器销毁或服务卸载时优雅关闭调度线程池与用例看门狗工作线程
     */
    @PreDestroy
    public synchronized void destroy() {
        if (caseWorkerExecutor != null) {
            try {
                caseWorkerExecutor.shutdownNow();
            } catch (Exception ignored) {
            }
        }
        if (executorService != null) {
            try {
                executorService.shutdownNow();
            } catch (Exception ignored) {
            }
        }
        log.info("[TestRunner] 调度引擎与工作线程池已安全释放");
    }
}
