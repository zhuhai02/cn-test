package com.tongtech.cntest.service;

import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.AuthenticationFactory;
import com.tongtech.tlqcn.client.api.ClientBuilder;
import com.tongtech.tlqcn.client.api.Consumer;
import com.tongtech.tlqcn.client.api.Producer;
import com.tongtech.tlqcn.client.api.Schema;
import com.tongtech.tlqcn.client.api.SubscriptionType;
import com.tongtech.tlqcn.client.api.TlqcnClient;
import com.tongtech.tlqcn.client.api.TlqcnClientException;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.service.api.PerfTestService;
import com.tongtech.cntest.utils.PaddingDecimalFormat;
import com.tongtech.cntest.utils.TestLogHelper;

import jakarta.annotation.PreDestroy;

import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * TLQ-CN 性能基准压测服务实现类
 * 覆盖同步发送与消费 (POC-9.1)、异步高频发送 (POC-9.2) 与事务消息性能 (POC-9.5)
 */
@Service
public class PerfTestServiceImpl implements PerfTestService {

    private static final Logger log = LoggerFactory.getLogger(PerfTestServiceImpl.class);
    private static final Logger producerLog = LoggerFactory.getLogger("PERF_PRODUCER_TEST_LOGGER");
    private static final Logger consumerLog = LoggerFactory.getLogger("PERF_CONSUMER_TEST_LOGGER");
    private static final Marker PERF_PRODUCER_TEST = MarkerFactory.getMarker("PERF_PRODUCER_TEST");
    private static final Marker PERF_CONSUMER_TEST = MarkerFactory.getMarker("PERF_CONSUMER_TEST");

    private static final LongAdder messagesSent = new LongAdder();
    private static final LongAdder bytesSent = new LongAdder();
    private static final LongAdder messagesReceived = new LongAdder();
    private static final LongAdder bytesReceived = new LongAdder();

    // O(1) 无锁限流采样队列与配额计数器 (单窗口上限 10000 样本)
    private static final ConcurrentLinkedQueue<Long> latencySamples = new ConcurrentLinkedQueue<>();
    private static final AtomicLong sampleCount = new AtomicLong(0);

    // 端到端 (S2C: Send-to-Consume) 采样队列与配额计数器 (对标 POC 9.3，单窗口上限 10000 样本)
    private static final ConcurrentLinkedQueue<Long> s2cLatencySamples = new ConcurrentLinkedQueue<>();
    private static final AtomicLong s2cSampleCount = new AtomicLong(0);

    // 全局累积端到端指标统计（用于整场用例达标裁决）
    private final LongAdder globalS2cTotalNs = new LongAdder();
    private final LongAdder globalS2cCount = new LongAdder();
    private static final ConcurrentLinkedQueue<Long> allTimeS2cSamples = new ConcurrentLinkedQueue<>();
    private static final AtomicLong allTimeS2cSampleCount = new AtomicLong(0);

    static final DecimalFormat THROUGHPUTFORMAT = new PaddingDecimalFormat("0.0", 8);

    // 生产与消费独立控制信号，消除先发后收与并发模式下的竞态干扰
    private final AtomicBoolean isProduceStop = new AtomicBoolean(false);
    private final AtomicBoolean isConsumeStop = new AtomicBoolean(false);
    private final AtomicBoolean isTesting = new AtomicBoolean(false);
    private final AtomicBoolean isClientFailed = new AtomicBoolean(false);
    private volatile Future<?> metricsReporterFuture = null;

    private final AtomicLong produceNum = new AtomicLong(0);
    private final AtomicLong consumerNumCount = new AtomicLong(0);
    private final AtomicLong sendFailCount = new AtomicLong(0);

    private String topic = "persistent://public/default/perf-test-topic";
    private boolean enabled;
    private long batchingMaxPublishDelay = 1;
    private long testTimePerCase = 10000;
    private int batchingMaxMessages = 1000;
    private long logInterval = 5000;
    private long caseInterval = 2000;
    private long closeTime = 2000;
    private double s2cRtThresholdMs = 0.0;
    private volatile double currentS2cThresholdMs = 0.0;

    private final ExecutorService perfTestExecutorService;
    private final TlqcnProperties tlqcnProperties;
    private final TlqcnClient initialSpringClient;
    private volatile TlqcnClient tlqcnClient;
    private final TlqcnAdmin initialSpringAdmin;
    private volatile TlqcnAdmin tlqcnAdmin;
    private String serviceUrl;
    private String serviceHttpUrl;

    @Autowired
    public PerfTestServiceImpl(TlqcnClient tlqcnClient,
                               @Autowired(required = false) TlqcnAdmin tlqcnAdmin,
                               ExecutorService perfTestExecutorService,
                               TlqcnProperties tlqcnProperties) {
        this.initialSpringClient = tlqcnClient;
        this.tlqcnClient = tlqcnClient;
        this.initialSpringAdmin = tlqcnAdmin;
        this.tlqcnAdmin = tlqcnAdmin;
        this.perfTestExecutorService = perfTestExecutorService;
        this.tlqcnProperties = tlqcnProperties;
        if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
            this.serviceUrl = tlqcnProperties.getClient().getServiceUrl();
            this.serviceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
        }
        refreshParams();
    }

    public PerfTestServiceImpl(TlqcnClient tlqcnClient,
                               ExecutorService perfTestExecutorService,
                               TlqcnProperties tlqcnProperties) {
        this(tlqcnClient, null, perfTestExecutorService, tlqcnProperties);
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties != null && tlqcnProperties.getPerfParamConfigs() != null) {
            TlqcnProperties.PerfParamConfig c = tlqcnProperties.getPerfParamConfigs();
            if (c.getTopic() != null && !c.getTopic().isBlank()) {
                this.topic = c.getTopic();
            }
            this.enabled = c.isEnabled();
            this.batchingMaxPublishDelay = c.getBatchingMaxPublishDelay();
            this.testTimePerCase = c.getTestTimePerCase();
            this.batchingMaxMessages = c.getBatchingMaxMessages();
            this.logInterval = c.getLogInterval();
            this.caseInterval = c.getCaseInterval();
            this.closeTime = c.getCloseTime();
            if (c.getS2cRtThresholdMs() > 0) {
                this.s2cRtThresholdMs = c.getS2cRtThresholdMs();
                this.currentS2cThresholdMs = c.getS2cRtThresholdMs();
            } else {
                this.s2cRtThresholdMs = 0.0;
                this.currentS2cThresholdMs = 0.0;
            }
        }
        if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
            String newServiceUrl = tlqcnProperties.getClient().getServiceUrl();
            if (newServiceUrl != null && !newServiceUrl.isBlank() && !newServiceUrl.equals(this.serviceUrl)) {
                rebuildTlqcnClient(newServiceUrl);
            }
            String newServiceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
            if (newServiceHttpUrl != null && !newServiceHttpUrl.isBlank() && !newServiceHttpUrl.equals(this.serviceHttpUrl)) {
                rebuildTlqcnAdmin(newServiceHttpUrl);
            }
        }
    }

    /**
     * O(1) 无锁限流采样：避免高吞吐下 ConcurrentLinkedQueue.size() O(N) 遍历引发性能雪崩
     */
    private static void recordLatency(long costNs) {
        if (sampleCount.get() < 10000 && sampleCount.incrementAndGet() <= 10000) {
            latencySamples.offer(costNs);
        }
    }

    /**
     * O(1) 端到端传输时延无锁限流采样 (窗口级)
     */
    private static void recordS2cLatency(long costNs) {
        if (s2cSampleCount.get() < 10000 && s2cSampleCount.incrementAndGet() <= 10000) {
            s2cLatencySamples.offer(costNs);
        }
    }

    /**
     * 全局端到端传输时延限流采样 (整场用例 P99 裁决级，上限 20000 样本)
     */
    private static void recordAllTimeS2c(long costNs) {
        if (allTimeS2cSampleCount.get() < 20000 && allTimeS2cSampleCount.incrementAndGet() <= 20000) {
            allTimeS2cSamples.offer(costNs);
        }
    }

    /**
     * 重置所有性能指标与状态标志
     */
    private void resetMetrics() {
        produceNum.set(0);
        consumerNumCount.set(0);
        sendFailCount.set(0);
        messagesSent.reset();
        bytesSent.reset();
        messagesReceived.reset();
        bytesReceived.reset();
        latencySamples.clear();
        sampleCount.set(0);
        s2cLatencySamples.clear();
        s2cSampleCount.set(0);
        globalS2cTotalNs.reset();
        globalS2cCount.reset();
        allTimeS2cSamples.clear();
        allTimeS2cSampleCount.set(0);
        isProduceStop.set(false);
        isConsumeStop.set(false);
        isClientFailed.set(false);
    }

    /**
     * 将用例开始横幅与配置信息同时记录至生产与消费专属日志文件
     */
    private void logPerfCaseStart(String caseCode, String caseName, String methodName, Map<String, Object> params) {
        TestLogHelper.logCaseStart(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, methodName, params);
        TestLogHelper.logCaseStart(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, methodName, params);
    }

    /**
     * 将执行步骤说明同时记录至生产与消费专属日志文件
     */
    private void logPerfStep(int stepIndex, int totalSteps, String stepDesc) {
        TestLogHelper.logStep(producerLog, PERF_PRODUCER_TEST, stepIndex, totalSteps, stepDesc);
        TestLogHelper.logStep(consumerLog, PERF_CONSUMER_TEST, stepIndex, totalSteps, stepDesc);
    }

    /**
     * 将用例判定结果同时记录至生产与消费专属日志文件
     */
    private void logPerfVerdict(String caseCode, String caseName, boolean pass, String summary, String detail) {
        TestLogHelper.logVerdict(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, summary, detail);
        TestLogHelper.logVerdict(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, summary, detail);
    }

    /**
     * 将用例结束横幅同时记录至生产与消费专属日志文件
     */
    private void logPerfCaseEnd(String caseCode, String caseName, boolean pass, long durationMs) {
        TestLogHelper.logCaseEnd(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, durationMs);
        TestLogHelper.logCaseEnd(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, durationMs);
    }

    /**
     * 统一客户端构建逻辑（携带认证 Token 与 IO/Listener 线程池参数）
     */
    private TlqcnClient buildClient(String url, boolean enableTransaction) throws TlqcnClientException {
        if (url == null || url.isBlank()) {
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
                url = tlqcnProperties.getClient().getServiceUrl();
            }
        }
        ClientBuilder builder = TlqcnClient.builder().serviceUrl(url);
        if (enableTransaction) {
            builder.enableTransaction(true);
        }
        if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
            if (tlqcnProperties.getClient().getAuthentication() != null
                    && tlqcnProperties.getClient().getAuthentication().isEnabled()) {
                builder.authentication(
                        AuthenticationFactory.token(tlqcnProperties.getClient().getAuthentication().getToken()));
            }
            if (tlqcnProperties.getClient().getInThreads() != null) {
                builder.ioThreads(tlqcnProperties.getClient().getInThreads());
            }
            if (tlqcnProperties.getClient().getListenerThreads() != null) {
                builder.listenerThreads(tlqcnProperties.getClient().getListenerThreads());
            }
        }
        return builder.build();
    }

    /**
     * 重构客户端实例（严格保护全局单例 initialSpringClient，避免被误杀）
     */
    private synchronized void rebuildTlqcnClient(String url) {
        if (url == null || url.isBlank()) {
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
                url = tlqcnProperties.getClient().getServiceUrl();
            }
        }
        if (url == null || url.isBlank()) {
            return;
        }
        try {
            log.info("PerfTestServiceImpl 重新构建 TlqcnClient: {}", url);
            TlqcnClient oldClient = this.tlqcnClient;
            this.tlqcnClient = buildClient(url, false);
            this.serviceUrl = url;
            if (oldClient != null && oldClient != initialSpringClient) {
                try {
                    oldClient.close();
                } catch (Exception ex) {
                    log.warn("关闭旧私有 TlqcnClient 异常: {}", ex.getMessage());
                }
            }
            log.info("PerfTestServiceImpl TlqcnClient 重建并连接成功: {}", url);
        } catch (Exception e) {
            log.error("PerfTestServiceImpl 重建 TlqcnClient 失败: {}", e.getMessage(), e);
        }
    }

    private synchronized TlqcnClient getTlqcnClient() {
        String currentUrl = (tlqcnProperties != null && tlqcnProperties.getClient() != null)
                ? tlqcnProperties.getClient().getServiceUrl() : null;
        if (this.tlqcnClient == null || (currentUrl != null && !currentUrl.isBlank() && !currentUrl.equals(this.serviceUrl))) {
            rebuildTlqcnClient(currentUrl);
        }
        return this.tlqcnClient;
    }

    /**
     * 重构管理客户端实例（严格保护全局单例 initialSpringAdmin，避免被误杀）
     */
    private synchronized void rebuildTlqcnAdmin(String httpUrl) {
        if (httpUrl == null || httpUrl.isBlank()) {
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
                httpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
            }
        }
        if (httpUrl == null || httpUrl.isBlank()) {
            return;
        }
        try {
            log.info("PerfTestServiceImpl 重新构建 TlqcnAdmin: {}", httpUrl);
            TlqcnAdmin oldAdmin = this.tlqcnAdmin;
            this.tlqcnAdmin = TlqcnAdmin.builder().serviceHttpUrl(httpUrl).build();
            this.serviceHttpUrl = httpUrl;
            if (oldAdmin != null && oldAdmin != initialSpringAdmin) {
                try {
                    oldAdmin.close();
                } catch (Exception ex) {
                    log.warn("关闭旧私有 TlqcnAdmin 异常: {}", ex.getMessage());
                }
            }
            log.info("PerfTestServiceImpl TlqcnAdmin 重建并连接成功: {}", httpUrl);
        } catch (Exception e) {
            log.error("PerfTestServiceImpl 重建 TlqcnAdmin 失败: {}", e.getMessage(), e);
        }
    }

    private synchronized TlqcnAdmin getTlqcnAdmin() {
        String currentHttpUrl = (tlqcnProperties != null && tlqcnProperties.getClient() != null)
                ? tlqcnProperties.getClient().getServiceHttpUrl() : null;
        if (this.tlqcnAdmin == null || (currentHttpUrl != null && !currentHttpUrl.isBlank() && !currentHttpUrl.equals(this.serviceHttpUrl))) {
            rebuildTlqcnAdmin(currentHttpUrl);
        }
        return this.tlqcnAdmin;
    }

    /**
     * 判断异常是否属于客户端连接断开/已关闭等致命不可恢复异常
     */
    private static boolean isFatalClientException(Throwable t) {
        if (t == null) {
            return false;
        }
        if (t instanceof TlqcnClientException.AlreadyClosedException) {
            return true;
        }
        String msg = t.getMessage();
        if (msg != null) {
            String lower = msg.toLowerCase();
            if (lower.contains("already closed") || lower.contains("client already closed")
                    || lower.contains("client is closed") || lower.contains("connection closed")
                    || lower.contains("channel closed") || lower.contains("clientclosedexception")) {
                return true;
            }
        }
        if (t.getCause() != null && isFatalClientException(t.getCause())) {
            return true;
        }
        return false;
    }

    /**
     * 标记客户端失败：立即终止指标统计与生产消费，触发测试秒级快速熔断
     */
    private void markClientFailure(String reason, Throwable t) {
        if (isClientFailed.compareAndSet(false, true)) {
            stopMetricsReporter();
            isProduceStop.set(true);
            isConsumeStop.set(true);
            sendFailCount.incrementAndGet();
            if (t != null) {
                producerLog.error(PERF_PRODUCER_TEST, "客户端失败，立即终止指标统计与测试: {}", reason, t);
                consumerLog.error(PERF_CONSUMER_TEST, "客户端失败，立即终止指标统计与测试: {}", reason, t);
            } else {
                producerLog.error(PERF_PRODUCER_TEST, "客户端失败，立即终止指标统计与测试: {}", reason);
                consumerLog.error(PERF_CONSUMER_TEST, "客户端失败，立即终止指标统计与测试: {}", reason);
            }
        }
    }

    /**
     * 响应式等待：支持外部中断与客户端失败秒级快速熔断，避免客户端异常后无意义阻塞长达数百秒
     */
    private void sleepWithCancelCheck(long durationMs, BooleanSupplier shouldAbort) {
        long deadline = System.currentTimeMillis() + durationMs;
        while (System.currentTimeMillis() < deadline) {
            if (isClientFailed.get() || !isTesting.get()) {
                break;
            }
            if (shouldAbort != null && shouldAbort.getAsBoolean()) {
                break;
            }
            try {
                long remain = deadline - System.currentTimeMillis();
                if (remain <= 0) {
                    break;
                }
                Thread.sleep(Math.min(remain, 100));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 创建 Producer（附带 AlreadyClosedException 自动重连自愈机制）
     */
    private Producer<byte[]> createProducer() {
        try {
            TlqcnClient client = getTlqcnClient();
            if (client == null) {
                markClientFailure("TlqcnClient 为空，无法创建 Producer", null);
                return null;
            }
            try {
                return client.newProducer(Schema.BYTES)
                        .topic(topic)
                        .sendTimeout(0, TimeUnit.SECONDS)
                        .batchingMaxPublishDelay(batchingMaxPublishDelay, TimeUnit.MILLISECONDS)
                        .batchingMaxMessages(batchingMaxMessages)
                        .batchingMaxBytes(5 * 1024 * 1024)
                        .blockIfQueueFull(true)
                        .create();
            } catch (TlqcnClientException e) {
                if (e instanceof TlqcnClientException.AlreadyClosedException
                        || (e.getMessage() != null && e.getMessage().contains("already closed"))) {
                    producerLog.warn(PERF_PRODUCER_TEST, "检测到 TlqcnClient 已被关闭，尝试重新构建并重试创建 Producer...");
                    rebuildTlqcnClient(this.serviceUrl);
                    client = getTlqcnClient();
                    if (client == null) {
                        markClientFailure("重新构建 TlqcnClient 失败，无法创建 Producer", null);
                        return null;
                    }
                    return client.newProducer(Schema.BYTES)
                            .topic(topic)
                            .sendTimeout(0, TimeUnit.SECONDS)
                            .batchingMaxPublishDelay(batchingMaxPublishDelay, TimeUnit.MILLISECONDS)
                            .batchingMaxMessages(batchingMaxMessages)
                            .batchingMaxBytes(5 * 1024 * 1024)
                            .blockIfQueueFull(true)
                            .create();
                }
                throw e;
            }
        } catch (TlqcnClientException e) {
            producerLog.error(PERF_PRODUCER_TEST, "创建 Producer 异常, topic: {}", topic, e);
            markClientFailure("创建 Producer 异常: " + e.getMessage(), e);
        }
        return null;
    }

    /**
     * 创建 Consumer（附带 AlreadyClosedException 自动重连自愈机制）
     */
    private Consumer<byte[]> createConsumer(TlqcnClient client, boolean syncAck) throws TlqcnClientException {
        return client.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("perf_test_subscription")
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(100000)
                .autoScaledReceiverQueueSizeEnabled(true)
                .messageListener((consumer1, msg) -> {
                    if (isConsumeStop.get() || isClientFailed.get()) {
                        return;
                    }
                    messagesReceived.increment();
                    bytesReceived.add(msg.size());

                    // 解析消息 publishTime 计算端到端耗时 (S2C RT，对标 POC 9.3)
                    long publishTime = msg.getPublishTime();
                    if (publishTime > 0) {
                        long costMs = Math.max(0L, System.currentTimeMillis() - publishTime);
                        long costNs = costMs * 1_000_000L;
                        recordS2cLatency(costNs);
                        globalS2cTotalNs.add(costNs);
                        globalS2cCount.increment();
                        recordAllTimeS2c(costNs);
                    }
                    if (syncAck) {
                        try {
                            consumer1.acknowledge(msg);
                            consumerNumCount.incrementAndGet();
                        } catch (Exception e) {
                            consumerLog.error(PERF_CONSUMER_TEST, "ack error: {}", e.getMessage(), e);
                            if (isFatalClientException(e)) {
                                markClientFailure("消费端 Acknowledge 客户端连接已关闭", e);
                            }
                        }
                    } else {
                        consumer1.acknowledgeAsync(msg).exceptionally(ex -> {
                            if (isFatalClientException(ex)) {
                                markClientFailure("消费端 AcknowledgeAsync 客户端连接已关闭", ex);
                            }
                            return null;
                        });
                        consumerNumCount.incrementAndGet();
                    }
                })
                .subscribe();
    }

    private Consumer<byte[]> createConsumerSafe(boolean syncAck) {
        try {
            TlqcnClient client = getTlqcnClient();
            if (client == null) {
                consumerLog.error(PERF_CONSUMER_TEST, "TlqcnClient 为空，无法创建 Consumer");
                markClientFailure("TlqcnClient 为空，无法创建 Consumer", null);
                return null;
            }
            try {
                return createConsumer(client, syncAck);
            } catch (TlqcnClientException e) {
                if (e instanceof TlqcnClientException.AlreadyClosedException
                        || (e.getMessage() != null && e.getMessage().contains("already closed"))) {
                    consumerLog.warn(PERF_CONSUMER_TEST, "检测到 TlqcnClient 已被关闭，尝试重新构建并重试创建 Consumer...");
                    rebuildTlqcnClient(this.serviceUrl);
                    client = getTlqcnClient();
                    if (client == null) {
                        markClientFailure("重新构建 TlqcnClient 失败，无法创建 Consumer", null);
                        return null;
                    }
                    return createConsumer(client, syncAck);
                }
                throw e;
            }
        } catch (TlqcnClientException e) {
            consumerLog.error(PERF_CONSUMER_TEST, "创建 Consumer 异常, topic: {}", topic, e);
            markClientFailure("创建 Consumer 异常: " + e.getMessage(), e);
        }
        return null;
    }

    private List<Consumer<byte[]>> startConsumers(int consumerNum, boolean syncAck) {
        List<Consumer<byte[]>> consumers = new CopyOnWriteArrayList<>();
        for (int i = 0; i < consumerNum; i++) {
            Consumer<byte[]> consumer = createConsumerSafe(syncAck);
            if (consumer != null) {
                consumers.add(consumer);
            } else {
                markClientFailure("创建 Consumer 失败 (" + (i + 1) + "/" + consumerNum + ")", null);
                break;
            }
        }
        return consumers;
    }

    private void closeConsumers(List<Consumer<byte[]>> consumers) {
        if (consumers != null) {
            for (Consumer<byte[]> c : consumers) {
                try {
                    c.close();
                } catch (Exception e) {
                    consumerLog.error(PERF_CONSUMER_TEST, "关闭 Consumer 异常", e);
                }
            }
            consumers.clear();
        }
    }

    private void closeProducers(List<Producer<byte[]>> producers) {
        if (producers != null) {
            for (Producer<byte[]> p : producers) {
                try {
                    p.close();
                } catch (Exception e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "关闭 Producer 异常: {}", e.getMessage());
                }
            }
            producers.clear();
        }
    }

    private void closeAsyncProducers(List<Producer<byte[]>> producers) {
        if (producers != null) {
            for (Producer<byte[]> p : producers) {
                try {
                    p.flush();
                } catch (Exception ignored) {
                }
                try {
                    p.close();
                } catch (Exception e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "关闭异步 Producer 异常: {}", e.getMessage());
                }
            }
            producers.clear();
        }
    }

    private void closeTxClients(List<TlqcnClient> txClients) {
        if (txClients != null) {
            for (TlqcnClient client : txClients) {
                try {
                    client.close();
                } catch (Exception e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "关闭事务 Client 异常: {}", e.getMessage());
                }
            }
            txClients.clear();
        }
    }

    /**
     * 启动周期性吞吐量与时延统计报告线程
     */
    private synchronized void startMetricsReporter() {
        if (isTesting.get() || isClientFailed.get()) {
            return;
        }
        isTesting.set(true);
        metricsReporterFuture = perfTestExecutorService.submit(() -> {
            long oldTime = System.nanoTime();
            long interval = logInterval > 0 ? logInterval : 5000;
            while (isTesting.get() && !isClientFailed.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(interval);
                } catch (InterruptedException e) {
                    break;
                }
                if (!isTesting.get() || isClientFailed.get()) {
                    break;
                }

                long now = System.nanoTime();
                double elapsed = (now - oldTime) / 1e9;
                if (elapsed <= 0) {
                    continue;
                }

                double sentRate = messagesSent.sumThenReset() / elapsed;
                double sentThroughput = bytesSent.sumThenReset() / elapsed / 1024.0 / 1024.0;

                double receivedRate = messagesReceived.sumThenReset() / elapsed;
                double receivedThroughput = bytesReceived.sumThenReset() / elapsed / 1024.0 / 1024.0;

                List<Long> latList = new ArrayList<>();
                Long latItem;
                while ((latItem = latencySamples.poll()) != null) {
                    latList.add(latItem);
                }
                // 重置当前窗口采样配额
                sampleCount.set(0);

                String rtInfo = "";
                if (!latList.isEmpty()) {
                    Collections.sort(latList);
                    long totalNs = 0L;
                    for (Long lat : latList) {
                        if (lat != null) {
                            totalNs += lat;
                        }
                    }
                    double avgMs = (double) totalNs / latList.size() / 1_000_000.0;
                    int p99Idx = (int) Math.min(latList.size() - 1, Math.ceil(latList.size() * 0.99) - 1);
                    double p99Ms = latList.get(Math.max(0, p99Idx)) / 1_000_000.0;
                    rtInfo = String.format(" --- Avg RT: %.2f ms --- P99 RT: %.2f ms", avgMs, p99Ms);
                }

                // 端到端 (S2C: Send-to-Consume) 传输时延提取 (对标 POC 9.3)
                List<Long> s2cLatList = new ArrayList<>();
                Long s2cItem;
                while ((s2cItem = s2cLatencySamples.poll()) != null) {
                    s2cLatList.add(s2cItem);
                }
                s2cSampleCount.set(0);

                String s2cRtInfo = "";
                if (!s2cLatList.isEmpty()) {
                    Collections.sort(s2cLatList);
                    long totalS2cNs = 0L;
                    for (Long lat : s2cLatList) {
                        if (lat != null) {
                            totalS2cNs += lat;
                        }
                    }
                    double s2cAvgMs = (double) totalS2cNs / s2cLatList.size() / 1_000_000.0;
                    int s2cP99Idx = (int) Math.min(s2cLatList.size() - 1, Math.ceil(s2cLatList.size() * 0.99) - 1);
                    double s2cP99Ms = s2cLatList.get(Math.max(0, s2cP99Idx)) / 1_000_000.0;
                    double th = currentS2cThresholdMs > 0 ? currentS2cThresholdMs : s2cRtThresholdMs;
                    if (th > 0) {
                        String targetTag = (s2cP99Ms < th && s2cAvgMs < th)
                                ? String.format("PASS(<%.1fms)", th)
                                : String.format("WARN(>=%.1fms)", th);
                        s2cRtInfo = String.format(" --- 端到端 Avg RT: %.2f ms --- 端到端 P99 RT: %.2f ms (%s)",
                                s2cAvgMs, s2cP99Ms, targetTag);
                    } else {
                        s2cRtInfo = String.format(" --- 端到端 Avg RT: %.2f ms --- 端到端 P99 RT: %.2f ms",
                                s2cAvgMs, s2cP99Ms);
                    }
                }

                producerLog.info(PERF_PRODUCER_TEST,
                        "生产指标: {} msg/s --- {} MB/s --- 总发送 {} msg{}",
                        THROUGHPUTFORMAT.format(sentRate), THROUGHPUTFORMAT.format(sentThroughput), produceNum.get(), rtInfo);

                consumerLog.info(PERF_CONSUMER_TEST,
                        "消费指标: {} msg/s --- {} MB/s --- 总接收 {} msg{}",
                        THROUGHPUTFORMAT.format(receivedRate), THROUGHPUTFORMAT.format(receivedThroughput), consumerNumCount.get(), s2cRtInfo);

                oldTime = now;
            }
        });
    }

    /**
     * 停止周期性统计报告线程
     */
    private synchronized void stopMetricsReporter() {
        isTesting.set(false);
        if (metricsReporterFuture != null) {
            metricsReporterFuture.cancel(true);
            metricsReporterFuture = null;
        }
    }

    /**
     * 清理并创建指定分区数的 topic
     */
    private void clearAndCreatePartitionedTopic(String topic, int partitionNum) {
        String targetTopic = (topic != null && !topic.isBlank()) ? topic : this.topic;
        int actualPartitions = partitionNum > 0 ? partitionNum : 1;
        TlqcnAdmin admin = getTlqcnAdmin();
        if (admin == null) {
            log.warn("TlqcnAdmin 为空，跳过分区 Topic<{}> 的清理与创建", targetTopic);
            producerLog.warn(PERF_PRODUCER_TEST, "TlqcnAdmin 为空，跳过分区 Topic<{}> 的清理与创建", targetTopic);
            consumerLog.warn(PERF_CONSUMER_TEST, "TlqcnAdmin 为空，跳过分区 Topic<{}> 的清理与创建", targetTopic);
            return;
        }

        try {
            admin.topics().deletePartitionedTopic(targetTopic, true);
            log.info("已删除分区 Topic<{}>", targetTopic);
            producerLog.info(PERF_PRODUCER_TEST, "已删除分区 Topic<{}>", targetTopic);
            consumerLog.info(PERF_CONSUMER_TEST, "已删除分区 Topic<{}>", targetTopic);
        } catch (Exception ignored) {
            try {
                admin.topics().delete(targetTopic, true);
            } catch (Exception ignored2) {
            }
        }

        try {
            admin.topics().createPartitionedTopic(targetTopic, actualPartitions);
            log.info("已创建分区 Topic<{}>, 分区数<{}>", targetTopic, actualPartitions);
            producerLog.info(PERF_PRODUCER_TEST, "已创建分区 Topic<{}>, 分区数<{}>", targetTopic, actualPartitions);
            consumerLog.info(PERF_CONSUMER_TEST, "已创建分区 Topic<{}>, 分区数<{}>", targetTopic, actualPartitions);
        } catch (Exception e) {
            log.warn("创建分区 Topic<{}> 提示: {}", targetTopic, e.getMessage());
            producerLog.warn(PERF_PRODUCER_TEST, "创建分区 Topic<{}> 提示: {}", targetTopic, e.getMessage());
            consumerLog.warn(PERF_CONSUMER_TEST, "创建分区 Topic<{}> 提示: {}", targetTopic, e.getMessage());
        }
    }

    private void clearAndCreateTopic(int partitionNum) {
        clearAndCreatePartitionedTopic(this.topic, partitionNum);
    }

    @Override
    @Scheduled(cron = "${tlqcn.perf-param-configs.cron}")
    public void startTest() {
        refreshParams();
        if (!enabled) {
            log.info("性能测试未开启 (tlqcn.perf-param-configs.enabled=false)");
            return;
        }
        log.info("性能测试定时任务触发启动");

        if (tlqcnProperties.getPerfParamConfigs().isEnablePerfSyncTest()) {
            startCaseLoop(0);
        }
        if (tlqcnProperties.getPerfParamConfigs().isEnablePerfAsyncTest()) {
            startCaseLoop(1);
        }
        if (tlqcnProperties.getPerfParamConfigs().isEnablePerfS2cTest()) {
            startCaseLoop(3);
        }
        if (tlqcnProperties.getPerfParamConfigs().isEnablePerfTxTest()) {
            startCaseLoop(2);
        }
    }

    private void startCaseLoop(int testMode) {
        if (tlqcnProperties.getPerfCaseConfigs() == null) {
            return;
        }
        for (TlqcnProperties.PerfCaseConfig config : tlqcnProperties.getPerfCaseConfigs()) {
            if (testMode == 0) {
                syncPerfTest(config.getProducerNum(), config.getConsumerNum(), config.getTopicPartitionNum(),
                        config.getMsgSize(), config.getPerProducerThreadNum(), config.isConsumeAfterSend(),
                        config.isSyncAck());
            } else if (testMode == 1) {
                asyncPerfTest(config.getProducerNum(), config.getConsumerNum(), config.getTopicPartitionNum(),
                        config.getMsgSize(), config.getPerProducerThreadNum(), config.isConsumeAfterSend(),
                        config.isSyncAck());
            } else if (testMode == 2) {
                txPerfTest(config.getProducerNum(), config.getConsumerNum(), config.getTopicPartitionNum(),
                        config.getMsgSize(), config.getPerProducerThreadNum(), config.isConsumeAfterSend(),
                        config.isSyncAck());
            } else if (testMode == 3) {
                double threshold = config.getS2cRtThresholdMs() > 0 ? config.getS2cRtThresholdMs() : this.s2cRtThresholdMs;
                s2cPerfTest(config.getProducerNum(), config.getConsumerNum(), config.getTopicPartitionNum(),
                        config.getMsgSize(), config.getPerProducerThreadNum(), config.isConsumeAfterSend(),
                        config.isSyncAck(), threshold);
            }
            try {
                Thread.sleep(Math.min(caseInterval > 0 ? caseInterval : 2000, 5000));
            } catch (InterruptedException e) {
                log.error("测试轮次间隔 sleep 异常", e);
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /**
     * 9.1 同步性能测试
     */
    @Override
    public void syncPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                             int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        int actualConsumerNum = Math.max(0, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);

        // 同时输出至生产与消费两份专属日志文件
        logPerfCaseStart("POC-9.1", "性能基准压测-同步发送与消费", "syncPerfTest", params);

        resetMetrics();
        clearAndCreatePartitionedTopic(topic, topicPartitionNum);

        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个生产者实例(" + totalProducerWorkers + " 工作线程)...");

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    markClientFailure("创建同步 Producer 失败 (" + (p + 1) + "/" + actualProducerNum + ")", null);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    break;
                }
                activeProducers.add(producer);
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runSyncWorker(producer, payloadSize, producerLatch));
                }
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("同步生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                if (consumeAfterSend) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    long producePhaseTime = testTime / 2;
                    logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                    sleepWithCancelCheck(producePhaseTime, () -> isClientFailed.get() || isProduceStop.get());
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeProducers(activeProducers);

                    if (!isClientFailed.get()) {
                        long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                        sleepWithCancelCheck(intervalWait, isClientFailed::get);

                        if (!isClientFailed.get()) {
                            long consumePhaseTime = testTime / 2;
                            logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                            consumeStartTime = System.currentTimeMillis();
                            if (actualConsumerNum > 0) {
                                activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                                if (activeConsumers.size() < actualConsumerNum) {
                                    markClientFailure("先生产后消费模式消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                                }
                            }
                            if (!isClientFailed.get()) {
                                sleepWithCancelCheck(consumePhaseTime, () -> isClientFailed.get() || isConsumeStop.get());
                            }
                            isConsumeStop.set(true);
                            consumeEndTime = System.currentTimeMillis();
                            closeConsumers(activeConsumers);
                        }
                    }
                } else {
                    // 并发模式: 先尝试启动消费者
                    if (actualConsumerNum > 0) {
                        activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                        if (activeConsumers.size() < actualConsumerNum) {
                            markClientFailure("并发消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                        }
                    }

                    if (!isClientFailed.get()) {
                        startMetricsReporter();
                        produceStartTime = System.currentTimeMillis();
                        consumeStartTime = System.currentTimeMillis();
                        logPerfStep(2, 3, "并发生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                        sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                    }
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();
                    isConsumeStop.set(true);
                    consumeEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeProducers(activeProducers);
                    closeConsumers(activeConsumers);
                }
            }
        } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            closeProducers(activeProducers);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
        }

        long totalTestDuration = System.currentTimeMillis() - testStartTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consumerNumCount.get();
        long sendFails = sendFailCount.get();

        double produceDurationSec = Math.max(0.001, (produceEndTime - produceStartTime) / 1000.0);
        double produceTps = totalProduced / produceDurationSec;
        double produceThroughputMB = (totalProduced * (long) payloadSize) / (1024.0 * 1024.0) / produceDurationSec;

        double consumeDurationSec = Math.max(0.001, (consumeEndTime - consumeStartTime) / 1000.0);
        double consumeTps = totalConsumed / consumeDurationSec;
        double consumeThroughputMB = (totalConsumed * (long) payloadSize) / (1024.0 * 1024.0) / consumeDurationSec;

        boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary;
        if (isClientFailed.get()) {
            summary = String.format("性能压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
        } else {
            summary = String.format("同步性能压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                    totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
            if (actualConsumerNum > 0) {
                summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
            }
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize, topicPartitionNum);

        logPerfVerdict("POC-9.1", "性能基准压测-同步发送与消费", pass, summary, detail);
        logPerfCaseEnd("POC-9.1", "性能基准压测-同步发送与消费", pass, totalTestDuration);
    }

    private void runSyncWorker(Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !isClientFailed.get() && !Thread.currentThread().isInterrupted()) {
                long startNs = System.nanoTime();
                try {
                    producer.send(payload);
                    long costNs = System.nanoTime() - startNs;
                    recordLatency(costNs);
                    messagesSent.increment();
                    bytesSent.add(msgSize);
                    produceNum.incrementAndGet();
                } catch (Exception e) {
                    sendFailCount.incrementAndGet();
                    producerLog.error(PERF_PRODUCER_TEST, "同步发送消息异常: {}", e.getMessage(), e);
                    if (isFatalClientException(e)) {
                        markClientFailure("同步生产客户端连接已关闭", e);
                        break;
                    }
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        } finally {
            latch.countDown();
        }
    }

    /**
     * 9.2 异步性能测试 (更正用例编号为 POC-9.2)
     */
    @Override
    public void asyncPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                              int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        int actualConsumerNum = Math.max(0, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);

        // 同时输出至生产与消费两份专属日志文件
        logPerfCaseStart("POC-9.2", "性能基准压测-异步高频发送", "asyncPerfTest", params);

        resetMetrics();
        clearAndCreatePartitionedTopic(topic, topicPartitionNum);

        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个异步生产者实例(" + totalProducerWorkers + " 工作线程)...");

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    markClientFailure("创建异步 Producer 失败 (" + (p + 1) + "/" + actualProducerNum + ")", null);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    break;
                }
                activeProducers.add(producer);
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runAsyncWorker(producer, payloadSize, producerLatch));
                }
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("异步生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                if (consumeAfterSend) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    long producePhaseTime = testTime / 2;
                    logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                    sleepWithCancelCheck(producePhaseTime, () -> isClientFailed.get() || isProduceStop.get());
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeAsyncProducers(activeProducers);

                    if (!isClientFailed.get()) {
                        long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                        sleepWithCancelCheck(intervalWait, isClientFailed::get);

                        if (!isClientFailed.get()) {
                            long consumePhaseTime = testTime / 2;
                            logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                            consumeStartTime = System.currentTimeMillis();
                            if (actualConsumerNum > 0) {
                                activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                                if (activeConsumers.size() < actualConsumerNum) {
                                    markClientFailure("先生产后消费模式消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                                }
                            }
                            if (!isClientFailed.get()) {
                                sleepWithCancelCheck(consumePhaseTime, () -> isClientFailed.get() || isConsumeStop.get());
                            }
                            isConsumeStop.set(true);
                            consumeEndTime = System.currentTimeMillis();
                            closeConsumers(activeConsumers);
                        }
                    }
                } else {
                    // 并发模式: 先尝试启动消费者
                    if (actualConsumerNum > 0) {
                        activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                        if (activeConsumers.size() < actualConsumerNum) {
                            markClientFailure("并发消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                        }
                    }

                    if (!isClientFailed.get()) {
                        startMetricsReporter();
                        produceStartTime = System.currentTimeMillis();
                        consumeStartTime = System.currentTimeMillis();
                        logPerfStep(2, 3, "并发异步生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                        sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                    }
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();
                    isConsumeStop.set(true);
                    consumeEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeAsyncProducers(activeProducers);
                    closeConsumers(activeConsumers);
                }
            }
        } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            closeAsyncProducers(activeProducers);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
        }

        long totalTestDuration = System.currentTimeMillis() - testStartTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consumerNumCount.get();
        long sendFails = sendFailCount.get();

        double produceDurationSec = Math.max(0.001, (produceEndTime - produceStartTime) / 1000.0);
        double produceTps = totalProduced / produceDurationSec;
        double produceThroughputMB = (totalProduced * (long) payloadSize) / (1024.0 * 1024.0) / produceDurationSec;

        double consumeDurationSec = Math.max(0.001, (consumeEndTime - consumeStartTime) / 1000.0);
        double consumeTps = totalConsumed / consumeDurationSec;
        double consumeThroughputMB = (totalConsumed * (long) payloadSize) / (1024.0 * 1024.0) / consumeDurationSec;

        boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary;
        if (isClientFailed.get()) {
            summary = String.format("性能压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
        } else {
            summary = String.format("异步性能压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                    totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
            if (actualConsumerNum > 0) {
                summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
            }
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize, topicPartitionNum);

        logPerfVerdict("POC-9.2", "性能基准压测-异步高频发送", pass, summary, detail);
        logPerfCaseEnd("POC-9.2", "性能基准压测-异步高频发送", pass, totalTestDuration);
    }

    private void runAsyncWorker(Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !isClientFailed.get() && !Thread.currentThread().isInterrupted()) {
                long startNs = System.nanoTime();
                try {
                    producer.sendAsync(payload)
                            .thenAccept(messageId -> {
                                long costNs = System.nanoTime() - startNs;
                                recordLatency(costNs);
                                messagesSent.increment();
                                bytesSent.add(msgSize);
                                produceNum.incrementAndGet();
                            })
                            .exceptionally(ex -> {
                                sendFailCount.incrementAndGet();
                                producerLog.error(PERF_PRODUCER_TEST, "异步发送异常: {}", ex.getMessage(), ex);
                                if (isFatalClientException(ex)) {
                                    markClientFailure("异步生产客户端连接已关闭", ex);
                                }
                                return null;
                            });
                } catch (Exception e) {
                    sendFailCount.incrementAndGet();
                    producerLog.error(PERF_PRODUCER_TEST, "异步发送提交异常: {}", e.getMessage(), e);
                    if (isFatalClientException(e)) {
                        markClientFailure("异步发送提交客户端连接已关闭", e);
                        break;
                    }
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        } finally {
            latch.countDown();
        }
    }

    /**
     * 9.3 端到端生产到消费时延测试 (POC-9.3)
     */
    @Override
    public void s2cPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                            int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        s2cPerfTest(producerNum, consumerNum, topicPartitionNum, msgSize, perProducerThreadNum, consumeAfterSend, syncAck, this.s2cRtThresholdMs);
    }

    @Override
    public void s2cPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                            int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck, double s2cRtThresholdMs) {
        refreshParams();
        double effectiveThreshold = s2cRtThresholdMs > 0 ? s2cRtThresholdMs : (this.s2cRtThresholdMs > 0 ? this.s2cRtThresholdMs : 0.0);
        boolean validateLatency = effectiveThreshold > 0;
        this.currentS2cThresholdMs = effectiveThreshold;
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        // S2C 端到端时延压测必须至少启动 1 个消费者实例以实现实时接收与时延解析
        int actualConsumerNum = Math.max(1, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        // 端到端时延压测核心检验生产到消费实时传输链路耗时，强制采用并发生产消费模式
        if (consumeAfterSend) {
            producerLog.warn(PERF_PRODUCER_TEST, "S2C 端到端时延压测要求生产与消费并发实时运行，自动调整 consumeAfterSend=false");
            consumerLog.warn(PERF_CONSUMER_TEST, "S2C 端到端时延压测要求生产与消费并发实时运行，自动调整 consumeAfterSend=false");
            consumeAfterSend = false;
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", false);
        params.put("syncAck", syncAck);
        if (validateLatency) {
            params.put("s2cRtThresholdMs", effectiveThreshold);
            params.put("rtTarget", "<" + effectiveThreshold + "ms");
        } else {
            params.put("s2cRtThresholdMs", "未配置(不校验)");
            params.put("rtTarget", "仅度量(不校验)");
        }

        // 同时输出至生产与消费两份专属日志文件
        logPerfCaseStart("POC-9.3", "性能基准压测-端到端生产到消费时延", "s2cPerfTest", params);

        resetMetrics();
        clearAndCreatePartitionedTopic(topic, topicPartitionNum);

        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个生产者实例(" + totalProducerWorkers + " 工作线程)与 "
                    + actualConsumerNum + " 个实时消费者实例...");

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    markClientFailure("创建同步 Producer 失败 (" + (p + 1) + "/" + actualProducerNum + ")", null);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    break;
                }
                activeProducers.add(producer);
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runSyncWorker(producer, payloadSize, producerLatch));
                }
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                if (activeConsumers.size() < actualConsumerNum) {
                    markClientFailure("消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                }

                if (!isClientFailed.get()) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    consumeStartTime = System.currentTimeMillis();
                    logPerfStep(2, 3, "并发生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒，实时采集端到端 S2C 时延)...");
                    sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                }
                isProduceStop.set(true);
                produceEndTime = System.currentTimeMillis();
                isConsumeStop.set(true);
                consumeEndTime = System.currentTimeMillis();

                try {
                    producerLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
                closeProducers(activeProducers);
                closeConsumers(activeConsumers);
            }
        } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总端到端时延指标...");
            closeProducers(activeProducers);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
            this.currentS2cThresholdMs = this.s2cRtThresholdMs;
        }

        long totalTestDuration = System.currentTimeMillis() - testStartTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consumerNumCount.get();
        long sendFails = sendFailCount.get();

        double produceDurationSec = Math.max(0.001, (produceEndTime - produceStartTime) / 1000.0);
        double produceTps = totalProduced / produceDurationSec;
        double produceThroughputMB = (totalProduced * (long) payloadSize) / (1024.0 * 1024.0) / produceDurationSec;

        double consumeDurationSec = Math.max(0.001, (consumeEndTime - consumeStartTime) / 1000.0);
        double consumeTps = totalConsumed / consumeDurationSec;
        double consumeThroughputMB = (totalConsumed * (long) payloadSize) / (1024.0 * 1024.0) / consumeDurationSec;

        double finalS2cAvgMs = 0.0;
        double finalS2cP99Ms = 0.0;
        long totalS2c = globalS2cCount.sum();
        if (totalS2c > 0) {
            finalS2cAvgMs = (double) globalS2cTotalNs.sum() / totalS2c / 1_000_000.0;
        }
        List<Long> allS2cList = new ArrayList<>();
        Long item;
        while ((item = allTimeS2cSamples.poll()) != null) {
            allS2cList.add(item);
        }
        if (!allS2cList.isEmpty()) {
            Collections.sort(allS2cList);
            int p99Idx = (int) Math.min(allS2cList.size() - 1, Math.ceil(allS2cList.size() * 0.99) - 1);
            finalS2cP99Ms = allS2cList.get(Math.max(0, p99Idx)) / 1_000_000.0;
        }

        boolean rtCompliant = !validateLatency || ((finalS2cP99Ms < effectiveThreshold) && (finalS2cAvgMs < effectiveThreshold));
        boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0) && (totalConsumed > 0) && rtCompliant;

        String summary;
        if (isClientFailed.get()) {
            summary = String.format("端到端时延压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
        } else if (validateLatency) {
            summary = String.format("端到端时延压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 端到端Avg RT=%.2f ms, 端到端P99 RT=%.2f ms, 对标POC 9.3(<%.1fms)判定=%s, 生产均值TPS=%.1f msg/s, 消费均值TPS=%.1f msg/s",
                    totalProduced, sendFails, totalConsumed, finalS2cAvgMs, finalS2cP99Ms, effectiveThreshold, rtCompliant ? "PASS(达标)" : "FAIL(超标)",
                    produceTps, consumeTps);
        } else {
            summary = String.format("端到端时延压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 端到端Avg RT=%.2f ms, 端到端P99 RT=%.2f ms (未配置阈值，不作时延判定), 生产均值TPS=%.1f msg/s, 消费均值TPS=%.1f msg/s",
                    totalProduced, sendFails, totalConsumed, finalS2cAvgMs, finalS2cP99Ms,
                    produceTps, consumeTps);
        }
        String detail;
        if (validateLatency) {
            detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d, 判定标准: 端到端 Avg/P99 RT < %.1fms",
                    produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                    payloadSize, topicPartitionNum, effectiveThreshold);
        } else {
            detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d, 判定标准: 未配置阈值(仅采集度量，不作判定)",
                    produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                    payloadSize, topicPartitionNum);
        }

        logPerfVerdict("POC-9.3", "性能基准压测-端到端生产到消费时延", pass, summary, detail);
        logPerfCaseEnd("POC-9.3", "性能基准压测-端到端生产到消费时延", pass, totalTestDuration);
    }

    /**
     * 9.5 事务消息性能测试
     */
    @Override
    public void txPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                           int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        int actualConsumerNum = Math.max(0, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);

        // 同时输出至生产与消费两份专属日志文件
        logPerfCaseStart("POC-9.5", "性能基准压测-事务消息性能", "txPerfTest", params);

        resetMetrics();
        clearAndCreatePartitionedTopic(topic, topicPartitionNum);

        List<TlqcnClient> activeTxClients = new CopyOnWriteArrayList<>();
        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个事务生产者实例(" + totalProducerWorkers + " 工作线程)...");

            for (int p = 0; p < actualProducerNum; p++) {
                TlqcnClient txClient;
                try {
                    txClient = buildClient(this.serviceUrl, true);
                    activeTxClients.add(txClient);
                } catch (Exception e) {
                    markClientFailure("创建事务客户端异常 (" + (p + 1) + "/" + actualProducerNum + "): " + e.getMessage(), e);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    break;
                }

                Producer<byte[]> producer;
                try {
                    producer = txClient.newProducer(Schema.BYTES)
                            .topic(topic)
                            .sendTimeout(0, TimeUnit.SECONDS)
                            .batchingMaxPublishDelay(batchingMaxPublishDelay, TimeUnit.MILLISECONDS)
                            .batchingMaxMessages(batchingMaxMessages)
                            .batchingMaxBytes(5 * 1024 * 1024)
                            .blockIfQueueFull(true)
                            .create();
                    activeProducers.add(producer);
                } catch (Exception e) {
                    markClientFailure("创建事务 Producer 异常 (" + (p + 1) + "/" + actualProducerNum + "): " + e.getMessage(), e);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    break;
                }

                final TlqcnClient currentTxClient = txClient;
                final Producer<byte[]> currentProducer = producer;
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runTxWorker(currentTxClient, currentProducer, payloadSize, producerLatch));
                }
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("事务生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                if (consumeAfterSend) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    long producePhaseTime = testTime / 2;
                    logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                    sleepWithCancelCheck(producePhaseTime, () -> isClientFailed.get() || isProduceStop.get());
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeProducers(activeProducers);
                    closeTxClients(activeTxClients);

                    if (!isClientFailed.get()) {
                        long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                        sleepWithCancelCheck(intervalWait, isClientFailed::get);

                        if (!isClientFailed.get()) {
                            long consumePhaseTime = testTime / 2;
                            logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                            consumeStartTime = System.currentTimeMillis();
                            if (actualConsumerNum > 0) {
                                activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                                if (activeConsumers.size() < actualConsumerNum) {
                                    markClientFailure("先生产后消费模式消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                                }
                            }
                            if (!isClientFailed.get()) {
                                sleepWithCancelCheck(consumePhaseTime, () -> isClientFailed.get() || isConsumeStop.get());
                            }
                            isConsumeStop.set(true);
                            consumeEndTime = System.currentTimeMillis();
                            closeConsumers(activeConsumers);
                        }
                    }
                } else {
                    // 并发模式: 先尝试启动消费者
                    if (actualConsumerNum > 0) {
                        activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                        if (activeConsumers.size() < actualConsumerNum) {
                            markClientFailure("并发消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                        }
                    }

                    if (!isClientFailed.get()) {
                        startMetricsReporter();
                        produceStartTime = System.currentTimeMillis();
                        consumeStartTime = System.currentTimeMillis();
                        logPerfStep(2, 3, "并发事务生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                        sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                    }
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();
                    isConsumeStop.set(true);
                    consumeEndTime = System.currentTimeMillis();

                    try {
                        producerLatch.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                    }
                    closeProducers(activeProducers);
                    closeTxClients(activeTxClients);
                    closeConsumers(activeConsumers);
                }
            }
        } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            closeProducers(activeProducers);
            closeTxClients(activeTxClients);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
        }

        long totalTestDuration = System.currentTimeMillis() - testStartTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consumerNumCount.get();
        long sendFails = sendFailCount.get();

        double produceDurationSec = Math.max(0.001, (produceEndTime - produceStartTime) / 1000.0);
        double produceTps = totalProduced / produceDurationSec;
        double produceThroughputMB = (totalProduced * (long) payloadSize) / (1024.0 * 1024.0) / produceDurationSec;

        double consumeDurationSec = Math.max(0.001, (consumeEndTime - consumeStartTime) / 1000.0);
        double consumeTps = totalConsumed / consumeDurationSec;
        double consumeThroughputMB = (totalConsumed * (long) payloadSize) / (1024.0 * 1024.0) / consumeDurationSec;

        boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary;
        if (isClientFailed.get()) {
            summary = String.format("性能压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
        } else {
            summary = String.format("事务消息性能压测完成: 总提交=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                    totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
            if (actualConsumerNum > 0) {
                summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
            }
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize, topicPartitionNum);

        logPerfVerdict("POC-9.5", "性能基准压测-事务消息性能", pass, summary, detail);
        logPerfCaseEnd("POC-9.5", "性能基准压测-事务消息性能", pass, totalTestDuration);
    }

    private void runTxWorker(TlqcnClient txClient, Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !isClientFailed.get() && !Thread.currentThread().isInterrupted()) {
                long startNs = System.nanoTime();
                Transaction txn = null;
                try {
                    txn = txClient.newTransaction()
                            .withTransactionTimeout(30, TimeUnit.SECONDS)
                            .build().get();
                    producer.newMessage(txn).value(payload).send();
                    txn.commit().get();

                    long costNs = System.nanoTime() - startNs;
                    recordLatency(costNs);
                    messagesSent.increment();
                    bytesSent.add(msgSize);
                    produceNum.incrementAndGet();
                } catch (Exception e) {
                    sendFailCount.incrementAndGet();
                    producerLog.error(PERF_PRODUCER_TEST, "事务消息生产提交异常: {}", e.getMessage(), e);
                    if (txn != null) {
                        try {
                            txn.abort().get();
                        } catch (Exception abortEx) {
                            producerLog.warn(PERF_PRODUCER_TEST, "事务回滚异常: {}", abortEx.getMessage());
                        }
                    }
                    if (isFatalClientException(e)) {
                        markClientFailure("事务客户端连接已关闭", e);
                        break;
                    }
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        } finally {
            latch.countDown();
        }
    }

    /**
     * 应用卸载与容器销毁时优雅释放私有客户端与调度任务
     */
    @PreDestroy
    public synchronized void destroy() {
        stopMetricsReporter();
        if (this.tlqcnClient != null && this.tlqcnClient != initialSpringClient) {
            try {
                this.tlqcnClient.close();
            } catch (Exception e) {
                log.warn("PerfTestServiceImpl 销毁私有 TlqcnClient 异常: {}", e.getMessage());
            }
        }
        if (this.tlqcnAdmin != null && this.tlqcnAdmin != initialSpringAdmin) {
            try {
                this.tlqcnAdmin.close();
            } catch (Exception e) {
                log.warn("PerfTestServiceImpl 销毁私有 TlqcnAdmin 异常: {}", e.getMessage());
            }
        }
    }

}
