package com.tongtech.cntest.service;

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

    static final DecimalFormat THROUGHPUTFORMAT = new PaddingDecimalFormat("0.0", 8);

    // 生产与消费独立控制信号，消除先发后收与并发模式下的竞态干扰
    private final AtomicBoolean isProduceStop = new AtomicBoolean(false);
    private final AtomicBoolean isConsumeStop = new AtomicBoolean(false);
    private final AtomicBoolean isTesting = new AtomicBoolean(false);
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

    private final ExecutorService perfTestExecutorService;
    private final TlqcnProperties tlqcnProperties;
    private final TlqcnClient initialSpringClient;
    private volatile TlqcnClient tlqcnClient;
    private String serviceUrl;

    @Autowired
    public PerfTestServiceImpl(TlqcnClient tlqcnClient,
                               ExecutorService perfTestExecutorService,
                               TlqcnProperties tlqcnProperties) {
        this.initialSpringClient = tlqcnClient;
        this.tlqcnClient = tlqcnClient;
        this.perfTestExecutorService = perfTestExecutorService;
        this.tlqcnProperties = tlqcnProperties;
        if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
            this.serviceUrl = tlqcnProperties.getClient().getServiceUrl();
        }
        refreshParams();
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
        }
        if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
            String newServiceUrl = tlqcnProperties.getClient().getServiceUrl();
            if (newServiceUrl != null && !newServiceUrl.isBlank() && !newServiceUrl.equals(this.serviceUrl)) {
                rebuildTlqcnClient(newServiceUrl);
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
        isProduceStop.set(false);
        isConsumeStop.set(false);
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
     * 创建 Producer（附带 AlreadyClosedException 自动重连自愈机制）
     */
    private Producer<byte[]> createProducer() {
        try {
            TlqcnClient client = getTlqcnClient();
            if (client == null) {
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
                    if (isConsumeStop.get()) {
                        return;
                    }
                    messagesReceived.increment();
                    bytesReceived.add(msg.size());
                    if (syncAck) {
                        try {
                            consumer1.acknowledge(msg);
                            consumerNumCount.incrementAndGet();
                        } catch (TlqcnClientException e) {
                            consumerLog.error(PERF_CONSUMER_TEST, "ack error", e);
                        }
                    } else {
                        consumer1.acknowledgeAsync(msg);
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
                        return null;
                    }
                    return createConsumer(client, syncAck);
                }
                throw e;
            }
        } catch (TlqcnClientException e) {
            consumerLog.error(PERF_CONSUMER_TEST, "创建 Consumer 异常, topic: {}", topic, e);
        }
        return null;
    }

    private List<Consumer<byte[]>> startConsumers(int consumerNum, boolean syncAck) {
        List<Consumer<byte[]>> consumers = new CopyOnWriteArrayList<>();
        for (int i = 0; i < consumerNum; i++) {
            Consumer<byte[]> consumer = createConsumerSafe(syncAck);
            if (consumer != null) {
                consumers.add(consumer);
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
        if (isTesting.get()) {
            return;
        }
        isTesting.set(true);
        metricsReporterFuture = perfTestExecutorService.submit(() -> {
            long oldTime = System.nanoTime();
            long interval = logInterval > 0 ? logInterval : 5000;
            while (isTesting.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(interval);
                } catch (InterruptedException e) {
                    break;
                }
                if (!isTesting.get()) {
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

                producerLog.info(PERF_PRODUCER_TEST,
                        "生产指标: {} msg/s --- {} MB/s --- 总发送 {} msg{}",
                        THROUGHPUTFORMAT.format(sentRate), THROUGHPUTFORMAT.format(sentThroughput), produceNum.get(), rtInfo);

                consumerLog.info(PERF_CONSUMER_TEST,
                        "消费指标: {} msg/s --- {} MB/s --- 总接收 {} msg",
                        THROUGHPUTFORMAT.format(receivedRate), THROUGHPUTFORMAT.format(receivedThroughput), consumerNumCount.get());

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

    private void clearAndCreateTopic(int partitionNum) {
        // 保留原测试清理接口扩展位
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
        clearAndCreateTopic(topicPartitionNum);

        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个生产者实例(" + totalProducerWorkers + " 工作线程)并开启指标监控...");
            startMetricsReporter();

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    producerLog.error(PERF_PRODUCER_TEST, "创建同步 Producer 失败");
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    continue;
                }
                activeProducers.add(producer);
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runSyncWorker(producer, payloadSize, producerLatch));
                }
            }

            if (consumeAfterSend) {
                produceStartTime = System.currentTimeMillis();
                long producePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                try {
                    Thread.sleep(producePhaseTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "同步压测生产阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isProduceStop.set(true);
                produceEndTime = System.currentTimeMillis();

                try {
                    producerLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
                closeProducers(activeProducers);

                long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                try {
                    Thread.sleep(intervalWait);
                } catch (InterruptedException ignored) {
                }

                long consumePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                consumeStartTime = System.currentTimeMillis();
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(consumePhaseTime);
                } catch (InterruptedException e) {
                    consumerLog.warn(PERF_CONSUMER_TEST, "同步压测消费阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isConsumeStop.set(true);
                consumeEndTime = System.currentTimeMillis();
                closeConsumers(activeConsumers);
            } else {
                produceStartTime = System.currentTimeMillis();
                consumeStartTime = System.currentTimeMillis();
                logPerfStep(2, 3, "并发生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(testTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "同步并发压测被外部中断");
                    consumerLog.warn(PERF_CONSUMER_TEST, "同步并发压测被外部中断");
                    Thread.currentThread().interrupt();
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

        boolean pass = (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary = String.format("同步性能压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
        if (actualConsumerNum > 0) {
            summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize);

        logPerfVerdict("POC-9.1", "性能基准压测-同步发送与消费", pass, summary, detail);
        logPerfCaseEnd("POC-9.1", "性能基准压测-同步发送与消费", pass, totalTestDuration);
    }

    private void runSyncWorker(Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !Thread.currentThread().isInterrupted()) {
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
                    producerLog.error(PERF_PRODUCER_TEST, "同步发送消息异常", e);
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
        clearAndCreateTopic(topicPartitionNum);

        List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
        List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
        int totalProducerWorkers = actualProducerNum * threadsPerProducer;
        CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

        long produceStartTime = testStartTime;
        long produceEndTime = testStartTime;
        long consumeStartTime = testStartTime;
        long consumeEndTime = testStartTime;

        try {
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个异步生产者实例(" + totalProducerWorkers + " 工作线程)并开启指标监控...");
            startMetricsReporter();

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    producerLog.error(PERF_PRODUCER_TEST, "创建异步 Producer 失败");
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    continue;
                }
                activeProducers.add(producer);
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runAsyncWorker(producer, payloadSize, producerLatch));
                }
            }

            if (consumeAfterSend) {
                produceStartTime = System.currentTimeMillis();
                long producePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                try {
                    Thread.sleep(producePhaseTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "异步压测生产阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isProduceStop.set(true);
                produceEndTime = System.currentTimeMillis();

                try {
                    producerLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
                closeAsyncProducers(activeProducers);

                long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                try {
                    Thread.sleep(intervalWait);
                } catch (InterruptedException ignored) {
                }

                long consumePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                consumeStartTime = System.currentTimeMillis();
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(consumePhaseTime);
                } catch (InterruptedException e) {
                    consumerLog.warn(PERF_CONSUMER_TEST, "异步压测消费阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isConsumeStop.set(true);
                consumeEndTime = System.currentTimeMillis();
                closeConsumers(activeConsumers);
            } else {
                produceStartTime = System.currentTimeMillis();
                consumeStartTime = System.currentTimeMillis();
                logPerfStep(2, 3, "并发异步生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(testTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "异步并发压测被外部中断");
                    consumerLog.warn(PERF_CONSUMER_TEST, "异步并发压测被外部中断");
                    Thread.currentThread().interrupt();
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

        boolean pass = (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary = String.format("异步性能压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
        if (actualConsumerNum > 0) {
            summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize);

        logPerfVerdict("POC-9.2", "性能基准压测-异步高频发送", pass, summary, detail);
        logPerfCaseEnd("POC-9.2", "性能基准压测-异步高频发送", pass, totalTestDuration);
    }

    private void runAsyncWorker(Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !Thread.currentThread().isInterrupted()) {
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
                                producerLog.error(PERF_PRODUCER_TEST, "异步发送异常", ex);
                                return null;
                            });
                } catch (Exception e) {
                    sendFailCount.incrementAndGet();
                    producerLog.error(PERF_PRODUCER_TEST, "异步发送提交异常", e);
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
        clearAndCreateTopic(topicPartitionNum);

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
            logPerfStep(1, 3, "启动 " + actualProducerNum + " 个事务生产者实例(" + totalProducerWorkers + " 工作线程)并开启指标监控...");
            startMetricsReporter();

            for (int p = 0; p < actualProducerNum; p++) {
                TlqcnClient txClient;
                try {
                    txClient = buildClient(this.serviceUrl, true);
                    activeTxClients.add(txClient);
                } catch (Exception e) {
                    producerLog.error(PERF_PRODUCER_TEST, "创建事务客户端异常", e);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    continue;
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
                    producerLog.error(PERF_PRODUCER_TEST, "创建事务 Producer 异常", e);
                    for (int t = 0; t < threadsPerProducer; t++) {
                        producerLatch.countDown();
                    }
                    continue;
                }

                final TlqcnClient currentTxClient = txClient;
                final Producer<byte[]> currentProducer = producer;
                for (int t = 0; t < threadsPerProducer; t++) {
                    perfTestExecutorService.execute(() -> runTxWorker(currentTxClient, currentProducer, payloadSize, producerLatch));
                }
            }

            if (consumeAfterSend) {
                produceStartTime = System.currentTimeMillis();
                long producePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                try {
                    Thread.sleep(producePhaseTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "事务压测生产阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isProduceStop.set(true);
                produceEndTime = System.currentTimeMillis();

                try {
                    producerLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
                closeProducers(activeProducers);
                closeTxClients(activeTxClients);

                long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                try {
                    Thread.sleep(intervalWait);
                } catch (InterruptedException ignored) {
                }

                long consumePhaseTime = testTime / 2;
                logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                consumeStartTime = System.currentTimeMillis();
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(consumePhaseTime);
                } catch (InterruptedException e) {
                    consumerLog.warn(PERF_CONSUMER_TEST, "事务压测消费阶段被外部中断");
                    Thread.currentThread().interrupt();
                }
                isConsumeStop.set(true);
                consumeEndTime = System.currentTimeMillis();
                closeConsumers(activeConsumers);
            } else {
                produceStartTime = System.currentTimeMillis();
                consumeStartTime = System.currentTimeMillis();
                logPerfStep(2, 3, "并发事务生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                if (actualConsumerNum > 0) {
                    activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                }
                try {
                    Thread.sleep(testTime);
                } catch (InterruptedException e) {
                    producerLog.warn(PERF_PRODUCER_TEST, "事务并发压测被外部中断");
                    consumerLog.warn(PERF_CONSUMER_TEST, "事务并发压测被外部中断");
                    Thread.currentThread().interrupt();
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

        boolean pass = (totalProduced > 0) && (sendFails == 0);
        if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
        }

        String summary = String.format("事务消息性能压测完成: 总提交=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
        if (actualConsumerNum > 0) {
            summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
        }
        String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize);

        logPerfVerdict("POC-9.5", "性能基准压测-事务消息性能", pass, summary, detail);
        logPerfCaseEnd("POC-9.5", "性能基准压测-事务消息性能", pass, totalTestDuration);
    }

    private void runTxWorker(TlqcnClient txClient, Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !Thread.currentThread().isInterrupted()) {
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
                    producerLog.error(PERF_PRODUCER_TEST, "事务消息生产提交异常", e);
                    if (txn != null) {
                        try {
                            txn.abort().get();
                        } catch (Exception abortEx) {
                            producerLog.warn(PERF_PRODUCER_TEST, "事务回滚异常: {}", abortEx.getMessage());
                        }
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
    }

}
