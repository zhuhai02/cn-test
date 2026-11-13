package com.tongtech.cntest.service;

import com.tongtech.tlqcn.client.api.*;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.service.api.PerfTestService;
import com.tongtech.cntest.utils.PaddingDecimalFormat;
import com.tongtech.cntest.utils.TestLogHelper;

import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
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
    private static final ConcurrentLinkedQueue<Long> latencySamples = new ConcurrentLinkedQueue<>();
    static final DecimalFormat THROUGHPUTFORMAT = new PaddingDecimalFormat("0.0", 8);

    private final AtomicBoolean isStop = new AtomicBoolean(false);
    private final AtomicBoolean isTesting = new AtomicBoolean(false);
    private volatile Future<?> metricsReporterFuture = null;

    private final AtomicLong produceNum = new AtomicLong(0);
    private final AtomicLong consummerNum = new AtomicLong(0);

    private String topic;
    private boolean enabled;
    private long batchingMaxPublishDelay;
    private long testTimePerCase;
    private int batchingMaxMessages;
    private long logInterval;
    private long caseInterval;
    private long closeTime;

    private final ExecutorService perfTestExecutorService;
    private volatile TlqcnClient tlqcnClient;
    private final TlqcnProperties tlqcnProperties;
    private String serviceUrl;

    @Autowired
    public PerfTestServiceImpl(TlqcnClient tlqcnClient,
                               ExecutorService perfTestExecutorService,
                               TlqcnProperties tlqcnProperties) {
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
            this.topic = c.getTopic();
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
            ClientBuilder builder = TlqcnClient.builder().serviceUrl(url);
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
            this.tlqcnClient = builder.build();
            this.serviceUrl = url;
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
                double sentThroughput = bytesSent.sumThenReset() / elapsed / 1024 / 1024;

                double receivedRate = messagesReceived.sumThenReset() / elapsed;
                double receivedThroughput = bytesReceived.sumThenReset() / elapsed / 1024 / 1024;

                List<Long> latList = new ArrayList<>();
                Long latItem;
                while ((latItem = latencySamples.poll()) != null) {
                    latList.add(latItem);
                }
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
                        THROUGHPUTFORMAT.format(receivedRate), THROUGHPUTFORMAT.format(receivedThroughput), consummerNum.get());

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
                    log.warn("检测到 TlqcnClient 已被关闭，尝试重新构建并重试创建 Producer...");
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
            log.error("创建producer异常, topic: {}", topic, e);
        }
        return null;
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
                Thread.sleep(Math.min(caseInterval, 5000));
            } catch (InterruptedException e) {
                log.error("测试轮次间隔 sleep 异常", e);
                break;
            }
        }
    }

    @Override
    public void syncPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                             int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long startTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", producerNum);
        params.put("consumerNum", consumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", msgSize);
        params.put("perProducerThreadNum", perProducerThreadNum);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);
        TestLogHelper.logCaseStart(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-同步发送与消费", "syncPerfTest", params);

        produceNum.set(0);
        consummerNum.set(0);
        messagesSent.reset();
        bytesSent.reset();
        messagesReceived.reset();
        bytesReceived.reset();
        latencySamples.clear();

        clearAndCreateTopic(topicPartitionNum);
        isStop.set(false);

        TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 1, 3, "启动 " + producerNum + " 个生产者线程并初始化吞吐量实时监控...");
        startMetricsReporter();

        for (int i = 0; i < producerNum; i++) {
            perfTestExecutorService.execute(() -> syncSend(perProducerThreadNum, msgSize));
        }

        if (consumeAfterSend) {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "先生产后消费模式: 计划先生产 " + (testTime / 2000) + " 秒后提交消费线程...");
            CompletableFuture.runAsync(() -> {
                isStop.set(true);
                try {
                    Thread.sleep(Math.min(caseInterval, 2000));
                } catch (InterruptedException ignored) {}
                isStop.set(false);
                for (int i = 0; i < consumerNum; i++) {
                    perfTestExecutorService.execute(() -> startConsume(syncAck));
                }
            }, CompletableFuture.delayedExecutor(testTime / 2, TimeUnit.MILLISECONDS, perfTestExecutorService));
        } else {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "并发生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
            for (int i = 0; i < consumerNum; i++) {
                perfTestExecutorService.execute(() -> startConsume(syncAck));
            }
        }

        try {
            Thread.sleep(testTime);
        } catch (InterruptedException e) {
            log.warn(PERF_PRODUCER_TEST, "同步压测线程被中断，提前终止测试");
            isStop.set(true);
            Thread.currentThread().interrupt();
        } finally {
            isStop.set(true);
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            try {
                Thread.sleep(Math.min(Math.max(closeTime, 1000), 3000));
            } catch (InterruptedException ignored) {}
            stopMetricsReporter();
        }

        long duration = System.currentTimeMillis() - startTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consummerNum.get();
        double durationSec = duration / 1000.0;
        double tps = durationSec > 0 ? totalProduced / durationSec : 0;
        double throughputMB = durationSec > 0 ? (totalProduced * (long) msgSize) / (1024.0 * 1024.0) / durationSec : 0;
        boolean pass = totalProduced > 0;

        String summary = String.format("同步性能压测完成: 总生产=%d条, 总消费=%d条, 均值TPS=%.1f msg/s, 吞吐量=%.2f MB/s",
                totalProduced, totalConsumed, tps, throughputMB);
        String detail = String.format("实测时长=%.1fs, 生产者=%d, 消费者=%d, 单包大小=%dB", durationSec, producerNum, consumerNum, msgSize);
        TestLogHelper.logVerdict(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-同步发送与消费", pass, summary, detail);
        TestLogHelper.logCaseEnd(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-同步发送与消费", pass, duration);
    }

    @Override
    public void asyncPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                              int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long startTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", producerNum);
        params.put("consumerNum", consumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", msgSize);
        params.put("perProducerThreadNum", perProducerThreadNum);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);
        TestLogHelper.logCaseStart(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-异步高频发送", "asyncPerfTest", params);

        produceNum.set(0);
        consummerNum.set(0);
        messagesSent.reset();
        bytesSent.reset();
        messagesReceived.reset();
        bytesReceived.reset();
        latencySamples.clear();

        clearAndCreateTopic(topicPartitionNum);
        isStop.set(false);

        TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 1, 3, "启动 " + producerNum + " 个异步生产者线程并初始化吞吐量实时监控...");
        startMetricsReporter();

        for (int i = 0; i < producerNum; i++) {
            perfTestExecutorService.execute(() -> asyncSend(perProducerThreadNum, msgSize));
        }

        if (consumeAfterSend) {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "先生产后消费模式: 计划先生产 " + (testTime / 2000) + " 秒后启动消费...");
            CompletableFuture.runAsync(() -> {
                isStop.set(true);
                try {
                    Thread.sleep(Math.min(caseInterval, 2000));
                } catch (InterruptedException ignored) {}
                isStop.set(false);
                for (int i = 0; i < consumerNum; i++) {
                    perfTestExecutorService.execute(() -> startConsume(syncAck));
                }
            }, CompletableFuture.delayedExecutor(testTime / 2, TimeUnit.MILLISECONDS, perfTestExecutorService));
        } else {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "并发异步生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
            for (int i = 0; i < consumerNum; i++) {
                perfTestExecutorService.execute(() -> startConsume(syncAck));
            }
        }

        try {
            Thread.sleep(testTime);
        } catch (InterruptedException e) {
            log.warn(PERF_PRODUCER_TEST, "异步压测线程被中断，提前终止测试");
            isStop.set(true);
            Thread.currentThread().interrupt();
        } finally {
            isStop.set(true);
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            try {
                Thread.sleep(Math.min(Math.max(closeTime, 1000), 3000));
            } catch (InterruptedException ignored) {}
            stopMetricsReporter();
        }

        long duration = System.currentTimeMillis() - startTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consummerNum.get();
        double durationSec = duration / 1000.0;
        double tps = durationSec > 0 ? totalProduced / durationSec : 0;
        double throughputMB = durationSec > 0 ? (totalProduced * (long) msgSize) / (1024.0 * 1024.0) / durationSec : 0;
        boolean pass = totalProduced > 0;

        String summary = String.format("异步性能压测完成: 总生产=%d条, 总消费=%d条, 均值TPS=%.1f msg/s, 吞吐量=%.2f MB/s",
                totalProduced, totalConsumed, tps, throughputMB);
        String detail = String.format("实测时长=%.1fs, 生产者=%d, 消费者=%d, 单包大小=%dB", durationSec, producerNum, consumerNum, msgSize);
        TestLogHelper.logVerdict(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-异步高频发送", pass, summary, detail);
        TestLogHelper.logCaseEnd(log, PERF_PRODUCER_TEST, "POC-9.1", "性能基准压测-异步高频发送", pass, duration);
    }

    private void syncSend(int threadNum, int msgSize) {
        Producer<byte[]> producer = createProducer();
        if (producer == null) {
            return;
        }
        if (threadNum == 1) {
            while (!isStop.get()) {
                long startNs = System.nanoTime();
                try {
                    producer.send(new byte[msgSize]);
                    long costNs = System.nanoTime() - startNs;
                    if (latencySamples.size() < 10000) {
                        latencySamples.offer(costNs);
                    }
                    messagesSent.increment();
                    bytesSent.add(msgSize);
                    produceNum.incrementAndGet();
                } catch (TlqcnClientException e) {
                    log.error("同步发送消息异常", e);
                }
            }
        } else {
            for (int i = 0; i < threadNum; i++) {
                perfTestExecutorService.execute(() -> {
                    while (!isStop.get()) {
                        long startNs = System.nanoTime();
                        try {
                            producer.sendAsync(new byte[msgSize]).get();
                            long costNs = System.nanoTime() - startNs;
                            if (latencySamples.size() < 10000) {
                                latencySamples.offer(costNs);
                            }
                            messagesSent.increment();
                            bytesSent.add(msgSize);
                            produceNum.incrementAndGet();
                        } catch (ExecutionException | InterruptedException e) {
                            log.error("多线程同步发送消息异常", e);
                        }
                    }
                });
            }
        }
        while (!isStop.get()) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                break;
            }
        }
        try {
            producer.close();
        } catch (TlqcnClientException e) {
            log.error("关闭producer异常", e);
        }
    }

    private void asyncSend(int threadNum, int msgSize) {
        Producer<byte[]> producer = createProducer();
        if (producer == null) {
            return;
        }
        byte[] bytes = new byte[msgSize];
        for (int i = 0; i < threadNum; i++) {
            perfTestExecutorService.execute(() -> {
                while (!isStop.get()) {
                    long startNs = System.nanoTime();
                    producer.sendAsync(bytes)
                            .thenAccept(messageId -> {
                                long costNs = System.nanoTime() - startNs;
                                if (latencySamples.size() < 10000) {
                                    latencySamples.offer(costNs);
                                }
                                messagesSent.increment();
                                bytesSent.add(msgSize);
                                produceNum.incrementAndGet();
                            });
                }
            });
        }
        while (!isStop.get()) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                break;
            }
        }
        try {
            producer.close();
        } catch (TlqcnClientException e) {
            log.error("关闭producer异常", e);
        }
    }

    private void startConsume(boolean syncAck) {
        try {
            TlqcnClient client = getTlqcnClient();
            if (client == null) {
                log.error("TlqcnClient 为空，无法启动 Consumer");
                return;
            }
            Consumer<byte[]> consumer;
            try {
                consumer = createConsumer(client, syncAck);
            } catch (TlqcnClientException e) {
                if (e instanceof TlqcnClientException.AlreadyClosedException
                        || (e.getMessage() != null && e.getMessage().contains("already closed"))) {
                    log.warn("检测到 TlqcnClient 已被关闭，尝试重新构建并重试创建 Consumer...");
                    rebuildTlqcnClient(this.serviceUrl);
                    client = getTlqcnClient();
                    if (client == null) {
                        return;
                    }
                    consumer = createConsumer(client, syncAck);
                } else {
                    throw e;
                }
            }

            while (!isStop.get()) {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    break;
                }
            }
            if (consumer != null) {
                try {
                    consumer.close();
                } catch (TlqcnClientException e) {
                    log.error("关闭consumer异常", e);
                }
            }
        } catch (TlqcnClientException e) {
            log.error("创建consumer异常", e);
        }
    }

    private Consumer<byte[]> createConsumer(TlqcnClient client, boolean syncAck) throws TlqcnClientException {
        return client.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("perf_test_subscription")
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(100000)
                .autoScaledReceiverQueueSizeEnabled(true)
                .messageListener((consumer1, msg) -> {
                    messagesReceived.increment();
                    bytesReceived.add(msg.size());
                    if (syncAck) {
                        try {
                            consumer1.acknowledge(msg);
                            consummerNum.incrementAndGet();
                        } catch (TlqcnClientException e) {
                            log.error("ack error", e);
                        }
                    } else {
                        consumer1.acknowledgeAsync(msg);
                        consummerNum.incrementAndGet();
                    }
                })
                .subscribe();
    }

    /**
     * 9.5 事务消息性能测试
     */
    @Override
    public void txPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                           int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        refreshParams();
        long startTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", producerNum);
        params.put("consumerNum", consumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", msgSize);
        params.put("perProducerThreadNum", perProducerThreadNum);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);
        TestLogHelper.logCaseStart(log, PERF_PRODUCER_TEST, "POC-9.5", "性能基准压测-事务消息性能", "txPerfTest", params);

        produceNum.set(0);
        consummerNum.set(0);
        messagesSent.reset();
        bytesSent.reset();
        messagesReceived.reset();
        bytesReceived.reset();
        latencySamples.clear();

        clearAndCreateTopic(topicPartitionNum);
        isStop.set(false);

        TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 1, 3, "启动 " + producerNum + " 个事务生产者并开启指标监控...");
        startMetricsReporter();

        for (int i = 0; i < producerNum; i++) {
            perfTestExecutorService.execute(() -> txSend(perProducerThreadNum, msgSize));
        }

        if (consumeAfterSend) {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "先生产后消费模式: 计划先生产 " + (testTime / 2000) + " 秒后启动消费...");
            CompletableFuture.runAsync(() -> {
                isStop.set(true);
                try {
                    Thread.sleep(Math.min(caseInterval, 2000));
                } catch (InterruptedException ignored) {}
                isStop.set(false);
                for (int i = 0; i < consumerNum; i++) {
                    perfTestExecutorService.execute(() -> startConsume(syncAck));
                }
            }, CompletableFuture.delayedExecutor(testTime / 2, TimeUnit.MILLISECONDS, perfTestExecutorService));
        } else {
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 2, 3, "并发事务生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
            for (int i = 0; i < consumerNum; i++) {
                perfTestExecutorService.execute(() -> startConsume(syncAck));
            }
        }

        try {
            Thread.sleep(testTime);
        } catch (InterruptedException e) {
            log.warn(PERF_PRODUCER_TEST, "事务压测线程被中断，提前终止测试");
            isStop.set(true);
            Thread.currentThread().interrupt();
        } finally {
            isStop.set(true);
            TestLogHelper.logStep(log, PERF_PRODUCER_TEST, 3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            try {
                Thread.sleep(Math.min(Math.max(closeTime, 1000), 3000));
            } catch (InterruptedException ignored) {}
            stopMetricsReporter();
        }

        long duration = System.currentTimeMillis() - startTime;
        long totalProduced = produceNum.get();
        long totalConsumed = consummerNum.get();
        double durationSec = duration / 1000.0;
        double tps = durationSec > 0 ? totalProduced / durationSec : 0;
        double throughputMB = durationSec > 0 ? (totalProduced * (long) msgSize) / (1024.0 * 1024.0) / durationSec : 0;
        boolean pass = totalProduced > 0;

        String summary = String.format("事务消息性能压测完成: 总提交=%d条, 总消费=%d条, 均值TPS=%.1f msg/s, 吞吐量=%.2f MB/s",
                totalProduced, totalConsumed, tps, throughputMB);
        String detail = String.format("实测时长=%.1fs, 生产者=%d, 消费者=%d, 单包大小=%dB", durationSec, producerNum, consumerNum, msgSize);
        TestLogHelper.logVerdict(log, PERF_PRODUCER_TEST, "POC-9.5", "性能基准压测-事务消息性能", pass, summary, detail);
        TestLogHelper.logCaseEnd(log, PERF_PRODUCER_TEST, "POC-9.5", "性能基准压测-事务消息性能", pass, duration);
    }

    private void txSend(int threadNum, int msgSize) {
        TlqcnClient txClient;
        try {
            txClient = TlqcnClient.builder()
                    .serviceUrl(tlqcnProperties.getClient().getServiceUrl())
                    .enableTransaction(true)
                    .build();
        } catch (TlqcnClientException e) {
            log.error("创建事务客户端异常", e);
            return;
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
        } catch (TlqcnClientException e) {
            log.error("创建事务producer异常", e);
            try {
                txClient.close();
            } catch (TlqcnClientException ignored) {}
            return;
        }

        byte[] payload = new byte[msgSize];
        if (threadNum == 1) {
            runTxSendLoop(txClient, producer, payload, msgSize);
        } else {
            for (int i = 0; i < threadNum; i++) {
                perfTestExecutorService.execute(() -> runTxSendLoop(txClient, producer, payload, msgSize));
            }
        }

        while (!isStop.get()) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                break;
            }
        }

        try {
            producer.close();
        } catch (TlqcnClientException e) {
            log.error("关闭事务producer异常", e);
        }
        try {
            txClient.close();
        } catch (TlqcnClientException e) {
            log.error("关闭事务client异常", e);
        }
    }

    private void runTxSendLoop(TlqcnClient txClient, Producer<byte[]> producer, byte[] payload, int msgSize) {
        while (!isStop.get()) {
            long startNs = System.nanoTime();
            try {
                Transaction txn = txClient.newTransaction()
                        .withTransactionTimeout(30, TimeUnit.SECONDS)
                        .build().get();
                producer.newMessage(txn).value(payload).send();
                txn.commit().get();

                long costNs = System.nanoTime() - startNs;
                if (latencySamples.size() < 100000) {
                    latencySamples.offer(costNs);
                }

                messagesSent.increment();
                bytesSent.add(msgSize);
                produceNum.incrementAndGet();
            } catch (Exception e) {
                log.error("事务消息生产提交异常", e);
            }
        }
    }

}