package com.tongtech.cntest.service.perf;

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
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.springframework.stereotype.Component;

import org.springframework.beans.factory.annotation.Autowired;

/**
 * 压测支撑层（继承 {@link PerfMetricsSupport}）：配置参数、客户端/管理端持有与重建、生产者/消费者创建与关闭、
 * 周期指标报告线程、topic 清理。用例类继承本类，入口 {@code void perfXxxTest(CaseParams p)} 首句调用 {@link #preparePerf(CaseParams)}。
 */
public abstract class PerfTestSupport extends PerfMetricsSupport {

    protected String topic = "persistent://public/default/perf-test-topic";
    protected boolean enabled;
    protected long batchingMaxPublishDelay = 1;
    protected long testTimePerCase = 10000;
    protected int batchingMaxMessages = 1000;
    protected long logInterval = 5000;
    protected long caseInterval = 2000;
    protected long closeTime = 2000;
    protected double s2cRtThresholdMs = 0.0;
    protected volatile double currentS2cThresholdMs = 0.0;

    protected final ExecutorService perfTestExecutorService;
    protected final TlqcnProperties tlqcnProperties;
    protected final TlqcnClient initialSpringClient;
    protected volatile TlqcnClient tlqcnClient;
    protected final TlqcnAdmin initialSpringAdmin;
    protected volatile TlqcnAdmin tlqcnAdmin;
    protected String serviceUrl;
    protected String serviceHttpUrl;

    protected PerfTestSupport(TlqcnClient tlqcnClient,
                               TlqcnAdmin tlqcnAdmin,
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

    protected synchronized void refreshParams() {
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

    /** 本用例 bean 的名称，用于日志 */
    protected String beanName() {
        return getClass().getSimpleName();
    }

    protected TlqcnProperties.PerfCaseConfig firstCaseConfig() {
        List<TlqcnProperties.PerfCaseConfig> configs = tlqcnProperties.getPerfCaseConfigs();
        return (configs != null && !configs.isEmpty()) ? configs.get(0) : new TlqcnProperties.PerfCaseConfig();
    }

    /**
     * 用例入口：读取生效参数（界面覆盖 + 默认值），再按当前 yml 刷新配置；界面给出的 topic / testTimePerCase / logInterval /
     * s2cRtThresholdMs 直接同步到字段（不修改共享配置对象，无需恢复）。
     */
    protected synchronized void preparePerf(CaseParams p) {
        refreshParams();
        if (p == null) {
            return;
        }
        String t = p.getString("topic", "");
        if (!t.isEmpty()) {
            this.topic = t;
        }
        if (p.has("testTimePerCase")) {
            this.testTimePerCase = p.getLong("testTimePerCase", this.testTimePerCase);
        }
        if (p.has("logInterval")) {
            this.logInterval = p.getLong("logInterval", this.logInterval);
        }
        if (p.has("s2cRtThresholdMs")) {
            this.s2cRtThresholdMs = p.getDouble("s2cRtThresholdMs", 0.0);
            this.currentS2cThresholdMs = this.s2cRtThresholdMs;
        }
    }

    /** 压测用例公共参数（@TestCase.paramsProvider）：topic / testTimePerCase 取 perf-param-configs，矩阵参数取 perf-case-configs[0] */
    public Map<String, Object> perfParams() {
        Map<String, Object> p = new LinkedHashMap<>();
        TlqcnProperties.PerfParamConfig pc = tlqcnProperties.getPerfParamConfigs();
        if (pc != null) {
            p.put("topic", pc.getTopic());
            p.put("testTimePerCase", pc.getTestTimePerCase());
        }
        TlqcnProperties.PerfCaseConfig c = firstCaseConfig();
        p.put("producerNum", c.getProducerNum());
        p.put("consumerNum", c.getConsumerNum());
        p.put("topicPartitionNum", c.getTopicPartitionNum());
        p.put("msgSize", c.getMsgSize());
        p.put("perProducerThreadNum", c.getPerProducerThreadNum());
        return p;
    }

    /** S2C 用例额外参数：时延阈值（ms），未配置时为空表示不校验 */
    public Map<String, Object> perfS2cParams() {
        Map<String, Object> p = perfParams();
        TlqcnProperties.PerfParamConfig pc = tlqcnProperties.getPerfParamConfigs();
        TlqcnProperties.PerfCaseConfig c = firstCaseConfig();
        double threshold = 0.0;
        if (c.getS2cRtThresholdMs() > 0) {
            threshold = c.getS2cRtThresholdMs();
        } else if (pc != null && pc.getS2cRtThresholdMs() > 0) {
            threshold = pc.getS2cRtThresholdMs();
        }
        p.put("s2cRtThresholdMs", threshold > 0 ? threshold : "");
        return p;
    }

    /** 压测矩阵参数（由生效参数解析，缺省回落 perf-case-configs[0]） */
    protected static final class PerfArgs {
        final int producerNum;
        final int consumerNum;
        final int topicPartitionNum;
        final int msgSize;
        final int perProducerThreadNum;
        final boolean consumeAfterSend;
        final boolean syncAck;

        PerfArgs(CaseParams p, TlqcnProperties.PerfCaseConfig c) {
            producerNum = p.getInt("producerNum", c.getProducerNum() > 0 ? c.getProducerNum() : 1);
            consumerNum = p.getInt("consumerNum", c.getConsumerNum() > 0 ? c.getConsumerNum() : 1);
            int tpn = p.getInt("topicPartitionNum", -1);
            if (tpn <= 0) {
                tpn = p.getInt("partitionNum", c.getTopicPartitionNum() > 0 ? c.getTopicPartitionNum() : 3);
            }
            topicPartitionNum = tpn;
            msgSize = p.getInt("msgSize", c.getMsgSize() > 0 ? c.getMsgSize() : 1024);
            perProducerThreadNum = p.getInt("perProducerThreadNum", c.getPerProducerThreadNum() > 0 ? c.getPerProducerThreadNum() : 1);
            consumeAfterSend = p.has("consumeAfterSend") ? Boolean.parseBoolean(p.getString("consumeAfterSend", "")) : c.isConsumeAfterSend();
            syncAck = p.has("syncAck") ? Boolean.parseBoolean(p.getString("syncAck", "")) : c.isSyncAck();
        }
    }

    protected PerfArgs perfArgs(CaseParams p) {
        return new PerfArgs(p, firstCaseConfig());
    }

    /** S2C 时延阈值：生效参数优先，缺省取 perf-case-configs[0] → perf-param-configs */
    protected double s2cThreshold(CaseParams p) {
        TlqcnProperties.PerfCaseConfig c = firstCaseConfig();
        TlqcnProperties.PerfParamConfig pc = tlqcnProperties.getPerfParamConfigs();
        double def = (c.getS2cRtThresholdMs() > 0) ? c.getS2cRtThresholdMs()
                : ((pc != null && pc.getS2cRtThresholdMs() > 0) ? pc.getS2cRtThresholdMs() : 0.0);
        return p.getDouble("s2cRtThresholdMs", def);
    }

    /**
     * 统一客户端构建逻辑（携带认证 Token 与 IO/Listener 线程池参数）
     */
    protected TlqcnClient buildClient(String url, boolean enableTransaction) throws TlqcnClientException {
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
    protected synchronized void rebuildTlqcnClient(String url) {
        if (url == null || url.isBlank()) {
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
                url = tlqcnProperties.getClient().getServiceUrl();
            }
        }
        if (url == null || url.isBlank()) {
            return;
        }
        try {
            log.info("" + beanName() + " 重新构建 TlqcnClient: {}", url);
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
            log.info("" + beanName() + " TlqcnClient 重建并连接成功: {}", url);
        } catch (Exception e) {
            log.error("" + beanName() + " 重建 TlqcnClient 失败: {}", e.getMessage(), e);
        }
    }

    protected synchronized TlqcnClient getTlqcnClient() {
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
    protected synchronized void rebuildTlqcnAdmin(String httpUrl) {
        if (httpUrl == null || httpUrl.isBlank()) {
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null) {
                httpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
            }
        }
        if (httpUrl == null || httpUrl.isBlank()) {
            return;
        }
        try {
            log.info("" + beanName() + " 重新构建 TlqcnAdmin: {}", httpUrl);
            var adminBuilder = TlqcnAdmin.builder().serviceHttpUrl(httpUrl.trim());
            if (tlqcnProperties != null && tlqcnProperties.getClient() != null
                    && tlqcnProperties.getClient().getAuthentication() != null
                    && tlqcnProperties.getClient().getAuthentication().isEnabled()
                    && tlqcnProperties.getClient().getAuthentication().getToken() != null
                    && !tlqcnProperties.getClient().getAuthentication().getToken().isBlank()) {
                adminBuilder.authentication(
                        AuthenticationFactory.token(tlqcnProperties.getClient().getAuthentication().getToken()));
            }
            TlqcnAdmin oldAdmin = this.tlqcnAdmin;
            this.tlqcnAdmin = adminBuilder.build();
            this.serviceHttpUrl = httpUrl;
            if (oldAdmin != null && oldAdmin != initialSpringAdmin) {
                try {
                    oldAdmin.close();
                } catch (Exception ex) {
                    log.warn("关闭旧私有 TlqcnAdmin 异常: {}", ex.getMessage());
                }
            }
            log.info("" + beanName() + " TlqcnAdmin 重建并连接成功: {}", httpUrl);
        } catch (Exception e) {
            log.error("" + beanName() + " 重建 TlqcnAdmin 失败: {}", e.getMessage(), e);
        }
    }

    protected synchronized TlqcnAdmin getTlqcnAdmin() {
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
    protected static boolean isFatalClientException(Throwable t) {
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
    protected void markClientFailure(String reason, Throwable t) {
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
    protected void sleepWithCancelCheck(long durationMs, BooleanSupplier shouldAbort) {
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
    protected Producer<byte[]> createProducer() {
        try {
            TlqcnClient client = getTlqcnClient();
            if (client == null) {
                markClientFailure("TlqcnClient 为空，无法创建 Producer", null);
                return null;
            }
            try {
                return client.newProducer(Schema.BYTES)
                        .topic(topic)
                        .sendTimeout(30, TimeUnit.SECONDS)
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
                            .sendTimeout(30, TimeUnit.SECONDS)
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
    protected Consumer<byte[]> createConsumer(TlqcnClient client, boolean syncAck) throws TlqcnClientException {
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

    protected Consumer<byte[]> createConsumerSafe(boolean syncAck) {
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

    protected List<Consumer<byte[]>> startConsumers(int consumerNum, boolean syncAck) {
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

    protected void closeConsumers(List<Consumer<byte[]>> consumers) {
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

    protected void closeProducers(List<Producer<byte[]>> producers) {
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

    protected void closeAsyncProducers(List<Producer<byte[]>> producers) {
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

    protected void closeTxClients(List<TlqcnClient> txClients) {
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
    protected synchronized void startMetricsReporter() {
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

                List<Long> latList = drainWindowLatencySamples();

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
                List<Long> s2cLatList = drainWindowS2cSamples();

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
                        formatThroughput(sentRate), formatThroughput(sentThroughput), produceNum.get(), rtInfo);

                consumerLog.info(PERF_CONSUMER_TEST,
                        "消费指标: {} msg/s --- {} MB/s --- 总接收 {} msg{}",
                        formatThroughput(receivedRate), formatThroughput(receivedThroughput), consumerNumCount.get(), s2cRtInfo);

                oldTime = now;
            }
        });
    }

    /**
     * 停止周期性统计报告线程
     */
    protected synchronized void stopMetricsReporter() {
        isTesting.set(false);
        if (metricsReporterFuture != null) {
            metricsReporterFuture.cancel(true);
            metricsReporterFuture = null;
        }
    }

    /**
     * 清理并创建指定分区数的 topic
     */
    protected void clearAndCreatePartitionedTopic(String topic, int partitionNum) {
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

    protected void awaitAndCancelWorkers(List<Future<?>> workerFutures, CountDownLatch latch, long timeoutSec) {
        if (latch != null) {
            try {
                latch.await(timeoutSec, TimeUnit.SECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        if (workerFutures != null) {
            for (Future<?> f : workerFutures) {
                if (f != null && !f.isDone()) {
                    f.cancel(true);
                }
            }
            workerFutures.clear();
        }
    }

    protected void runSyncWorker(Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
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
                    if (isProduceStop.get() || Thread.currentThread().isInterrupted()) {
                        break;
                    }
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
     * 应用卸载与容器销毁时优雅释放私有客户端与调度任务
     */
    @PreDestroy
    protected synchronized void destroy() {
        stopMetricsReporter();
        if (this.tlqcnClient != null && this.tlqcnClient != initialSpringClient) {
            try {
                this.tlqcnClient.close();
            } catch (Exception e) {
                log.warn("" + beanName() + " 销毁私有 TlqcnClient 异常: {}", e.getMessage());
            }
        }
        if (this.tlqcnAdmin != null && this.tlqcnAdmin != initialSpringAdmin) {
            try {
                this.tlqcnAdmin.close();
            } catch (Exception e) {
                log.warn("" + beanName() + " 销毁私有 TlqcnAdmin 异常: {}", e.getMessage());
            }
        }
    }
}
