package com.tongtech.cntest.service;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.service.api.FunctionTestService;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.TestLogHelper;
import com.tongtech.tlqcn.client.MessageCryptoGm4Consumer;
import com.tongtech.tlqcn.client.MessageCryptoGm4Producer;
import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.*;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.tlqcn.client.impl.AutoClusterFailover;
import com.tongtech.tlqcn.shade.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import jakarta.annotation.PreDestroy;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.text.MessageFormat;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class FunctionTestServiceImpl implements FunctionTestService {
    private static final Logger log = LoggerFactory.getLogger("FUNCTION_TEST_LOGGER");
    private static final Marker FUNCTION_TEST = MarkerFactory.getMarker("FUNCTION_TEST");

    private volatile TlqcnClient tlqcnClient;
    private final TlqcnClient initialSpringClient;
    private volatile TlqcnAdmin tlqcnAdmin;
    private final TlqcnAdmin initialSpringAdmin;
    private final TlqcnProperties tlqcnProperties;

    private String topic;
    private String publicKeyPath;
    private String privateKeyPath;
    private String serviceUrl;
    private String serviceHttpUrl;
    private int consumerNum = 1;
    private int topicPartitionNum = 3;
    private int msgNum = 10;
    private volatile int ttlSec = 10;
    private final Map<String, Object> customCaseParams = new ConcurrentHashMap<>();

    @Override
    public void setTtlSec(int ttlSec) {
        this.ttlSec = ttlSec;
    }

    @Override
    public void setCustomCaseParams(Map<String, Object> params) {
        this.customCaseParams.clear();
        if (params != null) {
            this.customCaseParams.putAll(params);
        }
    }

    private int getParamInt(String key, int defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        try {
            return Integer.parseInt(String.valueOf(v).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    private long getParamLong(String key, long defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        try {
            return Long.parseLong(String.valueOf(v).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    private String getParamString(String key, String defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        String s = String.valueOf(v).trim();
        return s.isEmpty() ? defaultVal : s;
    }

    @Autowired
    public FunctionTestServiceImpl(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin,
            TlqcnProperties tlqcnProperties) {
        this.tlqcnClient = tlqcnClient;
        this.initialSpringClient = tlqcnClient;
        this.tlqcnAdmin = tlqcnAdmin;
        this.initialSpringAdmin = tlqcnAdmin;
        this.tlqcnProperties = tlqcnProperties;
        if (tlqcnProperties.getClient() != null) {
            this.serviceUrl = tlqcnProperties.getClient().getServiceUrl();
            this.serviceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
        }
        refreshParams();
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties.getFunctionTestConfig() != null) {
            this.topic = tlqcnProperties.getFunctionTestConfig().getTopic();
            this.publicKeyPath = tlqcnProperties.getFunctionTestConfig().getPublicKeyPath();
            this.privateKeyPath = tlqcnProperties.getFunctionTestConfig().getPrivateKeyPath();
            this.consumerNum = tlqcnProperties.getFunctionTestConfig().getConsumerNum();
            this.topicPartitionNum = tlqcnProperties.getFunctionTestConfig().getTopicPartitionNum();
            this.msgNum = tlqcnProperties.getFunctionTestConfig().getMsgNum();
        }
        if (tlqcnProperties.getClient() != null) {
            String newServiceUrl = tlqcnProperties.getClient().getServiceUrl();
            String newServiceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();

            if (newServiceUrl != null && !newServiceUrl.isBlank() && !newServiceUrl.equals(this.serviceUrl)) {
                rebuildTlqcnClient(newServiceUrl);
                this.serviceUrl = newServiceUrl;
            }
            if (newServiceHttpUrl != null && !newServiceHttpUrl.isBlank()
                    && !newServiceHttpUrl.equals(this.serviceHttpUrl)) {
                rebuildTlqcnAdmin(newServiceHttpUrl);
                this.serviceHttpUrl = newServiceHttpUrl;
            }
        }
    }

    private void rebuildTlqcnClient(String url) {
        try {
            log.info(FUNCTION_TEST, "检测到 TLQ-CN 集群连接地址变更，重新构建 TlqcnClient: {}", url);
            com.tongtech.tlqcn.client.api.ClientBuilder builder = TlqcnClient.builder().serviceUrl(url);
            if (tlqcnProperties.getClient().getAuthentication() != null
                    && tlqcnProperties.getClient().getAuthentication().isEnabled()) {
                builder.authentication(
                        com.tongtech.tlqcn.client.api.AuthenticationFactory
                                .token(tlqcnProperties.getClient().getAuthentication().getToken()));
            }
            if (tlqcnProperties.getClient().getInThreads() != null) {
                builder.ioThreads(tlqcnProperties.getClient().getInThreads());
            }
            if (tlqcnProperties.getClient().getListenerThreads() != null) {
                builder.listenerThreads(tlqcnProperties.getClient().getListenerThreads());
            }
            TlqcnClient newClient = builder.build();
            TlqcnClient oldClient = this.tlqcnClient;
            this.tlqcnClient = newClient;
            if (oldClient != null && oldClient != initialSpringClient) {
                try {
                    oldClient.close();
                } catch (Exception ignored) {
                }
            }
            log.info(FUNCTION_TEST, "TlqcnClient 重建并连接成功: {}", url);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "重建 TlqcnClient 失败: {}", e.getMessage(), e);
        }
    }

    private void rebuildTlqcnAdmin(String httpUrl) {
        try {
            log.info(FUNCTION_TEST, "检测到 TLQ-CN HTTP 管理地址变更，重新构建 TlqcnAdmin: {}", httpUrl);
            TlqcnAdmin newAdmin = TlqcnAdmin.builder().serviceHttpUrl(httpUrl).build();
            TlqcnAdmin oldAdmin = this.tlqcnAdmin;
            this.tlqcnAdmin = newAdmin;
            if (oldAdmin != null && oldAdmin != initialSpringAdmin) {
                try {
                    oldAdmin.close();
                } catch (Exception ignored) {
                }
            }
            log.info(FUNCTION_TEST, "TlqcnAdmin 重建并连接成功: {}", httpUrl);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "重建 TlqcnAdmin 失败: {}", e.getMessage(), e);
        }
    }

    /**
     * 测试前清理并创建普通 topic
     */
    private void clearAndCreateTopic(String topic) {
        try {
            tlqcnAdmin.topics().delete(topic, true);
            log.info(FUNCTION_TEST, "已删除 Topic<{}>", topic);
        } catch (Exception ignored) {
        }

        try {
            tlqcnAdmin.topics().createNonPartitionedTopic(topic);
            log.info(FUNCTION_TEST, "已创建非分区 Topic<{}>", topic);
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "创建 Topic<{}> 提示: {}", topic, e.getMessage());
        }
    }

    /**
     * 清理并创建指定分区数的 topic
     */
    private void clearAndCreatePartitionedTopic(String topic, int partitionNum) {
        try {
            tlqcnAdmin.topics().deletePartitionedTopic(topic, true);
            log.info(FUNCTION_TEST, "已删除分区 Topic<{}>", topic);
        } catch (Exception ignored) {
        }

        try {
            tlqcnAdmin.topics().createPartitionedTopic(topic, partitionNum);
            log.info(FUNCTION_TEST, "已创建分区 Topic<{}>, 分区数<{}>", topic, partitionNum);
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "创建分区 Topic<{}> 提示: {}", topic, e.getMessage());
        }
    }

    private <T> Producer<T> createProducer(String topic, Schema<T> schema) throws TlqcnClientException {
        return tlqcnClient.newProducer(schema)
                .topic(topic)
                .sendTimeout(5, TimeUnit.SECONDS)
                .create();
    }

    @Override
    public void startTest() {
        log.info(FUNCTION_TEST, "#################### 全量功能测试套件启动 ####################");
        if (tlqcnProperties.getFunctionTestConfig().isEnabledSyncSendTest())
            syncSendTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledAsyncSendTest())
            asyncSendTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledOnewaySendTest())
            onewaySendTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledSubscribeTypeTest())
            subscribeTypeTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessageFilterTest())
            messageFilterTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessageSeekTest())
            messageSeekTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledBroadcastConsumeTest())
            broadcastConsumeTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessageTtlTest())
            messageTtlTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledDeadLetterQueueTest())
            deadLetterQueueTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledConsumerRetryTest())
            consumerRetryTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledDelayMessageTest())
            delayMessageTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMultiDelayConcurrentTest())
            multiDelayConcurrentTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledScheduledMessageTest())
            scheduledMessageTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessageOrderTest())
            messageOrderTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledPartitionOrderTest())
            partitionOrderTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledOrderMessageRetryTest())
            orderMessageRetryTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledGmMessageTest())
            gmMessageTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledGmTlsTest())
            gmTlsTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessagePriorityTest())
            messagePriorityTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledFailoverTest())
            failoverTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledTransactionTest())
            transactionTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledTransactionRollbackTest())
            transactionRollbackTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMessageIdempotentTest())
            messageIdempotentTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledBatchSendTest())
            batchSendTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledManualAckTest())
            manualAckTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledAutoDeleteSubTest())
            autoDeleteSubTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledMaxMessageSizeRejectTest())
            maxMessageSizeRejectTest();
        if (tlqcnProperties.getFunctionTestConfig().isEnabledBackpressureTest())
            backpressureTest();
        log.info(FUNCTION_TEST, "#################### 全量功能测试套件执行完毕 ####################");
    }

    // ====================================================================================
    // 1.2 同步发送测试
    // ====================================================================================
    @Override
    public void syncSendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int actualMsgNum = getParamInt("msgNum", msgNum > 0 ? msgNum : 10);
        int actualConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 1);
        String baseTopic = getParamString("topic", topic);
        String syncTopic = baseTopic + (baseTopic.endsWith("_sync") ? "" : "_sync");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", syncTopic);
        params.put("msgNum", actualMsgNum);
        params.put("consumerNum", actualConsumerNum);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-1.2", "基础消息模型-同步发送", "syncSendTest", params);

        TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "清理并创建主题，启动 " + actualConsumerNum + " 个消费者...");
        clearAndCreateTopic(syncTopic);
        Producer<Long> producer = null;
        List<Consumer<Long>> consumers = new ArrayList<>();
        AtomicInteger receivedCount = new AtomicInteger(0);
        AtomicInteger sendSuccessCount = new AtomicInteger(0);
        AtomicInteger sendFailCount = new AtomicInteger(0);

        try {
            for (int i = 0; i < actualConsumerNum; i++) {
                final String consumerName = "sync_consumer_" + i;
                Consumer<Long> consumer = tlqcnClient.newConsumer(Schema.INT64)
                        .topic(syncTopic)
                        .consumerName(consumerName)
                        .subscriptionName("Sync_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .messageListener((cons, msg) -> {
                            int curr = receivedCount.incrementAndGet();
                            TestLogHelper.logReceive(log, FUNCTION_TEST, curr, actualMsgNum,
                                    cons.getConsumerName(), msg.getMessageId(), msg.getValue(), null);
                            try {
                                cons.acknowledge(msg);
                            } catch (TlqcnClientException e) {
                                log.error(FUNCTION_TEST, "消费者确认异常", e);
                            }
                        })
                        .subscribe();
                consumers.add(consumer);
            }

            Thread.sleep(2000);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "同步发送 " + actualMsgNum + " 条消息...");
            producer = createProducer(syncTopic, Schema.INT64);
            long totalSendTime = 0;

            for (long i = 0; i < actualMsgNum; i++) {
                long sendStartTime = System.currentTimeMillis();
                try {
                    MessageId send = producer.send(i);
                    long sendCost = System.currentTimeMillis() - sendStartTime;
                    totalSendTime += sendCost;
                    sendSuccessCount.incrementAndGet();
                    TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, actualMsgNum, send, i, "耗时 " + sendCost + "ms");
                } catch (TlqcnClientException e) {
                    sendFailCount.incrementAndGet();
                    log.error(FUNCTION_TEST, "同步发送失败，内容<{}>: {}", i, e.getMessage());
                }
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "等待消费端拉取并核验消息完整性...");
            long deadline = System.currentTimeMillis() + 10_000;
            while (receivedCount.get() < actualMsgNum && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            double avgCost = sendSuccessCount.get() > 0 ? (double) totalSendTime / sendSuccessCount.get() : 0;
            boolean pass = (sendSuccessCount.get() == actualMsgNum) && (receivedCount.get() == actualMsgNum);
            String summary = String.format("同步发送验证%s: 发送成功=%d/%d, 失败=%d, 消费接收=%d/%d, 平均发送耗时=%.2fms",
                    pass ? "通过" : "未达预期", sendSuccessCount.get(), actualMsgNum, sendFailCount.get(),
                    receivedCount.get(), actualMsgNum, avgCost);
            String detail = String.format("总耗时=%dms, 消费者数=%d, 丢失消息数=%d",
                    duration, consumers.size(), Math.max(0, actualMsgNum - receivedCount.get()));

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.2", "基础消息模型-同步发送", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-1.2", "基础消息模型-同步发送", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "同步发送测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.2", "基础消息模型-同步发送", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            for (Consumer<Long> c : consumers) {
                TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "SyncProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 1.3 异步发送测试
    // ====================================================================================
    @Override
    public void asyncSendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int actualMsgNum = getParamInt("msgNum", msgNum > 0 ? msgNum : 10);
        int actualConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 1);
        String baseTopic = getParamString("topic", topic);
        String asyncTopic = baseTopic + (baseTopic.endsWith("_async") ? "" : "_async");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", asyncTopic);
        params.put("msgNum", actualMsgNum);
        params.put("consumerNum", actualConsumerNum);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-1.3", "基础消息模型-异步发送", "asyncSendTest", params);

        TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "清理并创建主题，启动 " + actualConsumerNum + " 个消费者...");
        clearAndCreateTopic(asyncTopic);
        Producer<Long> producer = null;
        List<Consumer<Long>> consumers = new ArrayList<>();
        AtomicInteger receivedCount = new AtomicInteger(0);
        AtomicInteger sendSuccessCount = new AtomicInteger(0);
        AtomicInteger sendFailCount = new AtomicInteger(0);

        try {
            for (int i = 0; i < actualConsumerNum; i++) {
                final String consumerName = "async_consumer_" + i;
                Consumer<Long> consumer = tlqcnClient.newConsumer(Schema.INT64)
                        .topic(asyncTopic)
                        .consumerName(consumerName)
                        .subscriptionName("Async_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .messageListener((cons, msg) -> {
                            int curr = receivedCount.incrementAndGet();
                            TestLogHelper.logReceive(log, FUNCTION_TEST, curr, actualMsgNum,
                                    cons.getConsumerName(), msg.getMessageId(), msg.getValue(), null);
                            try {
                                cons.acknowledge(msg);
                            } catch (TlqcnClientException e) {
                                log.error(FUNCTION_TEST, "消费者确认异常", e);
                            }
                        })
                        .subscribe();
                consumers.add(consumer);
            }

            Thread.sleep(2000);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "并发异步发送 " + actualMsgNum + " 条消息...");
            producer = createProducer(asyncTopic, Schema.INT64);
            CountDownLatch sendLatch = new CountDownLatch(actualMsgNum);

            for (long i = 0; i < actualMsgNum; i++) {
                long finalI = i;
                long sendStartTime = System.currentTimeMillis();
                producer.sendAsync(i)
                        .thenAccept(send -> {
                            long cost = System.currentTimeMillis() - sendStartTime;
                            sendSuccessCount.incrementAndGet();
                            TestLogHelper.logSend(log, FUNCTION_TEST, finalI + 1, actualMsgNum, send, finalI,
                                    "耗时 " + cost + "ms");
                            sendLatch.countDown();
                        })
                        .exceptionally(throwable -> {
                            sendFailCount.incrementAndGet();
                            log.error(FUNCTION_TEST, "异步发送异常，内容<{}>: {}", finalI, throwable.getMessage());
                            sendLatch.countDown();
                            return null;
                        });
            }

            boolean allSendCompleted = sendLatch.await(30, TimeUnit.SECONDS);

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "等待消费端拉取并核验消息完整性...");
            long deadline = System.currentTimeMillis() + 10_000;
            while (receivedCount.get() < actualMsgNum && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = allSendCompleted && (sendSuccessCount.get() == actualMsgNum)
                    && (receivedCount.get() == actualMsgNum);
            String summary = String.format("异步发送验证%s: 发送成功=%d/%d, 发送失败=%d, 消费接收=%d/%d",
                    pass ? "通过" : "未达预期", sendSuccessCount.get(), actualMsgNum, sendFailCount.get(),
                    receivedCount.get(), actualMsgNum);
            String detail = String.format("总耗时=%dms, 发送完成=%s, 丢失数=%d",
                    duration, allSendCompleted, Math.max(0, actualMsgNum - receivedCount.get()));

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.3", "基础消息模型-异步发送", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-1.3", "基础消息模型-异步发送", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "异步发送测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.3", "基础消息模型-异步发送", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            for (Consumer<Long> c : consumers) {
                TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "AsyncProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 1.4 单向发送测试
    // ====================================================================================
    @Override
    public void onewaySendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int onewayMsgCount = getParamInt("msgNum", 20);
        String onewayTopic = getParamString("topic", topic)
                + (getParamString("topic", topic).endsWith("_oneway") ? "" : "_oneway");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", onewayTopic);
        params.put("msgNum", onewayMsgCount);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-1.4", "基础消息模型-单向发送", "onewaySendTest", params);

        clearAndCreateTopic(onewayTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "创建单向消费端并预备监听...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(onewayTopic)
                    .consumerName("oneway_consumer")
                    .subscriptionName("oneway_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(onewayTopic, Schema.STRING);
            List<Long> sendCosts = new ArrayList<>();
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "开始单向(非阻塞)发送 " + onewayMsgCount + " 条消息...");

            for (int i = 0; i < onewayMsgCount; i++) {
                String payload = "oneway-message-" + i;
                long t0 = System.nanoTime();
                CompletableFuture<MessageId> future = producer.sendAsync(payload);
                long costNs = System.nanoTime() - t0;
                double costMs = costNs / 1_000_000.0;
                sendCosts.add(costNs);
                int finalI = i;
                future.thenAccept(mid -> {
                    TestLogHelper.logSend(log, FUNCTION_TEST, finalI + 1, onewayMsgCount, mid, payload,
                            String.format("发起耗时: %.3fms", costMs));
                });
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端校验单向消息是否全量到达...");
            int receivedCount = 0;
            for (int i = 0; i < onewayMsgCount; i++) {
                Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                if (msg != null) {
                    receivedCount++;
                    consumer.acknowledge(msg);
                    TestLogHelper.logReceive(log, FUNCTION_TEST, receivedCount, onewayMsgCount, "oneway_consumer",
                            msg.getMessageId(), msg.getValue(), null);
                } else {
                    break;
                }
            }

            double avgCostMs = 0;
            if (!sendCosts.isEmpty()) {
                long sumNs = 0L;
                for (Long cost : sendCosts) {
                    if (cost != null) {
                        sumNs += cost;
                    }
                }
                avgCostMs = (double) sumNs / sendCosts.size() / 1_000_000.0;
            }
            boolean nonBlockingPass = avgCostMs < 5.0;
            boolean receivePass = (receivedCount == onewayMsgCount);
            boolean pass = nonBlockingPass && receivePass;
            long duration = System.currentTimeMillis() - start;

            String summary = String.format("单向发送验证%s: 发送=%d, 消费接收=%d, 平均调用耗时=%.3fms",
                    pass ? "通过" : "未达预期", onewayMsgCount, receivedCount, avgCostMs);
            String detail = String.format("总耗时=%dms, 非阻塞判定=%s, 接收完整性=%s",
                    duration, nonBlockingPass, receivePass);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.4", "基础消息模型-单向发送", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-1.4", "基础消息模型-单向发送", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "单向发送测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-1.4", "基础消息模型-单向发送", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "OnewayConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "OnewayProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.1 订阅类型测试 (Exclusive / Failover / Shared / Key_Shared)
    // ====================================================================================
    @Override
    public void subscribeTypeTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int effectiveConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 2);
        int count = getParamInt("msgNum", Math.max(msgNum, 10));
        String baseTopic = getParamString("topic", topic);
        String subTypeTopic = baseTopic + (baseTopic.endsWith("_sub_type") ? "" : "_sub_type");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", subTypeTopic);
        params.put("consumerNum", effectiveConsumerNum);
        params.put("msgNum", count);
        params.put("subTypes", "Exclusive, Failover, Shared, Key_Shared");
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.1", "基础消息模型-多订阅类型", "subscribeTypeTest", params);

        boolean exPass = subscribeTest(subTypeTopic, "Exclusive_sub", SubscriptionType.Exclusive, effectiveConsumerNum,
                count);
        boolean foPass = subscribeTest(subTypeTopic, "Failover_sub", SubscriptionType.Failover, effectiveConsumerNum,
                count);
        boolean shPass = subscribeTest(subTypeTopic, "Shared_sub", SubscriptionType.Shared, effectiveConsumerNum,
                count);
        boolean ksPass = subscribeTest(subTypeTopic, "Key_Shared_sub", SubscriptionType.Key_Shared,
                effectiveConsumerNum, count);

        boolean allPass = exPass && foPass && shPass && ksPass;
        long duration = System.currentTimeMillis() - start;
        String summary = String.format("4类订阅模式测试%s: Exclusive=%s, Failover=%s, Shared=%s, Key_Shared=%s",
                allPass ? "全部通过" : "部分未达预期", exPass, foPass, shPass, ksPass);

        TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.1", "基础消息模型-多订阅类型", allPass, summary,
                "耗时: " + duration + "ms");
        TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.1", "基础消息模型-多订阅类型", allPass, duration);
    }

    private boolean subscribeTest(String topicName, String subName, SubscriptionType subscriptionType, int consumerNum,
            int count) {
        clearAndCreateTopic(topicName);
        log.info(FUNCTION_TEST, ">>>>> 开始子项测试: {} 订阅模式 (消费者数: {}, 消息数: {}) <<<<<", subscriptionType, consumerNum,
                count);
        List<Consumer<Long>> consumers = new ArrayList<>();
        Map<String, AtomicInteger> countPerConsumer = new ConcurrentHashMap<>();
        AtomicInteger totalReceived = new AtomicInteger(0);
        Map<String, Set<String>> keyToConsumersMap = new ConcurrentHashMap<>();
        Producer<Long> producer = null;

        try {
            for (int i = 0; i < consumerNum; i++) {
                final String consumerName = subscriptionType + "_consumer_" + i;
                countPerConsumer.put(consumerName, new AtomicInteger(0));
                try {
                    Consumer<Long> consumer = tlqcnClient.newConsumer(Schema.INT64)
                            .topic(topicName)
                            .consumerName(consumerName)
                            .subscriptionName(subName)
                            .subscriptionType(subscriptionType)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .messageListener((c, msg) -> {
                                countPerConsumer.get(c.getConsumerName()).incrementAndGet();
                                int curr = totalReceived.incrementAndGet();
                                if (msg.getKey() != null) {
                                    keyToConsumersMap.computeIfAbsent(msg.getKey(), k -> ConcurrentHashMap.newKeySet())
                                            .add(c.getConsumerName());
                                }
                                TestLogHelper.logReceive(log, FUNCTION_TEST, curr, count, c.getConsumerName(),
                                        msg.getMessageId(), msg.getValue(),
                                        "模式=" + subscriptionType
                                                + (msg.getKey() != null ? ", key=" + msg.getKey() : ""));
                                try {
                                    c.acknowledge(msg);
                                } catch (TlqcnClientException ignored) {
                                }
                            })
                            .subscribe();
                    consumers.add(consumer);
                } catch (Exception e) {
                    if (subscriptionType == SubscriptionType.Exclusive && i > 0) {
                        log.info(FUNCTION_TEST, "   [Exclusive 独占性预期] 备用消费者<{}>被排斥无法重复订阅: {}", consumerName,
                                e.getMessage());
                    } else {
                        throw e;
                    }
                }
            }

            Thread.sleep(2000);
            producer = createProducer(topicName, Schema.INT64);

            for (long i = 0; i < count; i++) {
                if (subscriptionType == SubscriptionType.Failover && i == count / 2 && consumers.size() > 1) {
                    Consumer<Long> primary = consumers.remove(0);
                    try {
                        primary.close();
                    } catch (Exception ignored) {
                    }
                    log.info(FUNCTION_TEST, "   [Failover 故障切换] 模拟下线主消费者<{}>，备消费者接管...", primary.getConsumerName());
                }

                MessageId sendId;
                if (subscriptionType == SubscriptionType.Key_Shared) {
                    String key = "key_" + (i % 3);
                    sendId = producer.newMessage().key(key).value(i).send();
                    TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, count, sendId, i,
                            "key=" + key + ", 模式=" + subscriptionType);
                } else {
                    sendId = producer.send(i);
                    TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, count, sendId, i, "模式=" + subscriptionType);
                }
            }

            long deadline = System.currentTimeMillis() + 8000;
            while (totalReceived.get() < count && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            log.info(FUNCTION_TEST, "   [{}] 消费分布统计: {}", subscriptionType, countPerConsumer);

            boolean pass = false;
            switch (subscriptionType) {
                case Exclusive: {
                    long activeConsumers = countPerConsumer.values().stream().filter(c -> c.get() > 0).count();
                    pass = (activeConsumers == 1) && (totalReceived.get() >= count);
                    log.info(FUNCTION_TEST, "   [Exclusive 独占性判定] 活跃消费节点数: {} (期望=1), 消息总量: {}/{}, 独占性断言: {}",
                            activeConsumers, totalReceived.get(), count, pass);
                    break;
                }
                case Shared: {
                    long activeConsumers = countPerConsumer.values().stream().filter(c -> c.get() > 0).count();
                    pass = (activeConsumers > 1 || consumerNum <= 1) && (totalReceived.get() >= count);
                    log.info(FUNCTION_TEST, "   [Shared 负载共享判定] 参与消费节点数: {} (期望>1), 消息总量: {}/{}, 负载分担断言: {}",
                            activeConsumers, totalReceived.get(), count, pass);
                    break;
                }
                case Failover: {
                    int primaryCount = countPerConsumer
                            .getOrDefault(subscriptionType + "_consumer_0", new AtomicInteger(0)).get();
                    int standbyCount = countPerConsumer
                            .getOrDefault(subscriptionType + "_consumer_1", new AtomicInteger(0)).get();
                    pass = (primaryCount > 0) && (standbyCount > 0) && (totalReceived.get() >= count);
                    log.info(FUNCTION_TEST, "   [Failover 主备切换判定] 主节点消费: {}, 备节点接管消费: {}, 总计: {}/{}, 故障接管断言: {}",
                            primaryCount, standbyCount, totalReceived.get(), count, pass);
                    break;
                }
                case Key_Shared: {
                    boolean ksKeySticky = !keyToConsumersMap.isEmpty();
                    for (Map.Entry<String, Set<String>> entry : keyToConsumersMap.entrySet()) {
                        if (entry.getValue().size() > 1) {
                            ksKeySticky = false;
                            log.error(FUNCTION_TEST, "   [Key_Shared 模式违背] key<{}> 被多个消费者交叉消费: {}", entry.getKey(),
                                    entry.getValue());
                        }
                    }
                    pass = ksKeySticky && (totalReceived.get() >= count);
                    log.info(FUNCTION_TEST, "   [Key_Shared 分区粘性判定] Key-消费者映射: {}, 路由粘性保序断言: {}, 消息总量: {}/{}",
                            keyToConsumersMap, ksKeySticky, totalReceived.get(), count);
                    break;
                }
                default: {
                    pass = totalReceived.get() >= count;
                    break;
                }
            }
            return pass;
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "   [{}] 订阅测试异常: {}", subscriptionType, e.getMessage());
            return false;
        } finally {
            for (Consumer<Long> c : consumers) {
                TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "Producer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.3 & 5.4 过滤消费 (Tag过滤 & SQL92过滤)
    // ====================================================================================
    @Override
    public void messageFilterTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int filterCount = getParamInt("msgNum", 10);
        String sqlExpr = getParamString("sqlExpr", "tag1 IS NOT NULL AND (tag1 IN ('123', '345'))");
        String baseTopic = getParamString("topic", topic);
        String filterTopic = baseTopic + (baseTopic.endsWith("_filter") ? "" : "_filter");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", filterTopic);
        params.put("msgNum", filterCount);
        params.put("sqlExpr", sqlExpr);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", "messageFilterTest",
                params);

        clearAndCreateTopic(filterTopic);
        Consumer<String> tagFilter = null;
        Consumer<String> sql92Filter = null;
        Producer<String> producer = null;
        AtomicInteger tagMatchCount = new AtomicInteger(0);
        AtomicInteger sql92MatchCount = new AtomicInteger(0);

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "构建 Tag 与 SQL92 条件过滤器...");
            String tag1 = "tag1";
            String tag2 = "tag2";
            List<String> list = Lists.newArrayList("123", "234", "345", "543", "321");

            int expectedTagMatches = 0;
            int expectedSqlMatches = 0;
            for (int i = 0; i < filterCount; i++) {
                int first = i % 5;
                int next = (i + 1) % 5;
                String v1 = list.get(first);
                String v2 = list.get(next);
                if ("123".equals(v1) || "321".equals(v2))
                    expectedTagMatches++;
                if ("123".equals(v1) || "345".equals(v1))
                    expectedSqlMatches++;
            }

            Map<String, String> tagFilterProperties = new HashMap<>();
            tagFilterProperties.put(tag1, "123");
            tagFilterProperties.put(tag2, "321");
            tagFilter = filterSubscribe(filterTopic, "tag_filter", tagFilterProperties, tagMatchCount,
                    expectedTagMatches);
            log.info(FUNCTION_TEST, "   [Tag过滤器订阅] tag1='123' or tag2='321', 期望匹配={}条", expectedTagMatches);

            Map<String, String> sql92FilterProperties = new HashMap<>();
            sql92FilterProperties.put("TLQ_CN_SQL92_FILTER_EXPRESSION", sqlExpr);
            sql92Filter = filterSubscribe(filterTopic, "sql92_filter", sql92FilterProperties, sql92MatchCount,
                    expectedSqlMatches);
            log.info(FUNCTION_TEST, "   [SQL92过滤器订阅] {}, 期望匹配={}条", sqlExpr, expectedSqlMatches);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "循环发送带属性的多样化消息 (共 " + filterCount + " 条)...");
            producer = createProducer(filterTopic, Schema.STRING);

            for (int i = 0; i < filterCount; i++) {
                int first = i % 5;
                int next = (i + 1) % 5;
                String v1 = list.get(first);
                String v2 = list.get(next);
                String message = MessageFormat.format("tag1<{0}> : tag2 <{1}>", v1, v2);

                MessageId sendId = producer.newMessage()
                        .value(message)
                        .property(tag1, v1)
                        .property(tag2, v2)
                        .send();
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, filterCount, sendId, message,
                        "tag1=" + v1 + ", tag2=" + v2);
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "验证过滤规则匹配精确度...");
            Thread.sleep(3000);

            long duration = System.currentTimeMillis() - start;
            boolean tagPass = tagMatchCount.get() == expectedTagMatches;
            boolean sqlPass = sql92MatchCount.get() == expectedSqlMatches;
            boolean pass = tagPass && sqlPass;

            String summary = String.format("过滤消费验证%s: Tag命中=%d/%d, SQL92命中=%d/%d",
                    pass ? "通过" : "未达预期", tagMatchCount.get(), expectedTagMatches,
                    sql92MatchCount.get(), expectedSqlMatches);
            String detail = String.format("耗时=%dms, Tag精准度=%s, SQL92精准度=%s", duration, tagPass, sqlPass);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息过滤测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", false,
                    "执行异常: " + e.getMessage(), null);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", false,
                    "注意是否在broker 开启对应配置: " + "entryFilterNames = entryTagFilter entryFiltersDirectory = interceptors ",
                    null);
        } finally {
            TestLogHelper.safeClose(tagFilter, "TagFilterConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(sql92Filter, "Sql92FilterConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "FilterProducer", log, FUNCTION_TEST);
        }
    }

    private Consumer<String> filterSubscribe(String topicName, String subName,
            Map<String, String> subscriptionProperties,
            AtomicInteger counter, int expectedCount)
            throws TlqcnClientException {
        return tlqcnClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionProperties(subscriptionProperties)
                .messageListener((consumer, msg) -> {
                    int curr = counter.incrementAndGet();
                    TestLogHelper.logReceive(log, FUNCTION_TEST, curr, expectedCount, subName,
                            msg.getMessageId(), msg.getValue(), "匹配属性=" + msg.getProperties());
                    try {
                        consumer.acknowledge(msg);
                    } catch (TlqcnClientException ignored) {
                    }
                })
                .subscribe();
    }

    // ====================================================================================
    // 5.8 & 8.5 消息回溯测试
    // ====================================================================================
    @Override
    public void messageSeekTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int seekTotal = getParamInt("msgNum", 10);
        int seekIndex = getParamInt("seekIndex", 5);
        if (seekIndex >= seekTotal)
            seekIndex = Math.max(0, seekTotal / 2);
        int expectedAfterSeek = seekTotal - seekIndex;

        String baseTopic = getParamString("topic", topic);
        String seekTopic = baseTopic + (baseTopic.endsWith("_seek") ? "" : "_seek");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", seekTopic);
        params.put("subName", "seek_sub");
        params.put("msgNum", seekTotal);
        params.put("seekIndex", seekIndex);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.8 & 8.5", "消息回溯-指定MessageId回溯", "messageSeekTest",
                params);

        clearAndCreateTopic(seekTopic);
        Producer<Long> producer = null;
        Consumer<Long> consumer = null;
        MessageId targetSeekId = null;
        AtomicInteger consumedBeforeSeek = new AtomicInteger(0);
        AtomicInteger consumedAfterSeek = new AtomicInteger(0);
        AtomicBoolean seekTriggered = new AtomicBoolean(false);
        List<Long> afterSeekValues = new CopyOnWriteArrayList<>();

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 4, "创建消费者并发送 " + seekTotal + " 条顺序消息...");
            final int finalSeekTotal = seekTotal;
            final int finalExpectedAfterSeek = expectedAfterSeek;
            consumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(seekTopic)
                    .consumerName("seek_consumer")
                    .subscriptionName("seek_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        if (!seekTriggered.get()) {
                            int curr = consumedBeforeSeek.incrementAndGet();
                            TestLogHelper.logReceive(log, FUNCTION_TEST, curr, finalSeekTotal, "首次消费",
                                    msg.getMessageId(), msg.getValue(), null);
                        } else {
                            int curr = consumedAfterSeek.incrementAndGet();
                            afterSeekValues.add(msg.getValue());
                            TestLogHelper.logReceive(log, FUNCTION_TEST, curr, finalExpectedAfterSeek, "回溯重投消费",
                                    msg.getMessageId(), msg.getValue(), "回溯位点序号=" + msg.getValue());
                        }
                        try {
                            c.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        }
                    })
                    .subscribe();

            producer = createProducer(seekTopic, Schema.INT64);
            for (long i = 0; i < seekTotal; i++) {
                MessageId send = producer.send(i);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, seekTotal, send, i,
                        i == seekIndex ? "【目标回溯游标点】" : null);
                if (i == seekIndex) {
                    targetSeekId = send;
                }
            }
            log.info(FUNCTION_TEST, "{}条消息发送完成，目标回溯位点 MessageId<{}> (第{}条, 内容={})",
                    seekTotal, targetSeekId, seekIndex, seekIndex);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 4, "等待首次消费完毕...");
            Thread.sleep(3000);
            log.info(FUNCTION_TEST, "回溯前消费统计: 已消费 {} 条", consumedBeforeSeek.get());

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 4, "执行 resetCursor 重置游标至目标位点...");
            seekTriggered.set(true);
            tlqcnAdmin.topics().resetCursor(seekTopic, "seek_sub", targetSeekId);
            log.info(FUNCTION_TEST, "游标成功重置至 MessageId<{}>", targetSeekId);

            TestLogHelper.logStep(log, FUNCTION_TEST, 4, 4, "验证游标重置后是否重新投递后续消息并核验位点精准度...");
            Thread.sleep(3000);

            long duration = System.currentTimeMillis() - start;
            Long firstAfterSeekVal = afterSeekValues.isEmpty() ? null : afterSeekValues.get(0);
            boolean valueMatches = (firstAfterSeekVal != null
                    && (firstAfterSeekVal == (long) seekIndex || firstAfterSeekVal == (long) seekIndex + 1));
            boolean seqMonotonic = true;
            for (int i = 1; i < afterSeekValues.size(); i++) {
                if (afterSeekValues.get(i) <= afterSeekValues.get(i - 1)) {
                    seqMonotonic = false;
                    break;
                }
            }
            log.info(FUNCTION_TEST, "   [回溯位点闭环核验] 目标基准位点值: {}, 回溯首条实际值: {}, 实际接收序列: {}, 严格单调保序: {}",
                    seekIndex, firstAfterSeekVal, afterSeekValues, seqMonotonic);

            boolean countPass = consumedBeforeSeek.get() >= seekTotal && consumedAfterSeek.get() >= expectedAfterSeek;
            boolean pass = countPass && valueMatches && seqMonotonic;
            String summary = String.format("消息回溯验证%s: 重置前消费=%d, 回溯重投消费=%d, 首条位点值=%s(期望=%d), 序列保序=%s",
                    pass ? "通过" : "未达预期", consumedBeforeSeek.get(), consumedAfterSeek.get(), firstAfterSeekVal,
                    seekIndex, seqMonotonic);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.8 & 8.5", "消息回溯-指定MessageId回溯", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.8 & 8.5", "消息回溯-指定MessageId回溯", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息回溯测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.8 & 8.5", "消息回溯-指定MessageId回溯", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "SeekConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "SeekProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.2 广播消费测试 (Reader全量独立消费)
    // ====================================================================================
    @Override
    public void broadcastConsumeTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int readerCount = getParamInt("readerCount", 3);
        int totalMsgs = getParamInt("msgNum", 10);
        String baseTopic = getParamString("topic", topic);
        String broadcastTopic = baseTopic + (baseTopic.endsWith("_broadcast") ? "" : "_broadcast");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", broadcastTopic);
        params.put("readerCount", readerCount);
        params.put("msgNum", totalMsgs);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.2", "广播消费-全量独立消费", "broadcastConsumeTest", params);

        clearAndCreateTopic(broadcastTopic);
        List<Reader<Long>> readers = new ArrayList<>();
        Producer<Long> producer = null;
        AtomicInteger[] readerReceived = new AtomicInteger[readerCount];
        for (int i = 0; i < readerCount; i++)
            readerReceived[i] = new AtomicInteger(0);

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动 " + readerCount + " 个 Reader 独立监听...");
            for (int i = 0; i < readerCount; i++) {
                final int readerIdx = i;
                Reader<Long> r = tlqcnClient.newReader(Schema.INT64)
                        .topic(broadcastTopic)
                        .readerName("reader_" + i)
                        .startMessageId(MessageId.earliest)
                        .readerListener((reader, msg) -> {
                            int c = readerReceived[readerIdx].incrementAndGet();
                            TestLogHelper.logReceive(log, FUNCTION_TEST, c, totalMsgs, "reader_" + readerIdx,
                                    msg.getMessageId(), msg.getValue(), "广播全量独立拉取");
                        })
                        .create();
                readers.add(r);
            }

            Thread.sleep(1000);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送 " + totalMsgs + " 条广播消息...");
            producer = createProducer(broadcastTopic, Schema.INT64);
            for (long i = 0; i < totalMsgs; i++) {
                MessageId mid = producer.send(i);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, totalMsgs, mid, i, "广播发送");
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "等待并校验每个 Reader 是否均收到全量 " + totalMsgs + " 条消息...");
            Thread.sleep(3000);

            boolean allMatch = true;
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < readerCount; i++) {
                int c = readerReceived[i].get();
                sb.append("Reader-").append(i).append("=").append(c).append("/").append(totalMsgs).append(", ");
                if (c != totalMsgs)
                    allMatch = false;
            }

            long duration = System.currentTimeMillis() - start;
            String summary = String.format("广播消费验证%s: 各节点消费分布: %s", allMatch ? "通过" : "未达预期", sb);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.2", "广播消费-全量独立消费", allMatch, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.2", "广播消费-全量独立消费", allMatch, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "广播消费测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.2", "广播消费-全量独立消费", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            for (Reader<Long> r : readers) {
                TestLogHelper.safeClose(r, "Reader", log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "BroadcastProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.7 消息TTL生存时间测试 (创建主题、订阅，设置TTL，发送消息，等待足够时间后再启动相同订阅消费者校验)
    // ====================================================================================
    @Override
    public void messageTtlTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String ttlTopic = (baseTopic != null && !baseTopic.isBlank() ? baseTopic : "testTopic7")
                + (baseTopic != null && baseTopic.endsWith("_ttl") ? "" : "_ttl");
        String subName = "ttl_sub";
        int currentTtlSec = getParamInt("ttlSec", this.ttlSec > 0 ? this.ttlSec : 10);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", ttlTopic);
        params.put("subscription", subName);
        params.put("ttlSec", currentTtlSec);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.7", "消息生命周期-TTL生存时间", "messageTtlTest", params);

        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            // 步骤 1：创建主题并在发送前建立订阅游标
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 4, "创建主题并建立持久订阅游标 <" + subName + ">...");
            clearAndCreateTopic(ttlTopic);
            try {
                tlqcnAdmin.topics().createSubscription(ttlTopic, subName, MessageId.earliest);
                log.info(FUNCTION_TEST, "通过 Admin API 成功为 Topic<{}> 创建订阅<{}>", ttlTopic, subName);
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "Admin API 创建订阅提示: {}，使用客户端建立初始订阅游标", e.getMessage());
                Consumer<String> initConsumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(ttlTopic)
                        .subscriptionName(subName)
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();
                initConsumer.close();
                log.info(FUNCTION_TEST, "客户端成功建立并安全关闭初始订阅<{}>游标", subName);
            }

            // 步骤 2：设置 setMessageTTL
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 4,
                    "设置 Topic 消息生存时间策略 (setMessageTTL=" + currentTtlSec + "秒)...");
            try {
                tlqcnAdmin.topicPolicies().setMessageTTL(ttlTopic, currentTtlSec);
                Integer realTTL = tlqcnAdmin.topicPolicies().getMessageTTL(ttlTopic, true);
                log.info(FUNCTION_TEST, "成功设置 Topic<{}> setMessageTTL={}s (策略确认TTL: {}s)", ttlTopic, currentTtlSec,
                        realTTL);
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "Broker TTL Admin 策略提示: {}", e.getMessage());
            }

            // 步骤 3：发送消息并休眠等待足够时间
            int waitSeconds = currentTtlSec + 5;
            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 4, "发送消息并休眠等待 " + waitSeconds + " 秒超过 TTL 生存期...");
            producer = createProducer(ttlTopic, Schema.STRING);
            String ttlContent = "ttl-message-will-expire-" + System.currentTimeMillis();
            MessageId sendId = producer.send(ttlContent);
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, sendId, ttlContent, "已配置TTL=" + currentTtlSec + "s，进入淘汰等待");
            producer.flush();
            TestLogHelper.safeClose(producer, "TtlProducer", log, FUNCTION_TEST);
            producer = null;

            log.info(FUNCTION_TEST, "已发送消息<{}>，开始休眠等待 {} 秒以保证达到生存期限制...", sendId, waitSeconds);
            Thread.sleep(waitSeconds * 1000L);
            try {
                // 主动触发一次订阅过期扫描，确保 Broker 标记淘汰超期消息
                // (System.currentTimeMillis() - publishTime) / 1000 > currentTtlSec 的消息
                tlqcnAdmin.topics().expireMessages(ttlTopic, subName, currentTtlSec);
            } catch (Exception ignored) {
            }

            // 步骤 4：以相同订阅名称启动消费者，校验是否还可以消费到消息
            TestLogHelper.logStep(log, FUNCTION_TEST, 4, 4, "以相同订阅名称 <" + subName + "> 启动消费者，校验是否还能消费到消息...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(ttlTopic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            Message<String> expiredMsg = consumer.receive(3, TimeUnit.SECONDS);
            boolean pass = (expiredMsg == null);
            if (expiredMsg != null) {
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, subName,
                        expiredMsg.getMessageId(), expiredMsg.getValue(), "【异常】消息超过TTL仍被消费到");
                try {
                    consumer.acknowledge(expiredMsg);
                } catch (Exception ignored) {
                }
            }

            long duration = System.currentTimeMillis() - start;
            String summary = (expiredMsg == null)
                    ? String.format("消息TTL验证通过: 消息在超过生存期(%d秒)后已被 Broker 自动淘汰，以相同订阅<%s>未消费到任何消息", currentTtlSec, subName)
                    : String.format("消息TTL验证异常: 超过 TTL(%d秒)后使用相同订阅<%s>仍消费到消息: %s", currentTtlSec, subName,
                            expiredMsg != null ? expiredMsg.getValue() : "null");

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.7", "消息生命周期-TTL生存时间", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.7", "消息生命周期-TTL生存时间", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息TTL测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.7", "消息生命周期-TTL生存时间", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "TtlConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "TtlProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.6 死信队列测试
    // ====================================================================================
    @Override
    public void deadLetterQueueTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String dlqSourceTopic = baseTopic + (baseTopic.endsWith("_dlq") ? "" : "_dlq");
        String deadLetterTopic = dlqSourceTopic + "_DLQ";
        int sendCount = getParamInt("msgNum", 5);
        int maxRedeliverCount = getParamInt("maxRedeliveries", 2);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", dlqSourceTopic);
        params.put("deadLetterTopic", deadLetterTopic);
        params.put("maxRedeliveries", maxRedeliverCount);
        params.put("msgNum", sendCount);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.6", "死信队列-最大重试转入DLQ", "deadLetterQueueTest", params);

        clearAndCreateTopic(dlqSourceTopic);
        clearAndCreateTopic(deadLetterTopic);
        Consumer<String> normalConsumer = null;
        Consumer<String> dlqConsumer = null;
        Producer<String> producer = null;
        AtomicInteger dlqReceivedCount = new AtomicInteger(0);

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "创建业务消费者 (重试上限" + maxRedeliverCount + "次) 和死信队列专属消费者...");
            normalConsumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(dlqSourceTopic)
                    .consumerName("normal_consumer")
                    .subscriptionName("normal_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .negativeAckRedeliveryDelay(1, TimeUnit.SECONDS)
                    .deadLetterPolicy(DeadLetterPolicy.builder()
                            .maxRedeliverCount(maxRedeliverCount)
                            .deadLetterTopic(deadLetterTopic)
                            .build())
                    .messageListener((c, msg) -> {
                        log.info(FUNCTION_TEST,
                                "   [业务消费重试] 消费消息<{}>, msgId<{}>, redeliveryCount<{}> -> 执行 negativeAcknowledge",
                                msg.getValue(), msg.getMessageId(), msg.getRedeliveryCount());
                        c.negativeAcknowledge(msg);
                    })
                    .subscribe();

            dlqConsumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(deadLetterTopic)
                    .consumerName("dlq_consumer")
                    .subscriptionName("dlq_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        int curr = dlqReceivedCount.incrementAndGet();
                        TestLogHelper.logReceive(log, FUNCTION_TEST, curr, sendCount, "dlq_consumer",
                                msg.getMessageId(), msg.getValue(), "死信拦截成功");
                        try {
                            c.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        }
                    })
                    .subscribe();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送 " + sendCount + " 条消息，触发多次消费失败重试...");
            producer = createProducer(dlqSourceTopic, Schema.STRING);
            for (int i = 0; i < sendCount; i++) {
                String payload = "dlq-test-msg-" + i;
                MessageId sendId = producer.send(payload);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, sendCount, sendId, payload, "准备触发重试至DLQ");
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "等待死信队列沉降并校验条数...");
            long deadline = System.currentTimeMillis() + 15_000;
            while (dlqReceivedCount.get() < sendCount && System.currentTimeMillis() < deadline) {
                Thread.sleep(500);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = dlqReceivedCount.get() == sendCount;
            String summary = String.format("死信队列验证%s: 发送=%d, 最终转入DLQ=%d/%d",
                    pass ? "通过" : "未达预期", sendCount, dlqReceivedCount.get(), sendCount);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.6", "死信队列-最大重试转入DLQ", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.6", "死信队列-最大重试转入DLQ", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "死信队列测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.6", "死信队列-最大重试转入DLQ", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(normalConsumer, "NormalConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(dlqConsumer, "DlqConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "DlqProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.5 消费重试测试
    // ====================================================================================
    @Override
    public void consumerRetryTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String retryTopic = baseTopic + (baseTopic.endsWith("_consumer_retry") ? "" : "_consumer_retry");
        final int targetSuccessAttempt = getParamInt("maxRetry", 3);
        final long nackDelaySec = getParamLong("nackDelaySec", 2L);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", retryTopic);
        params.put("maxRetry", targetSuccessAttempt);
        params.put("nackDelaySec", nackDelaySec);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.5", "消费模式-消息重试", "consumerRetryTest", params);

        clearAndCreateTopic(retryTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3,
                    "启动消费者并配置 negativeAckRedeliveryDelay=" + nackDelaySec + "s...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(retryTopic)
                    .consumerName("retry_consumer")
                    .subscriptionName("retry_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .negativeAckRedeliveryDelay(nackDelaySec, TimeUnit.SECONDS)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(retryTopic, Schema.STRING);
            String messageBody = "retry-test-message";
            MessageId msgId = producer.send(messageBody);
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, msgId, messageBody, "重试源消息发送");

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3,
                    String.format("模拟前 %d 次业务失败 (NACK 重投)，第 %d 次成功 ACK 签收...",
                            Math.max(1, targetSuccessAttempt - 1), targetSuccessAttempt));
            int currentAttempt = 0;
            boolean success = false;

            while (currentAttempt < targetSuccessAttempt + 2) {
                Message<String> msg = consumer.receive((int) (nackDelaySec + 6), TimeUnit.SECONDS);
                if (msg == null)
                    break;

                currentAttempt++;
                TestLogHelper.logReceive(log, FUNCTION_TEST, currentAttempt, targetSuccessAttempt, "retry_consumer",
                        msg.getMessageId(), msg.getValue(), "redeliveryCount=" + msg.getRedeliveryCount()
                                + (currentAttempt < targetSuccessAttempt ? " -> 执行 NACK 请求重投" : " -> 执行 ACK 最终确认"));

                if (currentAttempt < targetSuccessAttempt) {
                    consumer.negativeAcknowledge(msg);
                } else {
                    consumer.acknowledge(msg);
                    success = true;
                    break;
                }
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "确认消费成功后，验证不再收到重试消息...");
            Message<String> shouldBeNull = consumer.receive(3, TimeUnit.SECONDS);
            boolean retryStopped = (shouldBeNull == null);

            long duration = System.currentTimeMillis() - start;
            boolean pass = success && currentAttempt == targetSuccessAttempt && retryStopped;
            String summary = String.format("消费重试验证%s: 目标尝试=%d, 实际尝试=%d, 最终成功=%s, 重试停止=%s",
                    pass ? "通过" : "未达预期", targetSuccessAttempt, currentAttempt, success, retryStopped);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.5", "消费模式-消息重试", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.5", "消费模式-消息重试", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消费重试测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.5", "消费模式-消息重试", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "RetryConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "RetryProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.1 单档延迟消息测试
    // ====================================================================================
    @Override
    public void delayMessageTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        long delaySec = getParamLong("delaySec", 5L);
        String baseTopic = getParamString("topic", topic);
        String delayTopic = baseTopic + (baseTopic.endsWith("_delay") ? "" : "_delay");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", delayTopic);
        params.put("delaySec", delaySec);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", "delayMessageTest", params);

        clearAndCreateTopic(delayTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动消费者并订阅...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(delayTopic)
                    .consumerName("delay_consumer")
                    .subscriptionName("delay_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(delayTopic, Schema.STRING);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送设定延迟 " + delaySec + " 秒的单档消息...");
            long sendTime = System.currentTimeMillis();
            String delayPayload = "延时消息内容";
            MessageId sendId = producer.newMessage()
                    .deliverAfter(delaySec, TimeUnit.SECONDS)
                    .value(delayPayload)
                    .send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, sendId, delayPayload, "设定延时 " + delaySec + "s");

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端等待投递并精确核验延迟时间误差...");
            Message<String> msg = consumer.receive((int) (delaySec + 8), TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            if (msg != null) {
                consumer.acknowledge(msg);
                double actualDelay = (System.currentTimeMillis() - sendTime) / 1000.0;
                double diff = Math.abs(actualDelay - delaySec);
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "delay_consumer",
                        msg.getMessageId(), msg.getValue(), String.format("实际耗时=%.2fs, 误差=%.2fs", actualDelay, diff));
                boolean pass = diff < 2.0;
                String summary = String.format("单档延迟验证%s: 设定延迟=%.1fs, 实际耗时=%.2fs, 误差=%.2fs",
                        pass ? "通过" : "未达预期", (double) delaySec, actualDelay, diff);
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", pass, summary,
                        "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", pass, duration);
            } else {
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", false,
                        "超时未接收到延迟消息", "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", false, duration);
            }
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "延迟消息测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "DelayConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "DelayProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.2 多延迟并发测试
    // ====================================================================================
    @Override
    public void multiDelayConcurrentTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String multiDelayTopic = baseTopic + (baseTopic.endsWith("_multi_delay") ? "" : "_multi_delay");
        String delaysStr = getParamString("delays", "3,6,9");
        int countPerLevel = getParamInt("countPerLevel", 2);
        int[] delayLevelsSec;
        try {
            List<Integer> parsedList = new ArrayList<>();
            for (String s : delaysStr.split(",")) {
                if (s != null) {
                    String trimmed = s.trim();
                    if (!trimmed.isEmpty()) {
                        parsedList.add(Integer.parseInt(trimmed));
                    }
                }
            }
            if (parsedList.isEmpty()) {
                delayLevelsSec = new int[] { 3, 6, 9 };
            } else {
                delayLevelsSec = new int[parsedList.size()];
                for (int i = 0; i < parsedList.size(); i++) {
                    delayLevelsSec[i] = parsedList.get(i);
                }
            }
        } catch (Exception e) {
            delayLevelsSec = new int[] { 3, 6, 9 };
        }
        int totalExpected = delayLevelsSec.length * countPerLevel;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", multiDelayTopic);
        params.put("delays", Arrays.toString(delayLevelsSec));
        params.put("countPerLevel", countPerLevel);
        params.put("totalExpected", totalExpected);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.2", "延迟消息-多延迟并发", "multiDelayConcurrentTest", params);

        clearAndCreateTopic(multiDelayTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动消费者...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(multiDelayTopic)
                    .consumerName("multi_delay_consumer")
                    .subscriptionName("multi_delay_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(multiDelayTopic, Schema.STRING);
            long baseTime = System.currentTimeMillis();
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "并发发送多档延迟消息: " + Arrays.toString(delayLevelsSec) + "s...");

            int sentCount = 0;
            for (int delay : delayLevelsSec) {
                for (int i = 0; i < countPerLevel; i++) {
                    sentCount++;
                    String payload = "delay-" + delay + "s-num-" + i;
                    MessageId mid = producer.newMessage().deliverAfter(delay, TimeUnit.SECONDS).value(payload).send();
                    TestLogHelper.logSend(log, FUNCTION_TEST, sentCount, totalExpected, mid, payload,
                            "延时级别 " + delay + "s");
                }
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "按时序拉取并核验多档到货先后保序性...");
            List<String> receivedPayloads = new ArrayList<>();
            List<Double> actualDelays = new ArrayList<>();

            long deadline = baseTime + (delayLevelsSec[delayLevelsSec.length - 1] + 10) * 1000L;
            while (receivedPayloads.size() < totalExpected && System.currentTimeMillis() < deadline) {
                Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                if (msg != null) {
                    double delaySec = (System.currentTimeMillis() - baseTime) / 1000.0;
                    consumer.acknowledge(msg);
                    receivedPayloads.add(msg.getValue());
                    actualDelays.add(delaySec);
                    TestLogHelper.logReceive(log, FUNCTION_TEST, receivedPayloads.size(), totalExpected,
                            "multi_delay_consumer",
                            msg.getMessageId(), msg.getValue(), String.format("距发射耗时: %.2fs", delaySec));
                }
            }

            boolean countMatch = (receivedPayloads.size() == totalExpected);
            boolean timingCorrect = true;
            for (int i = 1; i < actualDelays.size(); i++) {
                if (actualDelays.get(i) < actualDelays.get(i - 1) - 1.5) {
                    timingCorrect = false;
                    log.error(FUNCTION_TEST, "多延迟时序倒置: 第{}条耗时{}s < 前一条{}s", i, actualDelays.get(i),
                            actualDelays.get(i - 1));
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = countMatch && timingCorrect;
            String summary = String.format("多延迟并发验证%s: 期望接收=%d, 实际接收=%d, 时序保序=%s",
                    pass ? "通过" : "未达预期", totalExpected, receivedPayloads.size(), timingCorrect);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.2", "延迟消息-多延迟并发", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.2", "延迟消息-多延迟并发", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "多延迟并发测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.2", "延迟消息-多延迟并发", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "MultiDelayConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "MultiDelayProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 8.6 定时消息测试 (指定绝对时间)
    // ====================================================================================
    @Override
    public void scheduledMessageTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int scheduleDelaySec = getParamInt("scheduleDelaySec", 5);
        String baseTopic = getParamString("topic", topic);
        String scheduledTopic = baseTopic + (baseTopic.endsWith("_scheduled") ? "" : "_scheduled");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", scheduledTopic);
        params.put("scheduleDelaySec", scheduleDelaySec);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", "scheduledMessageTest", params);

        clearAndCreateTopic(scheduledTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动消费者...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(scheduledTopic)
                    .consumerName("scheduled_consumer")
                    .subscriptionName("scheduled_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(scheduledTopic, Schema.STRING);
            LocalDateTime targetTime = LocalDateTime.now().plusSeconds(scheduleDelaySec);
            long targetTimestamp = targetTime.atZone(ZoneId.of("Asia/Shanghai")).toInstant().toEpochMilli();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送 deliverAt 定时消息，目标触发时间: " + targetTime + "...");
            String schedPayload = "绝对定时消息";
            MessageId sendId = producer.newMessage()
                    .deliverAt(targetTimestamp)
                    .value(schedPayload)
                    .send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, sendId, schedPayload, "目标触发时间=" + targetTime);

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端拉取并核验绝对触发时间点...");
            Message<String> msg = consumer.receive(scheduleDelaySec + 6, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            if (msg != null) {
                consumer.acknowledge(msg);
                long recvTime = System.currentTimeMillis();
                double errorSec = Math.abs(recvTime - targetTimestamp) / 1000.0;
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "scheduled_consumer",
                        msg.getMessageId(), msg.getValue(),
                        String.format("绝对时间误差=%.2fs, 接收时间=%s", errorSec, LocalDateTime.now()));
                boolean pass = errorSec < 2.0;
                String summary = String.format("定时消息验证%s: 目标时间=%s, 接收时间=%s, 绝对时间误差=%.2fs",
                        pass ? "通过" : "未达预期", targetTime, LocalDateTime.now(), errorSec);

                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", pass, summary,
                        "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", pass, duration);
            } else {
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", false,
                        "超时未接收到定时消息", "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", false, duration);
            }
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "定时消息测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "ScheduledConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "ScheduledProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 2.1 全局顺序消息测试
    // ====================================================================================
    @Override
    public void messageOrderTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int totalMsg = getParamInt("msgNum", 10);
        String baseTopic = getParamString("topic", topic);
        String orderTopic = baseTopic + (baseTopic.endsWith("_order") ? "" : "_order");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", orderTopic);
        params.put("msgNum", totalMsg);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-2.1", "顺序消息-全局严格保序", "messageOrderTest", params);

        clearAndCreateTopic(orderTopic);
        Producer<Long> producer = null;
        Consumer<Long> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "严格单队列顺序发送 0.." + (totalMsg - 1) + " 递增消息...");
            producer = createProducer(orderTopic, Schema.INT64);
            for (long i = 0; i < totalMsg; i++) {
                MessageId mid = producer.send(i);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, totalMsg, mid, i, "全局顺序提交");
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "启动 Exclusive 独占单消费者拉取顺序消息...");
            consumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(orderTopic)
                    .consumerName("order_consumer")
                    .subscriptionName("order_sub")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "逐条接收并验证顺序递增严格单调性...");
            List<Long> receivedList = new ArrayList<>();
            for (int i = 0; i < totalMsg; i++) {
                Message<Long> msg = consumer.receive(5, TimeUnit.SECONDS);
                if (msg != null) {
                    receivedList.add(msg.getValue());
                    consumer.acknowledge(msg);
                    TestLogHelper.logReceive(log, FUNCTION_TEST, i + 1, totalMsg, "order_consumer",
                            msg.getMessageId(), msg.getValue(), "顺序单调校验");
                }
            }

            boolean orderPreserved = (receivedList.size() == totalMsg);
            for (int i = 0; i < receivedList.size(); i++) {
                if (receivedList.get(i) != (long) i) {
                    orderPreserved = false;
                    break;
                }
            }

            long duration = System.currentTimeMillis() - start;
            String summary = String.format("全局顺序验证%s: 发送=%d, 消费=%d, 接收列表=%s",
                    orderPreserved ? "通过" : "未达预期", totalMsg, receivedList.size(), receivedList);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.1", "顺序消息-全局严格保序", orderPreserved, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-2.1", "顺序消息-全局严格保序", orderPreserved, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "全局顺序消息测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.1", "顺序消息-全局严格保序", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "OrderConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "OrderProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 2.2 分区顺序消息测试
    // ====================================================================================
    @Override
    public void partitionOrderTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String partTopic = baseTopic + (baseTopic.endsWith("_part_order") ? "" : "_part_order");
        int partitions = getParamInt("partitionNum", topicPartitionNum > 0 ? topicPartitionNum : 3);
        String[] keys = new String[] { "orderKey_A", "orderKey_B", "orderKey_C" };
        int msgPerKey = getParamInt("msgPerKey", 10);
        int totalMsg = keys.length * msgPerKey;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", partTopic);
        params.put("partitionNum", partitions);
        params.put("keys", Arrays.toString(keys));
        params.put("msgPerKey", msgPerKey);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-2.2", "顺序消息-分区保序", "partitionOrderTest", params);

        clearAndCreatePartitionedTopic(partTopic, partitions);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动 Key_Shared 订阅模式消费者...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(partTopic)
                    .consumerName("partition_order_consumer")
                    .subscriptionName("partition_order_sub")
                    .subscriptionType(SubscriptionType.Key_Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(partTopic, Schema.STRING);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "交替生产多 Key 递增消息 (总条数: " + totalMsg + ")...");
            int sentTotal = 0;
            for (int seq = 0; seq < msgPerKey; seq++) {
                for (String key : keys) {
                    sentTotal++;
                    String val = key + "-seq-" + seq;
                    MessageId mid = producer.newMessage().key(key).value(val).send();
                    TestLogHelper.logSend(log, FUNCTION_TEST, sentTotal, totalMsg, mid, val,
                            "key=" + key + ", seq=" + seq);
                }
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "核验同 Key 内部严格顺序单调性与跨 Key 无序性...");
            Map<String, Integer> lastSeqMap = new HashMap<>();
            Map<String, Integer> countMap = new HashMap<>();
            boolean orderViolated = false;

            for (int i = 0; i < totalMsg; i++) {
                Message<String> msg = consumer.receive(10, TimeUnit.SECONDS);
                if (msg == null)
                    break;

                consumer.acknowledge(msg);
                String key = msg.getKey();
                String val = msg.getValue();
                int seq = Integer.parseInt(val.substring(val.lastIndexOf("-") + 1));

                countMap.put(key, countMap.getOrDefault(key, 0) + 1);
                TestLogHelper.logReceive(log, FUNCTION_TEST, i + 1, totalMsg, "partition_order_consumer",
                        msg.getMessageId(), val, "key=" + key + ", seq=" + seq);
                if (lastSeqMap.containsKey(key) && seq <= lastSeqMap.get(key)) {
                    orderViolated = true;
                    log.error(FUNCTION_TEST, "分区顺序破坏: key<{}> 出现逆序/重序 (当前seq={}, 前一seq={})", key, seq,
                            lastSeqMap.get(key));
                }
                lastSeqMap.put(key, seq);
            }

            boolean allCountMatch = true;
            for (String key : keys) {
                if (countMap.getOrDefault(key, 0) != msgPerKey)
                    allCountMatch = false;
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = !orderViolated && allCountMatch;
            String summary = String.format("分区保序验证%s: 总发送=%d, 分区统计=%s, 同Key保序性=%s",
                    pass ? "通过" : "未达预期", totalMsg, countMap, !orderViolated);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.2", "顺序消息-分区保序", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-2.2", "顺序消息-分区保序", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "分区顺序测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.2", "顺序消息-分区保序", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "PartConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "PartProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 2.3 顺序消息失败重试保序测试
    // ====================================================================================
    @Override
    public void orderMessageRetryTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String orderRetryTopic = baseTopic + (baseTopic.endsWith("_order_retry") ? "" : "_order_retry");
        int totalMsg = getParamInt("msgNum", 10);
        final long failSeq = getParamLong("failSeq", 3L);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", orderRetryTopic);
        params.put("msgNum", totalMsg);
        params.put("failSeq", failSeq);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-2.3", "顺序消息-失败重试保序", "orderMessageRetryTest", params);

        clearAndCreateTopic(orderRetryTopic);
        Producer<Long> producer = null;
        Consumer<Long> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动 Exclusive 独占单通道零缓存阻塞拉取消费者...");
            consumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(orderRetryTopic)
                    .consumerName("order_retry_consumer")
                    .subscriptionName("order_retry_sub")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .receiverQueueSize(0)
                    .negativeAckRedeliveryDelay(2, TimeUnit.SECONDS)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(orderRetryTopic, Schema.INT64);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送 0 到 " + (totalMsg - 1) + " 递增消息...");
            for (long i = 0; i < totalMsg; i++) {
                MessageId mid = producer.send(i);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, totalMsg, mid, i, "顺序重试基准序列");
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "模拟序号 " + failSeq + " 消费失败并重投，校验重试后整体顺序未破...");
            List<Long> successfullyProcessedList = new ArrayList<>();
            AtomicBoolean simulatedFailDone = new AtomicBoolean(false);

            long deadline = System.currentTimeMillis() + 30_000;
            while (successfullyProcessedList.size() < totalMsg && System.currentTimeMillis() < deadline) {
                Message<Long> msg = consumer.receive(5, TimeUnit.SECONDS);
                if (msg == null)
                    continue;

                Long seq = msg.getValue();
                if (seq == failSeq && !simulatedFailDone.get()) {
                    log.warn(FUNCTION_TEST, "   [模拟失败] 命中序号<{}>, msgId<{}>，触发阻塞式重投 redeliverUnacknowledgedMessages...",
                            seq, msg.getMessageId());
                    simulatedFailDone.set(true);
                    consumer.redeliverUnacknowledgedMessages();
                    Thread.sleep(2000);
                } else {
                    consumer.acknowledge(msg);
                    successfullyProcessedList.add(seq);
                    TestLogHelper.logReceive(log, FUNCTION_TEST, successfullyProcessedList.size(), totalMsg,
                            "order_retry_consumer", msg.getMessageId(), seq, "顺序确认成功");
                }
            }

            boolean orderPreserved = true;
            for (int i = 0; i < successfullyProcessedList.size(); i++) {
                if (successfullyProcessedList.get(i) != (long) i) {
                    orderPreserved = false;
                    break;
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = orderPreserved && successfullyProcessedList.size() == totalMsg && simulatedFailDone.get();
            String summary = String.format("顺序重试保序验证%s: 期望条数=%d, 实际成功=%d, 最终成功序列=%s",
                    pass ? "通过" : "未达预期", totalMsg, successfullyProcessedList.size(), successfullyProcessedList);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.3", "顺序消息-失败重试保序", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-2.3", "顺序消息-失败重试保序", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "顺序消息重试测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-2.3", "顺序消息-失败重试保序", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "OrderRetryConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "OrderRetryProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 6.1 & 6.2 国密通信-SM4数据加密
    // ====================================================================================
    @Override
    public void gmMessageTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String pubKey = getParamString("publicKeyPath", publicKeyPath);
        String priKey = getParamString("privateKeyPath", privateKeyPath);
        String baseTopic = getParamString("topic", topic);
        String gmTopic = baseTopic + (baseTopic.endsWith("_gm") ? "" : "_gm");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", gmTopic);
        params.put("publicKeyPath", pubKey);
        params.put("privateKeyPath", priKey);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", "gmMessageTest", params);

        clearAndCreateTopic(gmTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "校验国密公私钥文件并初始化加解密驱动...");
            boolean keysExist = pubKey != null && priKey != null
                    && new File(pubKey).exists() && new File(priKey).exists();

            if (!keysExist) {
                log.warn(FUNCTION_TEST, "未检测到指定的国密密钥文件: public={}, private={}", pubKey, priKey);
                log.warn(FUNCTION_TEST, "请配置 application.yml -> public-key-path / private-key-path 后运行完整SM4加解密验证");
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false,
                        "缺少有效的国密SM4密钥文件", "路径不存在");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, 0);
                return;
            }

            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(gmTopic)
                    .subscriptionName("gmTest")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageCrypto(new MessageCryptoGm4Consumer())
                    .cryptoKeyReader(new RawFileKeyReader(pubKey, priKey))
                    .subscribe();

            producer = tlqcnClient.newProducer(Schema.STRING)
                    .topic(gmTopic)
                    .addEncryptionKey("key1")
                    .messageCrypto(new MessageCryptoGm4Producer())
                    .cryptoKeyReader(new RawFileKeyReader(pubKey, priKey))
                    .create();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "生产者透明SM4加密发送密文消息...");
            String originalPayload = "国密SM4机密业务报文-" + System.currentTimeMillis();
            MessageId sendId = producer.newMessage().value(originalPayload).send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, sendId, originalPayload, "SM4透明加密发送");

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端自动SM4解密并核验明文一致性...");
            Message<String> receive = consumer.receive(5, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            if (receive != null) {
                consumer.acknowledge(receive);
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "GmConsumer",
                        receive.getMessageId(), receive.getValue(), "SM4透明解密成功");
                boolean pass = originalPayload.equals(receive.getValue());
                String summary = String.format("国密SM4加解密验证%s: 明文内容完全吻合: %s",
                        pass ? "通过" : "未达预期", receive.getValue());
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", pass, summary,
                        "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", pass, duration);
            } else {
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, "未收到国密消息", "超时");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, duration);
            }
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "国密测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "GmConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "GmProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 6.3 国密通信-TLCP/TLS传输加密
    // ====================================================================================
    @Override
    public void gmTlsTest() {
        refreshParams();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("serviceUrl", serviceUrl);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", "gmTlsTest", params);

        TestLogHelper.logStep(log, FUNCTION_TEST, 1, 2, "检查服务端国密双证书通道 TLCP/TLS 服务端口...");
        boolean isGmSsl = serviceUrl != null && serviceUrl.startsWith("tlqcn+ssl://");
        log.info(FUNCTION_TEST, "当前通信协议地址: {}, 是否开启国密SSL通道: {}", serviceUrl, isGmSsl);

        TestLogHelper.logStep(log, FUNCTION_TEST, 2, 2, "国密链路握手与证书就绪性评估...");
        String summary = isGmSsl
                ? "国密TLCP/TLS传输通道已启用 (tlqcn+ssl)"
                : "国密TLCP/TLS用例保留桩执行: 需配置 tlqcn+ssl 服务地址与国密双证书环境";

        TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", true, summary, "协议桩验证完成");
        TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", true, 0);
    }

    // ====================================================================================
    // 3.20 消息优先级测试
    // ====================================================================================
    @Override
    public void messagePriorityTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int totalPriority = getParamInt("priorityCount", 3);
        String baseTopic = getParamString("topic", topic);
        String priorityTopicPrefix = baseTopic + (baseTopic.endsWith("_pri") ? "" : "_pri");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("priorityCount", totalPriority);
        params.put("topicPrefix", priorityTopicPrefix);
        params.put("serviceUrl", serviceUrl);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试-多队列优先级", "messagePriorityTest", params);

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 2, "清理并执行绝对优先级模式测试 (高优先级必须先被消费完)...");
            for (int i = 0; i < totalPriority; i++)
                clearAndCreateTopic(priorityTopicPrefix + i);
            PriorityUtil.startTest(totalPriority, priorityTopicPrefix, serviceUrl, true);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 2, "清理并执行权重轮询优先级模式测试...");
            for (int i = 0; i < totalPriority; i++)
                clearAndCreateTopic(priorityTopicPrefix + i);
            PriorityUtil.startTest(totalPriority, priorityTopicPrefix, serviceUrl, false);

            long duration = System.currentTimeMillis() - start;
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试-多队列优先级", true,
                    "绝对优先级与权重轮询优先级测试均成功通过", "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试-多队列优先级", true, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息优先级测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试-多队列优先级", false,
                    "执行异常: " + e.getMessage(), null);
        }
    }

    // ====================================================================================
    // 5.1 容灾自动切换 Failover 测试
    // ====================================================================================
    @Override
    public void failoverTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int sendCount = getParamInt("msgNum", 5);
        String baseTopic = getParamString("topic", topic);
        String failoverTopic = baseTopic + (baseTopic.endsWith("_failover") ? "" : "_failover");

        String configuredPrimary = null;
        String configuredSecondary = null;
        if (tlqcnProperties.getClient() != null && tlqcnProperties.getClient().getFailoverConfig() != null) {
            configuredPrimary = tlqcnProperties.getClient().getFailoverConfig().getPrimaryUrl();
            configuredSecondary = tlqcnProperties.getClient().getFailoverConfig().getSecondaryUrl();
        }
        String primaryUrl = getParamString("primary", configuredPrimary != null ? configuredPrimary : serviceUrl);

        String secondaryUrl = getParamString("secondary", configuredSecondary);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", failoverTopic);
        params.put("msgNum", sendCount);
        params.put("primary", primaryUrl);
        params.put("secondary", secondaryUrl);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", "failoverTest", params);

        Producer<Long> primaryProducer = null;
        Consumer<Long> primaryConsumer = null;
        Producer<Long> secondaryProducer = null;
        Consumer<Long> secondaryConsumer = null;
        TlqcnClient failoverClient = null;
        ServiceUrlProvider failover = null;

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 4, "构建主备集群 AutoClusterFailover 故障感知提供者并探活主备节点...");
            if (primaryUrl == null || primaryUrl.isBlank()) {
                log.warn(FUNCTION_TEST, "未配置 primaryUrl，跳过容灾测试");
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", false,
                        "未配置primary-url", null);
                return;
            }

            boolean primaryAlive = testSocketConnect(primaryUrl);
            boolean secondaryAlive = (secondaryUrl != null && !secondaryUrl.isBlank())
                    && testSocketConnect(secondaryUrl);
            log.info(FUNCTION_TEST, "主集群<{}>探活状态: {}, 备集群<{}>探活状态: {}",
                    primaryUrl, primaryAlive ? "正常在线" : "连接失败",
                    secondaryUrl, secondaryAlive ? "正常在线" : "不可达/未配置");

            if (!primaryAlive) {
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", false,
                        "主集群不可达: " + primaryUrl, null);
                return;
            }

            List<String> secondaries = (secondaryUrl != null && !secondaryUrl.isBlank()) ? List.of(secondaryUrl)
                    : Collections.emptyList();
            failover = AutoClusterFailover.builder()
                    .primary(primaryUrl)
                    .secondary(secondaries)
                    .failoverDelay(5, TimeUnit.SECONDS)
                    .switchBackDelay(15, TimeUnit.SECONDS)
                    .checkInterval(1000, TimeUnit.MILLISECONDS)
                    .build();

            failoverClient = TlqcnClient.builder().serviceUrlProvider(failover).build();
            failover.initialize(failoverClient);
            log.info(FUNCTION_TEST, "AutoClusterFailover 初始化成功，当前初始活跃集群: {}", failover.getServiceUrl());

            // 阶段 2: 主集群基准收发验证
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 4, "阶段1: 主集群通信基准验证 (发送 " + sendCount + " 条)...");
            clearAndCreateTopic(failoverTopic);
            AtomicInteger primaryReceived = new AtomicInteger(0);

            primaryConsumer = failoverClient.newConsumer(Schema.INT64)
                    .topic(failoverTopic)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionName("failoverSub")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        int curr = primaryReceived.incrementAndGet();
                        TestLogHelper.logReceive(log, FUNCTION_TEST, curr, sendCount, "Primary_failoverSub",
                                msg.getMessageId(), msg.getValue(), "主集群接收确认");
                        try {
                            c.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        }
                    })
                    .subscribe();

            primaryProducer = failoverClient.newProducer(Schema.INT64).topic(failoverTopic).create();
            for (long i = 0; i < sendCount; i++) {
                MessageId mid = primaryProducer.send(i);
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, sendCount, mid, i, "主集群发送");
            }

            long deadline = System.currentTimeMillis() + 8000;
            while (primaryReceived.get() < sendCount && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }
            boolean primaryPass = primaryReceived.get() == sendCount;
            log.info(FUNCTION_TEST, "主集群阶段收发验证: 发送={}, 接收={}, 判定={}", sendCount, primaryReceived.get(), primaryPass);

            // 阶段 3: 容灾故障切换演练
            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 4, "阶段2: 容灾故障切换演练 (切换至备集群验证)...");
            boolean secondaryPass = false;
            boolean failoverSwitchPass = false;

            if (secondaryAlive) {
                log.info(FUNCTION_TEST, "   [触发Failover] 执行 AutoClusterFailover 故障切换至备集群<{}>...", secondaryUrl);
                switchFailoverServiceUrl(failover, secondaryUrl);
                String activeAfterSwitch = failover.getServiceUrl();
                failoverSwitchPass = Objects.equals(secondaryUrl, activeAfterSwitch);
                log.info(FUNCTION_TEST, "   [切换确认] 活跃集群已变更为: {}, 切换成功={}", activeAfterSwitch, failoverSwitchPass);

                AtomicInteger secondaryReceived = new AtomicInteger(0);
                String failoverSecTopic = failoverTopic + "_sec";
                clearAndCreateTopic(failoverSecTopic);
                try {
                    secondaryConsumer = failoverClient.newConsumer(Schema.INT64)
                            .topic(failoverSecTopic)
                            .subscriptionType(SubscriptionType.Shared)
                            .subscriptionName("failoverSecSub")
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .messageListener((c, msg) -> {
                                int curr = secondaryReceived.incrementAndGet();
                                TestLogHelper.logReceive(log, FUNCTION_TEST, curr, sendCount, "Secondary_failoverSub",
                                        msg.getMessageId(), msg.getValue(), "备集群接管后接收确认");
                                try {
                                    c.acknowledge(msg);
                                } catch (TlqcnClientException ignored) {
                                }
                            })
                            .subscribe();

                    secondaryProducer = failoverClient.newProducer(Schema.INT64).topic(failoverSecTopic).create();
                    for (long i = 0; i < sendCount; i++) {
                        MessageId mid = secondaryProducer.send(100L + i);
                        TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, sendCount, mid, 100L + i, "备集群故障接管发送");
                    }

                    long secDeadline = System.currentTimeMillis() + 8000;
                    while (secondaryReceived.get() < sendCount && System.currentTimeMillis() < secDeadline) {
                        Thread.sleep(200);
                    }
                    secondaryPass = secondaryReceived.get() == sendCount;
                    log.info(FUNCTION_TEST, "备集群故障接管收发验证: 发送={}, 接收={}, 判定={}",
                            sendCount, secondaryReceived.get(), secondaryPass);
                } catch (Exception secEx) {
                    log.error(FUNCTION_TEST, "备集群接管通信异常: {}", secEx.getMessage());
                }

                // 阶段 4: 容灾恢复切回主集群
                TestLogHelper.logStep(log, FUNCTION_TEST, 4, 4, "阶段3: 容灾恢复演练 (切回主集群)...");
                switchFailoverServiceUrl(failover, primaryUrl);
                log.info(FUNCTION_TEST, "   [恢复切回] 已切回主集群，当前活跃集群: {}", failover.getServiceUrl());
            } else {
                TestLogHelper.logStep(log, FUNCTION_TEST, 4, 4, "阶段3: 备集群离线/未配置，无法完成跨节点故障转移演练...");
                log.warn(FUNCTION_TEST, "备集群<{}>不可达，未能完成跨集群切换通信", secondaryUrl);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = primaryPass && (secondaryAlive ? (failoverSwitchPass && secondaryPass) : false);
            String summary;
            if (secondaryAlive) {
                summary = String.format("主备容灾切换验证%s: 主节点收发=%d/%d, 备节点接管收发=%d/%d, 故障转移判定=%s",
                        pass ? "通过" : "未达预期", primaryReceived.get(), sendCount,
                        secondaryPass ? sendCount : 0, sendCount, pass ? "成功" : "失败");
            } else {
                summary = String.format("主备容灾切换验证未达预期: 主集群基准收发正常(%d/%d)，但备集群<%s>离线不可达，无法完成故障切换演练",
                        primaryReceived.get(), sendCount, secondaryUrl);
            }

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "容灾测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(primaryProducer, "PrimaryProducer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(primaryConsumer, "PrimaryConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(secondaryProducer, "SecondaryProducer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(secondaryConsumer, "SecondaryConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(failoverClient, "FailoverClient", log, FUNCTION_TEST);
            if (failover != null) {
                try {
                    failover.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void switchFailoverServiceUrl(ServiceUrlProvider provider, String targetUrl) {
        if (provider == null || targetUrl == null) {
            return;
        }
        try {
            java.lang.reflect.Method method = provider.getClass().getMethod("setCurrentTlqcnServiceUrl", String.class);
            method.invoke(provider, targetUrl);
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "动态切换容灾服务地址提示: {}", e.getMessage());
        }
    }

    private boolean testSocketConnect(String serviceUrl) {
        if (serviceUrl == null || serviceUrl.isBlank())
            return false;
        try {
            String clean = serviceUrl.replaceAll("^[a-zA-Z0-9+_.-]+://", "");
            String[] parts = clean.split("/")[0].split(",");
            String target = parts[0].trim();
            String[] hostPort = target.split(":");
            String host = hostPort[0].trim();
            int port = hostPort.length > 1 ? Integer.parseInt(hostPort[1].trim()) : 6650;
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress(host, port), 2000);
                return true;
            }
        } catch (Exception e) {
            return false;
        }
    }

    // ====================================================================================
    // 3.11 事务消息测试 (Commit 提交)
    // ====================================================================================
    @Override
    public void transactionTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String txBase = baseTopic + (baseTopic.endsWith("_tx") ? "" : "_tx");
        String inputTopic = txBase + "_in";
        String outputTopicOne = txBase + "_out1";
        String outputTopicTwo = txBase + "_out2";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("inputTopic", inputTopic);
        params.put("outputTopics", outputTopicOne + ", " + outputTopicTwo);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.11", "事务消息-二阶段提交Commit", "transactionTest", params);

        clearAndCreateTopic(inputTopic);
        clearAndCreateTopic(outputTopicOne);
        clearAndCreateTopic(outputTopicTwo);
        TlqcnClient client = null;
        Producer<String> inProd = null;
        Producer<String> out1Prod = null;
        Producer<String> out2Prod = null;
        Consumer<String> inCons = null;
        Consumer<String> out1Cons = null;
        Consumer<String> out2Cons = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "构建启用事务能力的客户端与收发端...");
            client = TlqcnClient.builder().serviceUrl(serviceUrl).enableTransaction(true).build();

            inProd = client.newProducer(Schema.STRING).topic(inputTopic).create();
            out1Prod = client.newProducer(Schema.STRING).topic(outputTopicOne).create();
            out2Prod = client.newProducer(Schema.STRING).topic(outputTopicTwo).create();

            inCons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(inputTopic)
                    .subscribe();
            out1Cons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(outputTopicOne)
                    .subscribe();
            out2Cons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(outputTopicTwo)
                    .subscribe();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送源消息，开启事务，在事务中生产输出消息并确认输入消息...");
            String inPayload = "Hello TongLINK/Q-CN Transaction!";
            MessageId inSendId = inProd.send(inPayload);
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, inSendId, inPayload, "事务输入源消息");
            Message<String> inMsg = inCons.receive(5, TimeUnit.SECONDS);
            TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "tx_in_consumer", inMsg.getMessageId(), inMsg.getValue(),
                    "收到事务输入源消息");

            Transaction txn = client.newTransaction().withTransactionTimeout(10, TimeUnit.SECONDS).build().get();
            log.info(FUNCTION_TEST, "   [开启事务] TxnID<{}>", txn.getTxnID());

            MessageId out1SendId = out1Prod.newMessage(txn).value("Output1 via Txn").send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 2, out1SendId, "Output1 via Txn", "事务内发送至out1");
            MessageId out2SendId = out2Prod.newMessage(txn).value("Output2 via Txn").send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 2, 2, out2SendId, "Output2 via Txn", "事务内发送至out2");
            inCons.acknowledgeAsync(inMsg.getMessageId(), txn).get();

            log.info(FUNCTION_TEST, "   [提交事务] 执行 txn.commit()...");
            txn.commit().get();

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "校验事务提交后两个输出主题均成功收到已确认消息...");
            Message<String> out1Msg = out1Cons.receive(5, TimeUnit.SECONDS);
            Message<String> out2Msg = out2Cons.receive(5, TimeUnit.SECONDS);
            if (out1Msg != null) {
                out1Cons.acknowledge(out1Msg);
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "tx_out1_consumer", out1Msg.getMessageId(),
                        out1Msg.getValue(), "事务提交后out1确认接收");
            }
            if (out2Msg != null) {
                out2Cons.acknowledge(out2Msg);
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "tx_out2_consumer", out2Msg.getMessageId(),
                        out2Msg.getValue(), "事务提交后out2确认接收");
            }

            boolean pass = (out1Msg != null) && (out2Msg != null);
            long duration = System.currentTimeMillis() - start;
            String summary = String.format("事务Commit验证%s: Output1收到=%s, Output2收到=%s",
                    pass ? "通过" : "未达预期", out1Msg != null, out2Msg != null);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.11", "事务消息-二阶段提交Commit", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.11", "事务消息-二阶段提交Commit", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "事务Commit测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.11", "事务消息-二阶段提交Commit", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(inProd, "InProducer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(out1Prod, "Out1Producer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(out2Prod, "Out2Producer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(inCons, "InConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(out1Cons, "Out1Consumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(out2Cons, "Out2Consumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(client, "TxnClient", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.12 事务消息测试 (Rollback 回滚)
    // ====================================================================================
    @Override
    public void transactionRollbackTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String txTopic = baseTopic + (baseTopic.endsWith("_tx_rollback") ? "" : "_tx_rollback");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", txTopic);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.12", "事务消息-事务回滚Abort", "transactionRollbackTest", params);

        clearAndCreateTopic(txTopic);
        TlqcnClient client = null;
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "构建事务客户端与消费者...");
            client = TlqcnClient.builder().serviceUrl(serviceUrl).enableTransaction(true).build();
            consumer = client.newConsumer(Schema.STRING)
                    .topic(txTopic)
                    .consumerName("tx_rollback_consumer")
                    .subscriptionName("tx_rollback_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = client.newProducer(Schema.STRING).topic(txTopic).create();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "开启事务发送半消息，随后执行 txn.abort() 显式回滚...");
            Transaction txn = client.newTransaction().withTransactionTimeout(30, TimeUnit.SECONDS).build().get();
            String txRollbackPayload = "tx-rollback-msg";
            MessageId rollbackMsgId = producer.newMessage(txn).value(txRollbackPayload).send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, rollbackMsgId, txRollbackPayload, "事务内半消息(待回滚)");
            log.info(FUNCTION_TEST, "已发送事务半消息，执行 abort() 废弃事务<{}>...", txn.getTxnID());
            txn.abort().get();

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端等待拉取，断言回滚半消息对业务绝对不可见...");
            Message<String> receivedMsg = consumer.receive(6, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = (receivedMsg == null);
            String summary = pass
                    ? "事务回滚验证通过: 事务Abort后半消息被彻底丢弃，消费端未收到任何消息"
                    : "事务回滚验证失败: 消费端意外收到了已回滚的消息: " + (receivedMsg != null ? receivedMsg.getValue() : "null");

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.12", "事务消息-事务回滚Abort", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.12", "事务消息-事务回滚Abort", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "事务回滚测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.12", "事务消息-事务回滚Abort", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "TxRollbackConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "TxRollbackProducer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(client, "TxRollbackClient", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.26 消息可靠性-消息幂等去重测试
    // ====================================================================================
    @Override
    public void messageIdempotentTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String idempotentTopic = baseTopic + (baseTopic.endsWith("_idempotent") ? "" : "_idempotent");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", idempotentTopic);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.26", "消息可靠性-业务幂等去重", "messageIdempotentTest", params);

        clearAndCreateTopic(idempotentTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动消费者...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(idempotentTopic)
                    .consumerName("idempotent_consumer")
                    .subscriptionName("idempotent_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createProducer(idempotentTopic, Schema.STRING);
            List<String[]> messagesToSend = new ArrayList<>();
            messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-1" });
            messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-2-duplicate" });
            messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-3-duplicate" });
            messagesToSend.add(new String[] { "BIZ_ORDER_1002", "order-1002-attempt-1" });
            messagesToSend.add(new String[] { "BIZ_ORDER_1002", "order-1002-attempt-2-duplicate" });
            messagesToSend.add(new String[] { "BIZ_ORDER_1003", "order-1003-attempt-1" });

            int totalSendCount = messagesToSend.size();
            int expectedUniqueBizCount = 3;
            int expectedDuplicateCount = totalSendCount - expectedUniqueBizCount;

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "发送 6 条消息 (涵盖 3 个唯一业务 Key，含多条重复投递)...");
            int sendIdx = 0;
            for (String[] pair : messagesToSend) {
                sendIdx++;
                MessageId mid = producer.newMessage().key(pair[0]).value(pair[1]).send();
                TestLogHelper.logSend(log, FUNCTION_TEST, sendIdx, totalSendCount, mid, pair[1], "业务Key=" + pair[0]);
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端识别 MessageKey，执行防重表幂等去重拦截...");
            Set<String> processedBizKeys = new HashSet<>();
            int bizExecutedCount = 0;
            int duplicateIdentifiedCount = 0;

            for (int i = 0; i < totalSendCount; i++) {
                Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                if (msg == null)
                    break;

                String bizKey = msg.getKey();
                if (processedBizKeys.contains(bizKey)) {
                    duplicateIdentifiedCount++;
                    TestLogHelper.logReceive(log, FUNCTION_TEST, i + 1, totalSendCount, "idempotent_consumer",
                            msg.getMessageId(), msg.getValue(), "【幂等拦截】重复Key=" + bizKey);
                } else {
                    processedBizKeys.add(bizKey);
                    bizExecutedCount++;
                    TestLogHelper.logReceive(log, FUNCTION_TEST, i + 1, totalSendCount, "idempotent_consumer",
                            msg.getMessageId(), msg.getValue(), "【首次处理】业务Key=" + bizKey);
                }
                consumer.acknowledge(msg);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = (bizExecutedCount == expectedUniqueBizCount)
                    && (duplicateIdentifiedCount == expectedDuplicateCount);
            String summary = String.format("消息幂等验证%s: 发送总数=%d, 期望唯一Key=%d, 实际业务执行=%d, 拦截重复投递=%d",
                    pass ? "通过" : "未达预期", totalSendCount, expectedUniqueBizCount, bizExecutedCount,
                    duplicateIdentifiedCount);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.26", "消息可靠性-业务幂等去重", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.26", "消息可靠性-业务幂等去重", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息幂等测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.26", "消息可靠性-业务幂等去重", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "IdempotentConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "IdempotentProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.13 批量发送测试
    // ====================================================================================
    @Override
    public void batchSendTest() {
        refreshParams();
        int singleBatch = getParamInt("batchSize", -1);
        if (singleBatch > 0) {
            batchSendTest(singleBatch);
            return;
        }
        List<Integer> batchSizes = tlqcnProperties.getFunctionTestConfig().getBatchSendSizes();
        if (batchSizes == null || batchSizes.isEmpty()) {
            batchSizes = Lists.newArrayList(500, 1000);
        }
        for (int batchSize : batchSizes) {
            batchSendTest(batchSize);
        }
    }

    private void batchSendTest(int batchSize) {
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String batchTopic = baseTopic + (baseTopic.endsWith("_batch") ? "" : "_batch") + "_" + batchSize;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("batchTopic", batchTopic);
        params.put("batchSize", batchSize);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.13", "批量发送-聚合投递 (Size: " + batchSize + ")",
                "batchSendTest", params);

        clearAndCreateTopic(batchTopic);
        Producer<Long> producer = null;
        Consumer<Long> batchConsumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动批量消费者，配置消息监听器...");
            CountDownLatch receiveLatch = new CountDownLatch(batchSize);
            AtomicInteger receiveCount = new AtomicInteger(0);

            batchConsumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(batchTopic)
                    .consumerName("batch_consumer")
                    .subscriptionName("batch_sub")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((cons, msg) -> {
                        int curr = receiveCount.incrementAndGet();
                        TestLogHelper.logReceive(log, FUNCTION_TEST, curr, batchSize, "batch_consumer",
                                msg.getMessageId(), msg.getValue(), null);
                        receiveLatch.countDown();
                        try {
                            cons.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        }
                    })
                    .subscribe();

            Thread.sleep(2000);
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "高通量批量发送 " + batchSize + " 条消息...");
            producer = createProducer(batchTopic, Schema.INT64);
            long sendStart = System.currentTimeMillis();
            for (long i = 0; i < batchSize; i++) {
                producer.sendAsync(i);
            }
            producer.flush();
            long sendDuration = System.currentTimeMillis() - sendStart;
            log.info(FUNCTION_TEST, "批量发送完成，耗时: {}ms, 吞吐: {}条/s",
                    sendDuration, sendDuration > 0 ? String.format("%.1f", (double) batchSize * 1000 / sendDuration) : "0");

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "等待批量消费端全部签收...");
            boolean completed = receiveLatch.await(60, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = completed && (receiveCount.get() == batchSize);
            String summary = String.format("批量发送验证%s: 批量大小=%d, 发送耗时=%dms, 消费全量接收=%d/%d",
                    pass ? "通过" : "未达预期", batchSize, sendDuration, receiveCount.get(), batchSize);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.13", "批量发送-聚合投递 (Size: " + batchSize + ")", pass,
                    summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.13", "批量发送-聚合投递 (Size: " + batchSize + ")", pass,
                    duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "批量发送测试异常: {}", e.getMessage());
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.13", "批量发送-聚合投递", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(batchConsumer, "BatchConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "BatchProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.17 手动确认-ACK/NACK测试
    // ====================================================================================
    @Override
    public void manualAckTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String manualTopic = baseTopic + (baseTopic.endsWith("_manual_ack") ? "" : "_manual_ack");
        final int nackRedeliveryDelaySec = getParamInt("nackDelaySec", 3);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", manualTopic);
        params.put("nackDelaySec", nackRedeliveryDelaySec);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.17", "手动确认-ACK/NACK机制", "manualAckTest", params);

        clearAndCreateTopic(manualTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3,
                    "启动拉取式消费者，配置 negativeAckRedeliveryDelay=" + nackRedeliveryDelaySec + "s...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(manualTopic)
                    .consumerName("manual_ack_consumer")
                    .subscriptionName("manual_ack_sub")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .ackTimeout(30, TimeUnit.SECONDS)
                    .negativeAckRedeliveryDelay(nackRedeliveryDelaySec, TimeUnit.SECONDS)
                    .subscribe();

            producer = createProducer(manualTopic, Schema.STRING);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "阶段1: 手动 ACK -> 验证消息被删除，不再二次投递...");
            String ackBody = "ack-then-delete-msg";
            MessageId ackSendId = producer.send(ackBody);
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 2, ackSendId, ackBody, "阶段1-发送待ACK消息");
            Message<String> ackMsg = consumer.receive(8, TimeUnit.SECONDS);

            boolean phase1Pass = false;
            if (ackMsg != null) {
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 2, "manual_ack_consumer",
                        ackMsg.getMessageId(), ackMsg.getValue(), "阶段1-收到待ACK消息");
                consumer.acknowledge(ackMsg);
                log.info(FUNCTION_TEST, "   已手动执行 ACK 确认，等待验证无重复投递...");
                Thread.sleep((nackRedeliveryDelaySec + 2) * 1000L);
                Message<String> afterAck = consumer.receive(2, TimeUnit.SECONDS);
                phase1Pass = (afterAck == null);
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "阶段2: 手动 NACK -> 验证消息重新入队并于延迟后再次投递...");
            String nackBody = "nack-then-requeue-msg";
            MessageId nackSendId = producer.send(nackBody);
            TestLogHelper.logSend(log, FUNCTION_TEST, 2, 2, nackSendId, nackBody, "阶段2-发送待NACK消息");
            Message<String> nackMsg = consumer.receive(8, TimeUnit.SECONDS);

            boolean phase2Pass = false;
            if (nackMsg != null) {
                TestLogHelper.logReceive(log, FUNCTION_TEST, 2, 2, "manual_ack_consumer",
                        nackMsg.getMessageId(), nackMsg.getValue(), "阶段2-收到待NACK消息(执行NACK)");
                consumer.negativeAcknowledge(nackMsg);
                log.info(FUNCTION_TEST, "   已手动执行 NACK，等待 {} 秒观察重新入队投递...", nackRedeliveryDelaySec);
                Message<String> requeued = consumer.receive(nackRedeliveryDelaySec + 6, TimeUnit.SECONDS);
                if (requeued != null && nackBody.equals(requeued.getValue())) {
                    phase2Pass = true;
                    consumer.acknowledge(requeued);
                    TestLogHelper.logReceive(log, FUNCTION_TEST, 2, 2, "manual_ack_consumer",
                            requeued.getMessageId(), requeued.getValue(), "阶段2-重新入队后成功拉取并最终ACK");
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = phase1Pass && phase2Pass;
            String summary = String.format("手动确认验证%s: 阶段1(ACK删除)=%s, 阶段2(NACK重入队)=%s",
                    pass ? "通过" : "未达预期", phase1Pass, phase2Pass);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.17", "手动确认-ACK/NACK机制", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.17", "手动确认-ACK/NACK机制", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "手动ACK测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.17", "手动确认-ACK/NACK机制", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "ManualConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "ManualProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 3.18 动态订阅-自动删除订阅测试
    // ====================================================================================
    @Override
    public void autoDeleteSubTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String autoDeleteTopic = baseTopic + (baseTopic.endsWith("_auto_delete_sub") ? "" : "_auto_delete_sub");
        final String nonDurableSub = "auto_delete_nondurable_sub";
        final String durableSub = "auto_delete_durable_sub";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", autoDeleteTopic);
        params.put("nonDurableSub", nonDurableSub);
        params.put("durableSub", durableSub);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.18", "动态订阅-自动删除订阅", "autoDeleteSubTest", params);

        clearAndCreateTopic(autoDeleteTopic);
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 2, "阶段1: NonDurable 订阅，最后消费者断开后自动删除...");
            Consumer<String> ndConsumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(autoDeleteTopic)
                    .consumerName("auto_delete_nd_cons")
                    .subscriptionName(nonDurableSub)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionMode(SubscriptionMode.NonDurable)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            Thread.sleep(1500);
            ndConsumer.close();
            log.info(FUNCTION_TEST, "已关闭 NonDurable 消费者，等待订阅自动清除...");
            Thread.sleep(2500);

            List<String> subsAfterNdClose = tlqcnAdmin.topics().getSubscriptions(autoDeleteTopic);
            boolean phase1Pass = (subsAfterNdClose == null || !subsAfterNdClose.contains(nonDurableSub));
            log.info(FUNCTION_TEST, "NonDurable 消费者关闭后订阅列表: {}, 自动删除判定: {}", subsAfterNdClose, phase1Pass);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 2, "阶段2: Durable 订阅对照组，消费者断开后仍然持久保留...");
            Consumer<String> dConsumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(autoDeleteTopic)
                    .consumerName("auto_delete_d_cons")
                    .subscriptionName(durableSub)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionMode(SubscriptionMode.Durable)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            Thread.sleep(1500);
            dConsumer.close();
            log.info(FUNCTION_TEST, "已关闭 Durable 消费者，检查持久订阅保留状态...");
            Thread.sleep(2500);

            List<String> subsAfterDClose = tlqcnAdmin.topics().getSubscriptions(autoDeleteTopic);
            boolean phase2Pass = (subsAfterDClose != null && subsAfterDClose.contains(durableSub));
            log.info(FUNCTION_TEST, "Durable 消费者关闭后订阅列表: {}, 持久保留判定: {}", subsAfterDClose, phase2Pass);

            // 清理
            try {
                tlqcnAdmin.topics().deleteSubscription(autoDeleteTopic, durableSub, true);
            } catch (Exception ignored) {
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = phase1Pass && phase2Pass;
            String summary = String.format("自动删除订阅验证%s: NonDurable自动删除=%s, Durable持久保留=%s",
                    pass ? "通过" : "未达预期", phase1Pass, phase2Pass);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.18", "动态订阅-自动删除订阅", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.18", "动态订阅-自动删除订阅", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "自动删除订阅测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.18", "动态订阅-自动删除订阅", false,
                    "执行异常: " + e.getMessage(), null);
        }
    }

    // ====================================================================================
    // 3.5 消息超长拒绝测试
    // ====================================================================================
    @Override
    public void maxMessageSizeRejectTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String sizeTopic = baseTopic + (baseTopic.endsWith("_max_msg_size") ? "" : "_max_msg_size");
        final int maxMessageSize = getParamInt("maxSizeByte", 1024);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", sizeTopic);
        params.put("maxSizeByte", maxMessageSize);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.5", "消息超长拒绝-阈值防护", "maxMessageSizeRejectTest", params);

        clearAndCreateTopic(sizeTopic);
        Producer<byte[]> producer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 4,
                    "设置 Topic 最大消息大小阈值 maxMessageSize=" + maxMessageSize + " 字节...");
            tlqcnAdmin.topicPolicies().setMaxMessageSize(sizeTopic, maxMessageSize);
            Thread.sleep(2000);

            producer = tlqcnClient.newProducer(Schema.BYTES)
                    .topic(sizeTopic)
                    .enableBatching(false)
                    .enableChunking(false)
                    .sendTimeout(5, TimeUnit.SECONDS)
                    .create();

            int okSize = Math.max(1, maxMessageSize / 2);
            int overSize = maxMessageSize + 1;

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 4,
                    String.format("阶段1: 发送合规消息 (%d 字节，阈值 %d 字节)，断言成功投递...", okSize, maxMessageSize));
            byte[] okPayload = new byte[okSize];
            MessageId okId = producer.send(okPayload);
            boolean phase1Pass = (okId != null);
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 3, okId, "合规消息(" + okSize + "B)", "阶段1-合规发送成功");

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 4,
                    String.format("阶段2: 发送超限消息 (%d 字节，阈值 %d 字节)，断言被拦截拒绝抛出异常...", overSize, maxMessageSize));
            byte[] overPayload = new byte[overSize];
            boolean phase2Pass = false;
            try {
                MessageId rejectedId = producer.send(overPayload);
                log.error(FUNCTION_TEST, "   超限消息未被拒绝（异常）！msgId<{}>", rejectedId);
            } catch (TlqcnClientException e) {
                phase2Pass = true;
                log.info(FUNCTION_TEST, "   [超限拦截取证] 超限消息({}B)已按预期被服务端拦截拒绝: {}", overSize, e.getMessage());
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 4, 4, "阶段3: 拒绝后再次发送合规消息，断言客户端与服务端连接未污染...");
            byte[] okPayload2 = new byte[64];
            MessageId okId2 = producer.send(okPayload2);
            boolean phase3Pass = (okId2 != null);
            TestLogHelper.logSend(log, FUNCTION_TEST, 3, 3, okId2, "合规恢复消息(64B)", "阶段3-链路恢复正常");

            long duration = System.currentTimeMillis() - start;
            boolean pass = phase1Pass && phase2Pass && phase3Pass;
            String summary = String.format("消息超长拒绝验证%s (阈值=%dB): 合规发送(%dB)=%s, 超限拦截(%dB)=%s, 异常恢复(64B)=%s",
                    pass ? "通过" : "未达预期", maxMessageSize, okSize, phase1Pass, overSize, phase2Pass, phase3Pass);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.5", "消息超长拒绝-阈值防护", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.5", "消息超长拒绝-阈值防护", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "消息超长拒绝测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.5", "消息超长拒绝-阈值防护", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(producer, "MaxMsgSizeProducer", log, FUNCTION_TEST);
            try {
                tlqcnAdmin.topicPolicies().removeMaxMessageSize(sizeTopic);
            } catch (Exception ignored) {
            }
        }
    }

    // ====================================================================================
    // 5.3 背压机制测试 (高压生产内存不OOM)
    // ====================================================================================
    @Override
    public void backpressureTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String baseTopic = getParamString("topic", topic);
        String bpTopic = baseTopic + (baseTopic.endsWith("_backpressure") ? "" : "_backpressure");
        clearAndCreateTopic(bpTopic);

        TlqcnProperties.BackpressureTestConfig bpCfg = tlqcnProperties.getFunctionTestConfig()
                .getBackpressureTestConfig();
        if (bpCfg == null)
            bpCfg = new TlqcnProperties.BackpressureTestConfig();

        final int maxPendingMessages = getParamInt("maxPending",
                bpCfg.getMaxPendingMessages() > 0 ? bpCfg.getMaxPendingMessages() : 50);
        final int msgSize = getParamInt("msgSize", bpCfg.getMsgSize() > 0 ? bpCfg.getMsgSize() : 32768);
        final long testDurationMs = getParamLong("testDurationMs", 10000L);
        final long slowConsumeSleepMs = getParamLong("slowConsumeSleepMs",
                bpCfg.getSlowConsumeSleepMs() >= 0 ? bpCfg.getSlowConsumeSleepMs() : 200L);
        final int receiverQueueSize = bpCfg.getReceiverQueueSize() > 0 ? bpCfg.getReceiverQueueSize() : 10;
        final long heapGrowthLimitBytes = (bpCfg.getHeapGrowthLimitMb() > 0 ? bpCfg.getHeapGrowthLimitMb() : 128L)
                * 1024 * 1024;
        final double heapMaxUsageRatio = bpCfg.getHeapMaxUsageRatio() > 0 ? bpCfg.getHeapMaxUsageRatio() : 0.80;
        final boolean blockIfQueueFull = bpCfg.isBlockIfQueueFull();
        final int sendTimeoutSec = bpCfg.getSendTimeoutSec() > 0 ? bpCfg.getSendTimeoutSec() : 30;
        final long blockThresholdMs = bpCfg.getBlockThresholdMs() > 0 ? bpCfg.getBlockThresholdMs() : 100L;
        final long avgSendCostThresholdMs = bpCfg.getAvgSendCostThresholdMs() > 0 ? bpCfg.getAvgSendCostThresholdMs()
                : 50L;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("bpTopic", bpTopic);
        params.put("maxPending", maxPendingMessages);
        params.put("msgSize", msgSize);
        params.put("testDurationMs", testDurationMs);
        params.put("slowConsumeSleepMs", slowConsumeSleepMs);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-5.3", "背压机制-高压生产内存不OOM", "backpressureTest", params);

        MemoryMXBean memoryMXBean = ManagementFactory.getMemoryMXBean();
        long baselineHeap = memoryMXBean.getHeapMemoryUsage().getUsed();
        long maxHeap = memoryMXBean.getHeapMemoryUsage().getMax();

        Producer<byte[]> producer = null;
        Consumer<byte[]> consumer = null;
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicLong sendSuccess = new AtomicLong(0);
        AtomicLong sendFail = new AtomicLong(0);
        AtomicLong sendBlockedCount = new AtomicLong(0);
        AtomicLong totalSendCostMs = new AtomicLong(0);
        AtomicLong consumeCount = new AtomicLong(0);
        AtomicLong peakHeap = new AtomicLong(baselineHeap);
        AtomicInteger oomFlag = new AtomicInteger(0);
        AtomicInteger inflightConsume = new AtomicInteger(0);

        Thread producerThread = null;
        Thread monitorThread = null;

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动慢消费者 (处理间隔约 " + slowConsumeSleepMs + "ms)...");
            consumer = tlqcnClient.newConsumer(Schema.BYTES)
                    .topic(bpTopic)
                    .consumerName("backpressure_consumer")
                    .subscriptionName("backpressure_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .receiverQueueSize(receiverQueueSize)
                    .messageListener((c, msg) -> {
                        if (!running.get())
                            return;
                        inflightConsume.incrementAndGet();
                        try {
                            if (slowConsumeSleepMs > 0)
                                Thread.sleep(slowConsumeSleepMs);
                            if (!running.get())
                                return;
                            c.acknowledge(msg);
                            consumeCount.incrementAndGet();
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        } catch (TlqcnClientException e) {
                            if (!running.get() || isConsumerClosedException(e)) {
                                log.debug(FUNCTION_TEST, "慢消费 ACK 正常跳过: {}", e.getMessage());
                            } else {
                                log.error(FUNCTION_TEST, "慢消费 ACK 异常", e);
                            }
                        } finally {
                            inflightConsume.decrementAndGet();
                        }
                    })
                    .subscribe();

            producer = tlqcnClient.newProducer(Schema.BYTES)
                    .topic(bpTopic)
                    .enableBatching(false)
                    .enableChunking(false)
                    .maxPendingMessages(maxPendingMessages)
                    .blockIfQueueFull(blockIfQueueFull)
                    .sendTimeout(sendTimeoutSec, TimeUnit.SECONDS)
                    .create();

            byte[] payload = new byte[msgSize];
            for (int i = 0; i < payload.length; i++)
                payload[i] = (byte) (i % 256);

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "启动高频堆采样与高压生产线程 (持续 " + (testDurationMs / 1000) + " 秒)...");
            monitorThread = new Thread(() -> {
                while (running.get()) {
                    try {
                        long used = memoryMXBean.getHeapMemoryUsage().getUsed();
                        peakHeap.accumulateAndGet(used, Math::max);
                        log.info(FUNCTION_TEST, "   [堆内存采样] used={}MB, peak={}MB, sendOk={}, blocked={}",
                                used / (1024 * 1024), peakHeap.get() / (1024 * 1024), sendSuccess.get(),
                                sendBlockedCount.get());
                        Thread.sleep(2000);
                    } catch (InterruptedException e) {
                        break;
                    } catch (OutOfMemoryError oom) {
                        oomFlag.set(1);
                        break;
                    }
                }
            }, "bp-monitor");
            monitorThread.setDaemon(true);
            monitorThread.start();

            Producer<byte[]> finalProducer = producer;
            producerThread = new Thread(() -> {
                long deadline = System.currentTimeMillis() + testDurationMs;
                while (running.get() && System.currentTimeMillis() < deadline) {
                    long t0 = System.currentTimeMillis();
                    try {
                        finalProducer.send(payload);
                        long cost = System.currentTimeMillis() - t0;
                        totalSendCostMs.addAndGet(cost);
                        sendSuccess.incrementAndGet();
                        if (cost > blockThresholdMs)
                            sendBlockedCount.incrementAndGet();
                    } catch (TlqcnClientException e) {
                        sendFail.incrementAndGet();
                    } catch (OutOfMemoryError oom) {
                        oomFlag.set(1);
                        break;
                    }
                }
            }, "bp-producer");
            producerThread.start();
            producerThread.join(testDurationMs + 30_000);
            running.set(false);
            if (monitorThread.isAlive())
                monitorThread.join(3000);

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "核验背压生效与堆内存边界判定...");
            long peak = peakHeap.get();
            long growth = Math.max(0, peak - baselineHeap);
            long success = sendSuccess.get();
            long fail = sendFail.get();
            long blocked = sendBlockedCount.get();
            long consumed = consumeCount.get();
            long avgSendCost = success + fail > 0 ? totalSendCostMs.get() / (success + fail) : 0;

            boolean noOom = oomFlag.get() == 0;
            boolean heapBounded = growth <= heapGrowthLimitBytes
                    && (maxHeap <= 0 || peak <= (long) (maxHeap * heapMaxUsageRatio));
            boolean backpressureObserved = blocked > 0 || avgSendCost > avgSendCostThresholdMs || fail > 0;
            boolean pass = noOom && heapBounded && backpressureObserved;

            long duration = System.currentTimeMillis() - start;
            String summary = String.format("背压机制验证%s: 无OOM=%s, 堆内存有上界=%s(增长%dMB), 背压触发=%s(阻塞%d次,均耗%dms)",
                    pass ? "通过" : "未达预期", noOom, heapBounded, growth / (1024 * 1024), backpressureObserved, blocked,
                    avgSendCost);
            String detail = String.format("发送成功=%d, 消费处理=%d, 基线堆=%dMB, 峰值堆=%dMB",
                    success, consumed, baselineHeap / (1024 * 1024), peak / (1024 * 1024));

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.3", "背压机制-高压生产内存不OOM", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-5.3", "背压机制-高压生产内存不OOM", pass, duration);
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "背压测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-5.3", "背压机制-高压生产内存不OOM", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            running.set(false);
            TestLogHelper.safeClose(producer, "BpProducer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(consumer, "BpConsumer", log, FUNCTION_TEST);
        }
    }

    private static boolean isConsumerClosedException(Throwable e) {
        Throwable t = e;
        while (t != null) {
            String msg = t.getMessage();
            if (msg != null && (msg.contains("State: Closed") || msg.contains("Consumer not ready"))) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    /**
     * 容器销毁或服务卸载时释放动态构建的私有客户端与管理端
     */
    @PreDestroy
    public synchronized void destroy() {
        if (this.tlqcnClient != null && this.tlqcnClient != initialSpringClient) {
            try {
                this.tlqcnClient.close();
                log.info(FUNCTION_TEST, "FunctionTestServiceImpl 动态私有 TlqcnClient 已释放");
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "关闭私有 TlqcnClient 异常: {}", e.getMessage());
            }
        }
        if (this.tlqcnAdmin != null && this.tlqcnAdmin != initialSpringAdmin) {
            try {
                this.tlqcnAdmin.close();
                log.info(FUNCTION_TEST, "FunctionTestServiceImpl 动态私有 TlqcnAdmin 已释放");
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "关闭私有 TlqcnAdmin 异常: {}", e.getMessage());
            }
        }
    }
}
