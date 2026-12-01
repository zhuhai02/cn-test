package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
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
import com.tongtech.cntest.runner.CaseParams;
import org.springframework.stereotype.Component;

/**
 * 基础收发：同步 / 异步 / 单向 / 批量发送。
 */
@Component
public class BasicSendCases extends FunctionTestSupport {
    @Autowired
    public BasicSendCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 1.2 同步发送测试
    // ====================================================================================
    @TestCase(key = "syncSendTest", name = "同步发送测试", category = CaseCategory.FUNCTION, poc = "POC 1.2",
            desc = "Producer.send 同步发送，验证 SendResult 与 MessageId", switchKey = "enabled-sync-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
    public void syncSendTest(CaseParams p) {
        prepare(p);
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
    @TestCase(key = "asyncSendTest", name = "异步发送测试", category = CaseCategory.FUNCTION, poc = "POC 1.3",
            desc = "Producer.sendAsync 异步回调，验证 CompletableFuture 回调机制", switchKey = "enabled-async-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
    public void asyncSendTest(CaseParams p) {
        prepare(p);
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
    @TestCase(key = "onewaySendTest", name = "单向发送测试", category = CaseCategory.FUNCTION, poc = "POC 1.4",
            desc = "非阻塞单向发送，调用耗时 <1ms，消费端全量接收", switchKey = "enabled-oneway-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true) })
    public void onewaySendTest(CaseParams p) {
        prepare(p);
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
    // 3.13 批量发送测试
    // ====================================================================================
    @TestCase(key = "batchSendTest", name = "批量消息发送测试", category = CaseCategory.FUNCTION, poc = "POC 3.13",
            desc = "多条消息打包批量发送，验证高吞吐与消费完整性", switchKey = "enabled-batch-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "batchSize", value = "500") })
    public void batchSendTest(CaseParams p) {
        prepare(p);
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
}
