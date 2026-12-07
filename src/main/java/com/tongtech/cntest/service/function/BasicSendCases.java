package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.TestLogHelper;
import com.tongtech.cntest.utils.WaitHelper;
import com.tongtech.tlqcn.client.MessageCryptoGm4Consumer;
import com.tongtech.tlqcn.client.MessageCryptoGm4Producer;
import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.*;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.tlqcn.client.impl.AutoClusterFailover;
import com.tongtech.tlqcn.common.policies.data.PersistentTopicInternalStats;
import com.tongtech.tlqcn.common.policies.data.TopicStats;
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
import java.nio.charset.StandardCharsets;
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
 * 基础收发：同步 / 异步 / 单向 / 批量发送、压缩传输。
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
    @TestCase(key = "syncSendTest", name = "同步发送测试", category = CaseCategory.FUNCTION, order = 10, poc = "POC 1.2",
            desc = "Producer.send 同步发送，验证 SendResult 与 MessageId", switchKey = "enabled-sync-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
    public void syncSendTest(CaseParams p) {
        prepare(p);
        int actualMsgNum = getParamInt("msgNum", msgNum > 0 ? msgNum : 10);
        int actualConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 1);
        String baseTopic = getParamString("topic", topic);
        String syncTopic = baseTopic + (baseTopic.endsWith("_sync") ? "" : "_sync");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", syncTopic);
        params.put("msgNum", actualMsgNum);
        params.put("consumerNum", actualConsumerNum);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-1.2", "基础消息模型-同步发送", "syncSendTest", params, scope -> {

            scope.step(1, 3, "清理并创建主题，启动 " + actualConsumerNum + " 个消费者...");
            clearAndCreateTopic(syncTopic);
            Producer<Long> producer = null;
            List<Consumer<Long>> consumers = new ArrayList<>();
            AtomicInteger receivedCount = new AtomicInteger(0);
            Set<Long> receivedValues = ConcurrentHashMap.newKeySet();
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
                                if (msg.getValue() != null) {
                                    receivedValues.add(msg.getValue());
                                }
                                int curr = receivedCount.incrementAndGet();
                                scope.receive(curr, actualMsgNum,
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

                // 等待全部消费者连接就绪（替代固定 2s 等待）
                consumers.forEach(c -> WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, c, 5000));
                scope.step(2, 3, "同步发送 " + actualMsgNum + " 条消息...");
                producer = createProducer(syncTopic, Schema.INT64);
                long totalSendTime = 0;

                for (long i = 0; i < actualMsgNum; i++) {
                    long sendStartTime = System.currentTimeMillis();
                    try {
                        MessageId send = producer.send(i);
                        long sendCost = System.currentTimeMillis() - sendStartTime;
                        totalSendTime += sendCost;
                        sendSuccessCount.incrementAndGet();
                        scope.send(i + 1, actualMsgNum, send, i, "耗时 " + sendCost + "ms");
                    } catch (TlqcnClientException e) {
                        sendFailCount.incrementAndGet();
                        log.error(FUNCTION_TEST, "同步发送失败，内容<{}>: {}", i, e.getMessage());
                    }
                }

                scope.step(3, 3, "等待消费端拉取并核验消息完整性...");
                long deadline = System.currentTimeMillis() + 10_000;
                while (receivedValues.size() < actualMsgNum && System.currentTimeMillis() < deadline) {
                    Thread.sleep(200);
                }

                long duration = scope.elapsedMs();
                double avgCost = sendSuccessCount.get() > 0 ? (double) totalSendTime / sendSuccessCount.get() : 0;
                boolean pass = actualMsgNum > 0 && (sendSuccessCount.get() == actualMsgNum)
                        && (receivedValues.size() == actualMsgNum);
                String summary = String.format("同步发送验证%s: 发送成功=%d/%d, 失败=%d, 消费接收=%d/%d, 平均发送耗时=%.2fms",
                        pass ? "通过" : "未达预期", sendSuccessCount.get(), actualMsgNum, sendFailCount.get(),
                        receivedCount.get(), actualMsgNum, avgCost);
                String detail = String.format("总耗时=%dms, 消费者数=%d, 丢失消息数=%d",
                        duration, consumers.size(), Math.max(0, actualMsgNum - receivedCount.get()));

                return scope.verdict(pass, summary, detail);
            } finally {
                for (Consumer<Long> c : consumers) {
                    TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
                }
                TestLogHelper.safeClose(producer, "SyncProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 1.3 异步发送测试
    // ====================================================================================
    @TestCase(key = "asyncSendTest", name = "异步发送测试", category = CaseCategory.FUNCTION, order = 20, poc = "POC 1.3",
            desc = "Producer.sendAsync 异步回调，验证 CompletableFuture 回调机制", switchKey = "enabled-async-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
    public void asyncSendTest(CaseParams p) {
        prepare(p);
        int actualMsgNum = getParamInt("msgNum", msgNum > 0 ? msgNum : 10);
        int actualConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 1);
        String baseTopic = getParamString("topic", topic);
        String asyncTopic = baseTopic + (baseTopic.endsWith("_async") ? "" : "_async");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", asyncTopic);
        params.put("msgNum", actualMsgNum);
        params.put("consumerNum", actualConsumerNum);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-1.3", "基础消息模型-异步发送", "asyncSendTest", params, scope -> {

            scope.step(1, 3, "清理并创建主题，启动 " + actualConsumerNum + " 个消费者...");
            clearAndCreateTopic(asyncTopic);
            Producer<Long> producer = null;
            List<Consumer<Long>> consumers = new ArrayList<>();
            AtomicInteger receivedCount = new AtomicInteger(0);
            Set<Long> receivedValues = ConcurrentHashMap.newKeySet();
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
                                if (msg.getValue() != null) {
                                    receivedValues.add(msg.getValue());
                                }
                                int curr = receivedCount.incrementAndGet();
                                scope.receive(curr, actualMsgNum,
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

                // 等待全部消费者连接就绪（替代固定 2s 等待）
                consumers.forEach(c -> WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, c, 5000));
                scope.step(2, 3, "并发异步发送 " + actualMsgNum + " 条消息...");
                producer = createProducer(asyncTopic, Schema.INT64);
                CountDownLatch sendLatch = new CountDownLatch(Math.max(0, actualMsgNum));

                for (long i = 0; i < actualMsgNum; i++) {
                    long finalI = i;
                    long sendStartTime = System.currentTimeMillis();
                    producer.sendAsync(i)
                            .thenAccept(send -> {
                                long cost = System.currentTimeMillis() - sendStartTime;
                                sendSuccessCount.incrementAndGet();
                                scope.send(finalI + 1, actualMsgNum, send, finalI,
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

                scope.step(3, 3, "等待消费端拉取并核验消息完整性...");
                long deadline = System.currentTimeMillis() + 10_000;
                while (receivedValues.size() < actualMsgNum && System.currentTimeMillis() < deadline) {
                    Thread.sleep(200);
                }

                long duration = scope.elapsedMs();
                boolean pass = actualMsgNum > 0 && allSendCompleted && (sendSuccessCount.get() == actualMsgNum)
                        && (receivedValues.size() == actualMsgNum);
                String summary = String.format("异步发送验证%s: 发送成功=%d/%d, 发送失败=%d, 消费接收=%d/%d",
                        pass ? "通过" : "未达预期", sendSuccessCount.get(), actualMsgNum, sendFailCount.get(),
                        receivedCount.get(), actualMsgNum);
                String detail = String.format("总耗时=%dms, 发送完成=%s, 丢失数=%d",
                        duration, allSendCompleted, Math.max(0, actualMsgNum - receivedCount.get()));

                return scope.verdict(pass, summary, detail);
            } finally {
                for (Consumer<Long> c : consumers) {
                    TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
                }
                TestLogHelper.safeClose(producer, "AsyncProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 1.4 单向发送测试
    // ====================================================================================
    @TestCase(key = "onewaySendTest", name = "单向发送测试", category = CaseCategory.FUNCTION, order = 200, poc = "POC 1.4",
            desc = "非阻塞单向发送，调用耗时 <1ms，消费端全量接收", switchKey = "enabled-oneway-send-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true) })
    public void onewaySendTest(CaseParams p) {
        prepare(p);
        int onewayMsgCount = getParamInt("msgNum", 20);
        String onewayTopic = getParamString("topic", topic)
                + (getParamString("topic", topic).endsWith("_oneway") ? "" : "_oneway");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", onewayTopic);
        params.put("msgNum", onewayMsgCount);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-1.4", "基础消息模型-单向发送", "onewaySendTest", params, scope -> {

            clearAndCreateTopic(onewayTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "创建单向消费端并预备监听...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(onewayTopic)
                        .consumerName("oneway_consumer")
                        .subscriptionName("oneway_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = createProducer(onewayTopic, Schema.STRING);
                List<Long> sendCosts = new ArrayList<>();
                scope.step(2, 3, "开始单向(非阻塞)发送 " + onewayMsgCount + " 条消息...");

                for (int i = 0; i < onewayMsgCount; i++) {
                    String payload = "oneway-message-" + i;
                    long t0 = System.nanoTime();
                    CompletableFuture<MessageId> future = producer.sendAsync(payload);
                    long costNs = System.nanoTime() - t0;
                    double costMs = costNs / 1_000_000.0;
                    sendCosts.add(costNs);
                    int finalI = i;
                    future.thenAccept(mid -> {
                        scope.send(finalI + 1, onewayMsgCount, mid, payload,
                                String.format("发起耗时: %.3fms", costMs));
                    });
                }

                scope.step(3, 3, "消费端校验单向消息是否全量到达...");
                int receivedCount = 0;
                for (int i = 0; i < onewayMsgCount; i++) {
                    Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                    if (msg != null) {
                        receivedCount++;
                        consumer.acknowledge(msg);
                        scope.receive(receivedCount, onewayMsgCount, "oneway_consumer",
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
                boolean receivePass = onewayMsgCount > 0 && (receivedCount == onewayMsgCount);
                boolean pass = nonBlockingPass && receivePass;
                long duration = scope.elapsedMs();

                String summary = String.format("单向发送验证%s: 发送=%d, 消费接收=%d, 平均调用耗时=%.3fms",
                        pass ? "通过" : "未达预期", onewayMsgCount, receivedCount, avgCostMs);
                String detail = String.format("总耗时=%dms, 非阻塞判定=%s, 接收完整性=%s",
                        duration, nonBlockingPass, receivePass);

                return scope.verdict(pass, summary, detail);
            } finally {
                TestLogHelper.safeClose(consumer, "OnewayConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "OnewayProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.13 批量发送测试
    // ====================================================================================
    @TestCase(key = "batchSendTest", name = "批量消息发送测试", category = CaseCategory.FUNCTION, order = 210, poc = "POC 3.13",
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
        String baseTopic = getParamString("topic", topic);
        String batchTopic = baseTopic + (baseTopic.endsWith("_batch") ? "" : "_batch") + "_" + batchSize;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("batchTopic", batchTopic);
        params.put("batchSize", batchSize);
        String caseName = "批量发送-聚合投递 (Size: " + batchSize + ")";

        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.13", caseName, "batchSendTest", params, scope -> {
            clearAndCreateTopic(batchTopic);
            Producer<Long> producer = null;
            Consumer<Long> batchConsumer = null;
            try {
            scope.step(1, 3, "启动批量消费者，配置消息监听器...");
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
                        scope.receive(curr, batchSize, "batch_consumer",
                                msg.getMessageId(), msg.getValue(), null);
                        try {
                            cons.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        } finally {
                            receiveLatch.countDown();
                        }
                    })
                    .subscribe();

            // 等待消费者连接就绪（替代固定 2s 等待）
            WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, batchConsumer, 5000);
            scope.step(2, 3, "高通量批量发送 " + batchSize + " 条消息...");
            producer = createProducer(batchTopic, Schema.INT64);
            long sendStart = System.currentTimeMillis();
            for (long i = 0; i < batchSize; i++) {
                producer.sendAsync(i);
            }
            producer.flush();
            long sendDuration = System.currentTimeMillis() - sendStart;
            log.info(FUNCTION_TEST, "批量发送完成，耗时: {}ms, 吞吐: {}条/s",
                    sendDuration, sendDuration > 0 ? String.format("%.1f", (double) batchSize * 1000 / sendDuration) : "0");

            scope.step(3, 3, "等待批量消费端全部签收...");
            boolean completed = receiveLatch.await(60, TimeUnit.SECONDS);

            long duration = scope.elapsedMs();
            boolean pass = completed && (receiveCount.get() == batchSize);
            String summary = String.format("批量发送验证%s: 批量大小=%d, 发送耗时=%dms, 消费全量接收=%d/%d",
                    pass ? "通过" : "未达预期", batchSize, sendDuration, receiveCount.get(), batchSize);
            return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
            TestLogHelper.safeClose(batchConsumer, "BatchConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "BatchProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 消息压缩（压缩传输）测试
    // ====================================================================================
    @TestCase(key = "messageCompressionTest", name = "消息压缩测试", category = CaseCategory.FUNCTION, order = 50,
            desc = "开启压缩算法发送，对比不压缩时的 Broker 入站字节，并校验消费端内容逐条一致",
            switchKey = "enabled-message-compression-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", value = "20", positive = true),
        @Param(key = "msgSize", value = "4096", positive = true),
        @Param(key = "compressionType", value = "LZ4"),
        @Param(key = "minRatio", value = "2.0") })
    public void messageCompressionTest(CaseParams p) {
        prepare(p);
        int count = getParamInt("msgNum", 20);
        int size = Math.max(getParamInt("msgSize", 4096), 64);
        CompressionType type = parseCompressionType(getParamString("compressionType", "LZ4"));
        double minRatio = parseRatio(getParamString("minRatio", "2.0"));
        String baseTopic = getParamString("topic", topic);
        String plainTopic = baseTopic + "_plain";
        String zipTopic = baseTopic + "_zip";

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("plainTopic", plainTopic);
        params.put("zipTopic", zipTopic);
        params.put("msgNum", count);
        params.put("msgSize", size);
        params.put("compressionType", type.name());
        params.put("minRatio", minRatio);

        CaseTemplate.run(log, FUNCTION_TEST, "消息压缩", "消息压缩-压缩传输", "messageCompressionTest", params, scope -> {
            scope.step(1, 4, "构造 " + count + " 条可压缩消息 (每条 " + size + " 字节)...");
            List<byte[]> payloads = new ArrayList<>(count);
            long rawBytes = 0;
            for (int i = 0; i < count; i++) {
                byte[] payload = buildCompressiblePayload(i, size);
                payloads.add(payload);
                rawBytes += payload.length;
            }

            scope.step(2, 4, "基线：不压缩发送到对照主题...");
            clearAndCreateTopic(plainTopic);
            sendAll(scope, "plain", plainTopic, CompressionType.NONE, payloads);
            TopicStats plainStats = awaitTopicStats(plainTopic, count);
            long plainBytesIn = plainStats.getBytesInCounter();
            log.info(FUNCTION_TEST, "   [Broker 入站统计-不压缩] msgIn={}, bytesIn={}B, storageSize={}B, {}",
                    plainStats.getMsgInCounter(), plainBytesIn, plainStats.getStorageSize(), ledgerSizeInfo(plainTopic));

            scope.step(3, 4, "开启 " + type + " 压缩发送到压缩主题...");
            clearAndCreateTopic(zipTopic);
            sendAll(scope, "zip", zipTopic, type, payloads);
            TopicStats zipStats = awaitTopicStats(zipTopic, count);
            long zipBytesIn = zipStats.getBytesInCounter();
            log.info(FUNCTION_TEST, "   [Broker 入站统计-压缩] msgIn={}, bytesIn={}B, storageSize={}B, {}",
                    zipStats.getMsgInCounter(), zipBytesIn, zipStats.getStorageSize(), ledgerSizeInfo(zipTopic));

            scope.step(4, 4, "消费压缩主题，逐条比对解压后的内容...");
            Consumer<byte[]> consumer = null;
            AtomicInteger receivedCount = new AtomicInteger(0);
            Set<Integer> matchedIndices = ConcurrentHashMap.newKeySet();
            AtomicInteger mismatchCount = new AtomicInteger(0);
            try {
                consumer = tlqcnClient.newConsumer(Schema.BYTES)
                        .topic(zipTopic)
                        .consumerName("compression_consumer")
                        .subscriptionName("compression_sub")
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .messageListener((cons, msg) -> {
                            byte[] data = msg.getData();
                            int idx = parsePayloadIndex(data);
                            boolean same = idx >= 0 && idx < count && Arrays.equals(data, payloads.get(idx));
                            int curr = receivedCount.incrementAndGet();
                            if (same) {
                                matchedIndices.add(idx);
                            } else {
                                mismatchCount.incrementAndGet();
                            }
                            scope.receive(curr, count, cons.getConsumerName(), msg.getMessageId(),
                                    "#" + idx + (same ? " 解压一致" : " 内容不一致"), null);
                            try {
                                cons.acknowledge(msg);
                            } catch (TlqcnClientException e) {
                                log.warn(FUNCTION_TEST, "消费者确认异常: {}", e.getMessage());
                            }
                        })
                        .subscribe();
                WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, consumer, 5000);
                WaitHelper.await(() -> matchedIndices.size() >= count, 15000);

                boolean integrityPass = count > 0 && (matchedIndices.size() == count) && (mismatchCount.get() == 0);
                // 压缩生效取证：同一批消息，压缩后 Broker 入站字节应明显低于不压缩（压缩比 ≥ minRatio）
                boolean statsPass = (plainBytesIn > 0) && (zipBytesIn > 0)
                        && (plainStats.getMsgInCounter() >= count) && (zipStats.getMsgInCounter() >= count);
                double ratio = statsPass ? (double) plainBytesIn / zipBytesIn : 0;
                boolean ratioPass = statsPass && (ratio >= minRatio);
                boolean pass = integrityPass && ratioPass;

                String summary = String.format(
                        "压缩传输验证%s: 算法=%s, 消息=%d条×%dB, 内容一致=%d/%d, Broker入站 不压缩=%dB / 压缩=%dB (压缩比=%.1fx, 阈值≥%.1fx)",
                        pass ? "通过" : "未达预期", type, count, size, receivedCount.get() - mismatchCount.get(), count,
                        plainBytesIn, zipBytesIn, ratio, minRatio);
                String detail = String.format(
                        "原始消息体=%dB, 耗时=%dms, 内容完整性=%s, 压缩生效=%s, 存储占用 不压缩=%dB / 压缩=%dB",
                        rawBytes, scope.elapsedMs(), integrityPass, ratioPass,
                        plainStats.getStorageSize(), zipStats.getStorageSize());
                return scope.verdict(pass, summary, detail);
            } finally {
                TestLogHelper.safeClose(consumer, "CompressionConsumer", log, FUNCTION_TEST);
            }
        });
    }

    /** 发送一组消息；生产者除压缩算法外其它参数与基线保持一致 */
    private void sendAll(CaseTemplate.Scope scope, String tag, String topic, CompressionType type,
            List<byte[]> payloads) throws TlqcnClientException {
        Producer<byte[]> producer = null;
        try {
            producer = tlqcnClient.newProducer(Schema.BYTES)
                    .topic(topic)
                    .compressionType(type)
                    .sendTimeout(5, TimeUnit.SECONDS)
                    .create();
            int total = payloads.size();
            for (int i = 0; i < total; i++) {
                byte[] payload = payloads.get(i);
                MessageId id = producer.newMessage().value(payload).send();
                scope.send(i + 1, total, id, "#" + i + " (" + payload.length + "B)", "压缩=" + type);
            }
            producer.flush();
        } finally {
            TestLogHelper.safeClose(producer, "CompressionProducer-" + tag, log, FUNCTION_TEST);
        }
    }

    /** 读取 Broker 侧主题统计；统计有缓存与刷新延迟，等到入站条数达到预期后再取字节增量 */
    private TopicStats awaitTopicStats(String topic, long expectedMsgIn) throws Exception {
        TopicStats stats = tlqcnAdmin.topics().getStats(topic);
        long deadline = System.currentTimeMillis() + 10000;
        while (stats.getMsgInCounter() < expectedMsgIn && System.currentTimeMillis() < deadline) {
            Thread.sleep(300);
            stats = tlqcnAdmin.topics().getStats(topic);
        }
        return stats;
    }

    /** Ledger 实际占用（取证参考，不影响判定）：当前 ledger 的条目数与字节数 */
    private String ledgerSizeInfo(String topic) {
        try {
            PersistentTopicInternalStats internal = tlqcnAdmin.topics().getInternalStats(topic);
            return "ledger: entries=" + internal.getCurrentLedgerEntries() + ", size=" + internal.getCurrentLedgerSize() + "B";
        } catch (Exception e) {
            return "ledger: 不可用 (" + e.getMessage() + ")";
        }
    }

    /** 构造可压缩的消息体：前 6 字节为 "5 位序号|" 头部，其后填充重复文本，便于消费端定位原始消息并逐字节比对 */
    private static byte[] buildCompressiblePayload(int index, int size) {
        String head = String.format("%05d|", index);
        StringBuilder sb = new StringBuilder(Math.max(size, head.length()));
        sb.append(head);
        String filler = "TLQCN message compression transport verification, sequence " + index + ". ";
        while (sb.length() < size) {
            sb.append(filler);
        }
        sb.setLength(Math.max(size, head.length()));
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** 从消息体头部解析序号，格式非法时返回 -1 */
    private static int parsePayloadIndex(byte[] data) {
        int end = -1;
        for (int i = 0; i < Math.min(data.length, 8); i++) {
            if (data[i] == '|') {
                end = i;
                break;
            }
        }
        if (end <= 0) {
            return -1;
        }
        try {
            return Integer.parseInt(new String(data, 0, end, StandardCharsets.US_ASCII));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private CompressionType parseCompressionType(String name) {
        try {
            return CompressionType.valueOf(name.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            log.warn(FUNCTION_TEST, "未知压缩类型<{}>，回退为 LZ4 (可选: NONE, LZ4, ZLIB, ZSTD, SNAPPY)", name);
            return CompressionType.LZ4;
        }
    }

    /** 压缩比阈值：解析失败取 2.0，非正数按 1.0（任意降低即可）处理 */
    private static double parseRatio(String value) {
        double ratio;
        try {
            ratio = Double.parseDouble(value.trim());
        } catch (NumberFormatException e) {
            ratio = 2.0;
        }
        return ratio > 0 ? ratio : 1.0;
    }
}
