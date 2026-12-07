package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.CaseTemplate;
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
 * 阈值与背压：优先级队列、超大消息拒绝、消费背压。
 */
@Component
public class LimitsCases extends FunctionTestSupport {
    @Autowired
    public LimitsCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 3.20 消息优先级测试
    // ====================================================================================
    @TestCase(key = "messagePriorityTest", name = "消息优先级测试", category = CaseCategory.FUNCTION, order = 150, poc = "POC 3.20",
            desc = "高优先级消息队列优先拉取与消费验证", switchKey = "enabled-message-priority-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "priorityCount", value = "3") })
    public void messagePriorityTest(CaseParams p) {
        prepare(p);
        int totalPriority = getParamInt("priorityCount", 3);
        String baseTopic = getParamString("topic", topic);
        String priorityTopicPrefix = baseTopic + (baseTopic.endsWith("_pri") ? "" : "_pri");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("priorityCount", totalPriority);
        params.put("topicPrefix", priorityTopicPrefix);
        params.put("serviceUrl", serviceUrl);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试-多队列优先级", "messagePriorityTest", params, scope -> {
            if (totalPriority <= 0) {
                return scope.fail("priorityCount 必须大于 0，当前=" + totalPriority, null);
            }
            TlqcnProperties.Authentication auth = tlqcnProperties.getClient() != null
                    ? tlqcnProperties.getClient().getAuthentication()
                    : null;
            scope.step(1, 2, "清理并执行绝对优先级模式测试 (高优先级必须先被消费完)...");
            for (int i = 0; i < totalPriority; i++)
                clearAndCreateTopic(priorityTopicPrefix + i);
            PriorityUtil.ModeResult absRes = PriorityUtil.runMode(totalPriority, priorityTopicPrefix, serviceUrl, auth, true);

            scope.step(2, 2, "清理并执行权重轮询优先级模式测试...");
            for (int i = 0; i < totalPriority; i++)
                clearAndCreateTopic(priorityTopicPrefix + i);
            PriorityUtil.ModeResult weightRes = PriorityUtil.runMode(totalPriority, priorityTopicPrefix, serviceUrl, auth, false);

            long duration = scope.elapsedMs();
            boolean pass = absRes.pass() && weightRes.pass();
            String summary = pass
                    ? "绝对优先级与权重轮询优先级两种模式子判定均通过"
                    : String.format("优先级测试子判定未全部通过: 绝对模式=%s, 权重模式=%s", absRes.pass(), weightRes.pass());
            String detail = String.format("绝对模式(%s); 权重模式(%s); 耗时: %dms", absRes.summary(), weightRes.summary(), duration);
            return scope.verdict(pass, summary, detail);
        });
    }
    // ====================================================================================
    // 3.5 消息超长拒绝测试
    // ====================================================================================
    @TestCase(key = "maxMessageSizeRejectTest", name = "消息超长拒绝测试", category = CaseCategory.FUNCTION, order = 230, poc = "POC 3.5",
            desc = "设置 maxMessageSize，验证超大消息按策略拒绝", switchKey = "enabled-max-message-size-reject-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "maxSizeByte", value = "1024") })
    public void maxMessageSizeRejectTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String sizeTopic = baseTopic + (baseTopic.endsWith("_max_msg_size") ? "" : "_max_msg_size");
        final int maxMessageSize = getParamInt("maxSizeByte", 1024);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", sizeTopic);
        params.put("maxSizeByte", maxMessageSize);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.5", "消息超长拒绝-阈值防护", "maxMessageSizeRejectTest", params, scope -> {

            clearAndCreateTopic(sizeTopic);
            Producer<byte[]> producer = null;
            try {
            scope.step(1, 4,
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

            scope.step(2, 4,
                    String.format("阶段1: 发送合规消息 (%d 字节，阈值 %d 字节)，断言成功投递...", okSize, maxMessageSize));
            byte[] okPayload = new byte[okSize];
            MessageId okId = producer.send(okPayload);
            boolean phase1Pass = (okId != null);
            scope.send(1, 3, okId, "合规消息(" + okSize + "B)", "阶段1-合规发送成功");

            scope.step(3, 4,
                    String.format("阶段2: 发送超限消息 (%d 字节，阈值 %d 字节)，断言被拦截拒绝抛出异常...", overSize, maxMessageSize));
            byte[] overPayload = new byte[overSize];
            boolean phase2Pass = false;
            try {
                MessageId rejectedId = producer.send(overPayload);
                log.error(FUNCTION_TEST, "   超限消息未被拒绝（异常）！msgId<{}>", rejectedId);
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted() || e instanceof InterruptedException) {
                    throw e;
                }
                phase2Pass = true;
                log.info(FUNCTION_TEST, "   [超限拦截取证] 超限消息({}B)已按预期被服务端拦截拒绝: {}", overSize, e.getMessage());
            }

            scope.step(4, 4, "阶段3: 拒绝后再次发送合规消息，断言客户端与服务端连接未污染...");
            int recoverSize = Math.min(64, okSize);
            byte[] okPayload2 = new byte[recoverSize];
            MessageId okId2 = producer.send(okPayload2);
            boolean phase3Pass = (okId2 != null);
            scope.send(3, 3, okId2, "合规恢复消息(" + recoverSize + "B)", "阶段3-链路恢复正常");

            long duration = scope.elapsedMs();
            boolean pass = phase1Pass && phase2Pass && phase3Pass;
            String summary = String.format("消息超长拒绝验证%s (阈值=%dB): 合规发送(%dB)=%s, 超限拦截(%dB)=%s, 异常恢复(%dB)=%s",
                    pass ? "通过" : "未达预期", maxMessageSize, okSize, phase1Pass, overSize, phase2Pass, recoverSize, phase3Pass);

            return scope.verdict(pass, summary,
                    "耗时: " + duration + "ms");
            } finally {
            TestLogHelper.safeClose(producer, "MaxMsgSizeProducer", log, FUNCTION_TEST);
            try {
                tlqcnAdmin.topicPolicies().removeMaxMessageSize(sizeTopic);
            } catch (Exception ignored) {
            }
            }
    });
    }

    // ====================================================================================
    // 5.3 背压机制测试 (高压生产内存不OOM)
    // ====================================================================================
    @TestCase(key = "backpressureTest", name = "生产端背压限流测试", category = CaseCategory.FUNCTION, order = 280, poc = "POC 5.3",
            desc = "慢消费积压下验证 Producer 阻塞限流与堆内存防 OOM", switchKey = "enabled-backpressure-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "maxPending", cfg = "tlqcn.function-test-config.backpressure-test-config.max-pending-messages", fallback = "50", positive = true),
        @Param(key = "msgSize", cfg = "tlqcn.function-test-config.backpressure-test-config.msg-size", fallback = "32768", positive = true),
        @Param(key = "testDurationMs", cfg = "tlqcn.function-test-config.backpressure-test-config.test-duration-ms", fallback = "10000", positive = true),
        @Param(key = "slowConsumeSleepMs", cfg = "tlqcn.function-test-config.backpressure-test-config.slow-consume-sleep-ms", fallback = "200") })
    public void backpressureTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String bpTopic = baseTopic + (baseTopic.endsWith("_backpressure") ? "" : "_backpressure");

        TlqcnProperties.BackpressureTestConfig bpCfg = fc().getBackpressureTestConfig();
        if (bpCfg == null)
            bpCfg = new TlqcnProperties.BackpressureTestConfig();

        final int maxPendingMessages = getParamInt("maxPending",
                bpCfg.getMaxPendingMessages() > 0 ? bpCfg.getMaxPendingMessages() : 50);
        final int msgSize = getParamInt("msgSize", bpCfg.getMsgSize() > 0 ? bpCfg.getMsgSize() : 32768);
        final long testDurationMs = getParamLong("testDurationMs",
                bpCfg.getTestDurationMs() > 0 ? bpCfg.getTestDurationMs() : 10000L);
        final long slowConsumeSleepMs = getParamLong("slowConsumeSleepMs",
                bpCfg.getSlowConsumeSleepMs() >= 0 ? bpCfg.getSlowConsumeSleepMs() : 200L);
        final int receiverQueueSize = bpCfg.getReceiverQueueSize() > 0 ? bpCfg.getReceiverQueueSize() : 10;
        final long heapSampleIntervalMs = bpCfg.getHeapSampleIntervalMs() > 0 ? bpCfg.getHeapSampleIntervalMs() : 2000L;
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
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.3", "背压机制-高压生产内存不OOM", "backpressureTest", params, scope -> {
            clearAndCreateTopic(bpTopic);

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
            AtomicInteger maxInflight = new AtomicInteger(0);
            AtomicInteger inflightSend = new AtomicInteger(0);

            Thread producerThread = null;
            Thread monitorThread = null;

            try {
                scope.step(1, 3, "启动慢消费者 (处理间隔约 " + slowConsumeSleepMs + "ms)...");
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

                scope.step(2, 3, "启动高频堆采样与异步高压生产线程 (持续 " + (testDurationMs / 1000) + " 秒)...");
                monitorThread = new Thread(() -> {
                    while (running.get() && !Thread.currentThread().isInterrupted()) {
                        try {
                            long used = memoryMXBean.getHeapMemoryUsage().getUsed();
                            peakHeap.accumulateAndGet(used, Math::max);
                            log.info(FUNCTION_TEST, "   [堆内存采样] used={}MB, peak={}MB, sendOk={}, inflight={}, blocked={}",
                                    used / (1024 * 1024), peakHeap.get() / (1024 * 1024), sendSuccess.get(),
                                    inflightSend.get(), sendBlockedCount.get());
                            Thread.sleep(heapSampleIntervalMs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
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
                    while (running.get() && !Thread.currentThread().isInterrupted()
                            && System.currentTimeMillis() < deadline) {
                        long t0 = System.currentTimeMillis();
                        try {
                            int curInflight = inflightSend.incrementAndGet();
                            maxInflight.accumulateAndGet(curInflight, Math::max);
                            // 使用 sendAsync 才能真正打满 maxPendingMessages 并触发 blockIfQueueFull 背压阻塞
                            finalProducer.sendAsync(payload).whenComplete((mid, ex) -> {
                                inflightSend.decrementAndGet();
                                if (ex == null) {
                                    sendSuccess.incrementAndGet();
                                } else {
                                    sendFail.incrementAndGet();
                                }
                            });
                            long submitCost = System.currentTimeMillis() - t0;
                            totalSendCostMs.addAndGet(submitCost);
                            if (submitCost > blockThresholdMs || curInflight >= maxPendingMessages) {
                                sendBlockedCount.incrementAndGet();
                            }
                        } catch (OutOfMemoryError oom) {
                            inflightSend.decrementAndGet();
                            oomFlag.set(1);
                            break;
                        } catch (Exception e) {
                            inflightSend.decrementAndGet();
                            sendFail.incrementAndGet();
                        }
                    }
                    try {
                        finalProducer.flush();
                    } catch (Exception ignored) {
                    }
                }, "bp-producer");
                producerThread.setDaemon(true);
                producerThread.start();
                producerThread.join(testDurationMs + 30_000);
                running.set(false);
                if (producerThread.isAlive()) {
                    producerThread.interrupt();
                    producerThread.join(3000);
                }
                if (monitorThread.isAlive()) {
                    monitorThread.interrupt();
                    monitorThread.join(3000);
                }

                scope.step(3, 3, "核验背压生效与堆内存边界判定...");
                long peak = peakHeap.get();
                long growth = Math.max(0, peak - baselineHeap);
                long success = sendSuccess.get();
                long fail = sendFail.get();
                long blocked = sendBlockedCount.get();
                long consumed = consumeCount.get();
                long totalAttempts = success + fail;
                long avgSendCost = totalAttempts > 0 ? totalSendCostMs.get() / totalAttempts : 0;

                boolean noOom = oomFlag.get() == 0;
                boolean heapBounded = growth <= heapGrowthLimitBytes
                        && (maxHeap <= 0 || peak <= (long) (maxHeap * heapMaxUsageRatio));
                // 必须有实际成功发送，不能在 Broker 不可用/全失败时误判通过
                boolean backpressureObserved = success > 0
                        && (blocked > 0 || maxInflight.get() >= maxPendingMessages || avgSendCost > avgSendCostThresholdMs);
                boolean pass = noOom && heapBounded && backpressureObserved;

                long duration = scope.elapsedMs();
                String summary = String.format("背压机制验证%s: 无OOM=%s, 堆内存有上界=%s(增长%dMB), 背压触发=%s(阻塞/触顶%d次,峰值在途%d/%d,均耗%dms)",
                        pass ? "通过" : "未达预期", noOom, heapBounded, growth / (1024 * 1024), backpressureObserved, blocked,
                        maxInflight.get(), maxPendingMessages, avgSendCost);
                String detail = String.format("发送成功=%d, 失败=%d, 消费处理=%d, 基线堆=%dMB, 峰值堆=%dMB",
                        success, fail, consumed, baselineHeap / (1024 * 1024), peak / (1024 * 1024));

                return scope.verdict(pass, summary, detail);
            } finally {
                running.set(false);
                if (producerThread != null && producerThread.isAlive()) {
                    producerThread.interrupt();
                }
                if (monitorThread != null && monitorThread.isAlive()) {
                    monitorThread.interrupt();
                }
                TestLogHelper.safeClose(producer, "BpProducer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(consumer, "BpConsumer", log, FUNCTION_TEST);
                try {
                    tlqcnAdmin.topics().delete(bpTopic, true);
                } catch (Exception ignored) {
                }
            }
        });
    }
}
