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
 * 回溯与顺序：消息回溯、顺序消费、分区顺序、顺序重试。
 */
@Component
public class SeekAndOrderCases extends FunctionTestSupport {
    @Autowired
    public SeekAndOrderCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 5.8 & 8.5 消息回溯测试
    // ====================================================================================
    @TestCase(key = "messageSeekTest", name = "消息回溯消费测试", category = CaseCategory.FUNCTION, poc = "POC 5.8 & 8.5",
            desc = "通过 Admin API 重置游标 Cursor / 位点，回溯消费历史消息", switchKey = "enabled-message-seek-test", paramsProvider = "seekParams",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "seekIndex", value = "1") })
    public void messageSeekTest(CaseParams p) {
        prepare(p);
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
    // 2.1 全局顺序消息测试
    // ====================================================================================
    @TestCase(key = "messageOrderTest", name = "全局顺序消息测试", category = CaseCategory.FUNCTION, poc = "POC 2.1",
            desc = "非分区单队列 Exclusive 订阅，1~10000 序号严格保序", switchKey = "enabled-message-order-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true) })
    public void messageOrderTest(CaseParams p) {
        prepare(p);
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
    @TestCase(key = "partitionOrderTest", name = "分区顺序消息测试", category = CaseCategory.FUNCTION, poc = "POC 2.2",
            desc = "多 Key 发往分区 Topic，Key_Shared 消费同 Key 保序、不同 Key 并发", switchKey = "enabled-partition-order-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "partitionNum", cfg = "tlqcn.function-test-config.topic-partition-num"),
        @Param(key = "msgPerKey", value = "10") })
    public void partitionOrderTest(CaseParams p) {
        prepare(p);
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
                if (key == null || key.isBlank()) {
                    key = "default";
                }
                String val = msg.getValue();
                int seq = -1;
                if (val != null && val.contains("-seq-")) {
                    try {
                        seq = Integer.parseInt(val.substring(val.lastIndexOf("-") + 1));
                    } catch (Exception ignored) {
                    }
                }

                countMap.put(key, countMap.getOrDefault(key, 0) + 1);
                TestLogHelper.logReceive(log, FUNCTION_TEST, i + 1, totalMsg, "partition_order_consumer",
                        msg.getMessageId(), val, "key=" + key + ", seq=" + seq);
                if (seq >= 0 && lastSeqMap.containsKey(key) && seq <= lastSeqMap.get(key)) {
                    orderViolated = true;
                    log.error(FUNCTION_TEST, "分区顺序破坏: key<{}> 出现逆序/重序 (当前seq={}, 前一seq={})", key, seq,
                            lastSeqMap.get(key));
                }
                if (seq >= 0) {
                    lastSeqMap.put(key, seq);
                }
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
    @TestCase(key = "orderMessageRetryTest", name = "顺序消息重试测试", category = CaseCategory.FUNCTION, poc = "POC 2.3",
            desc = "顺序消费模拟中间某条失败重试，重试完成后顺序严格不乱", switchKey = "enabled-order-message-retry-test", timeoutSec = 120, paramsProvider = "orderRetryParams",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "failSeq", value = "3") })
    public void orderMessageRetryTest(CaseParams p) {
        prepare(p);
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
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "启动 Exclusive 独占单通道消费者...");
            // 注意：不能设 receiverQueueSize(0)，否则客户端禁止 receive(timeout)（InvalidConfigurationException）
            consumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(orderRetryTopic)
                    .consumerName("order_retry_consumer")
                    .subscriptionName("order_retry_sub")
                    .subscriptionType(SubscriptionType.Exclusive)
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

    public Map<String, Object> seekParams() {
        return Map.of("seekIndex", Math.max(1, fcMsgNum() / 2));
    }

    public Map<String, Object> orderRetryParams() {
        return Map.of("msgNum", Math.max(fcMsgNum(), 5));
    }
}
