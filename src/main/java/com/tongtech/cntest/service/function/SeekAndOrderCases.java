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
import java.time.Instant;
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
    @TestCase(key = "messageSeekTest", name = "消息回溯消费测试", category = CaseCategory.FUNCTION, order = 60, poc = "POC 5.8 & 8.5",
            desc = "通过 Admin API 按位点(MessageId)与时间戳重置游标，回溯消费历史消息", switchKey = "enabled-message-seek-test", paramsProvider = "seekParams",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "seekIndex", value = "1") })
    public void messageSeekTest(CaseParams p) {
        prepare(p);
        int seekTotal = Math.max(2, getParamInt("msgNum", 10));
        int seekIndex = getParamInt("seekIndex", 5);
        if (seekIndex < 0 || seekIndex >= seekTotal)
            seekIndex = Math.max(0, seekTotal / 2);
        int expectedAfterSeek = seekTotal - seekIndex;

        String baseTopic = getParamString("topic", topic);
        String seekTopic = baseTopic + (baseTopic.endsWith("_seek") ? "" : "_seek");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", seekTopic);
        params.put("subName", "seek_sub");
        params.put("msgNum", seekTotal);
        params.put("seekIndex", seekIndex);
        // 按时间戳回溯的目标：位点回溯目标的后一条（不超出末尾），保证两个阶段的落点可区分
        final int timeSeekIndex = Math.min(seekIndex + 1, seekTotal - 1);
        params.put("timeSeekIndex", timeSeekIndex);

        final int seekIdx = seekIndex;
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.8 & 8.5", "消息回溯-位点/时间戳回溯", "messageSeekTest", params, scope -> {
            clearAndCreateTopic(seekTopic);
            Producer<Long> producer = null;
            Consumer<Long> consumer = null;
            MessageId targetSeekId = null;
            AtomicInteger consumedBeforeSeek = new AtomicInteger(0);
            AtomicInteger consumedAfterSeek = new AtomicInteger(0);
            AtomicInteger consumedAfterTimeSeek = new AtomicInteger(0);
            // 阶段标记: 0=首次消费, 1=按位点回溯后, 2=按时间戳回溯后
            AtomicInteger seekPhase = new AtomicInteger(0);
            List<Long> afterSeekValues = new CopyOnWriteArrayList<>();
            List<Long> afterTimeSeekValues = new CopyOnWriteArrayList<>();
            // 首次消费时采集每条消息的发布时间戳（取自消息元数据 publish_time），作为按时间回溯的落点依据
            long[] publishTimes = new long[seekTotal];

            try {
            scope.step(1, 4, "创建消费者并发送 " + seekTotal + " 条顺序消息...");
            final int finalSeekTotal = seekTotal;
            final int finalExpectedAfterSeek = expectedAfterSeek;
            final int finalTimeSeekExpected = seekTotal - timeSeekIndex;
            consumer = tlqcnClient.newConsumer(Schema.INT64)
                    .topic(seekTopic)
                    .consumerName("seek_consumer")
                    .subscriptionName("seek_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        int phase = seekPhase.get();
                        if (phase == 0) {
                            long value = msg.getValue();
                            if (value >= 0 && value < publishTimes.length) {
                                publishTimes[(int) value] = msg.getPublishTime();
                            }
                            int curr = consumedBeforeSeek.incrementAndGet();
                            scope.receive(curr, finalSeekTotal, "首次消费",
                                    msg.getMessageId(), msg.getValue(), "publishTime=" + msg.getPublishTime());
                        } else if (phase == 1) {
                            int curr = consumedAfterSeek.incrementAndGet();
                            afterSeekValues.add(msg.getValue());
                            scope.receive(curr, finalExpectedAfterSeek, "位点回溯重投消费",
                                    msg.getMessageId(), msg.getValue(), "回溯位点序号=" + msg.getValue());
                        } else {
                            int curr = consumedAfterTimeSeek.incrementAndGet();
                            afterTimeSeekValues.add(msg.getValue());
                            scope.receive(curr, finalTimeSeekExpected, "时间戳回溯重投消费",
                                    msg.getMessageId(), msg.getValue(), "回溯位点序号=" + msg.getValue());
                        }
                        try {
                            c.acknowledge(msg);
                        } catch (TlqcnClientException ignored) {
                        }
                    })
                    .subscribe();

            // 显式关闭 batching：每条消息独占一个 entry，按时间戳回溯才能精确落到目标消息（批消息以整个 entry 为回溯粒度）
            producer = createDelayProducer(seekTopic, Schema.INT64);
            for (long i = 0; i < seekTotal; i++) {
                if (i == timeSeekIndex && i > 0) {
                    // 拉开目标消息与前一条的时间戳间隔，保证"首个 publishTime >= 目标时间戳"的落点唯一
                    Thread.sleep(30);
                }
                MessageId send = producer.send(i);
                scope.send(i + 1, seekTotal, send, i,
                        (i == seekIdx ? "【位点回溯目标】" : "") + (i == timeSeekIndex ? "【时间戳回溯目标】" : ""));
                if (i == seekIdx) {
                    targetSeekId = send;
                }
            }
            log.info(FUNCTION_TEST, "{}条消息发送完成，目标回溯位点 MessageId<{}> (第{}条, 内容={})",
                    seekTotal, targetSeekId, seekIdx, seekIdx);

            scope.step(2, 4, "等待首次消费完毕...");
            // 等到首批消息全部消费或超时（替代固定 3s 等待）
            WaitHelper.await(() -> consumedBeforeSeek.get() >= seekTotal, 8000);
            log.info(FUNCTION_TEST, "回溯前消费统计: 已消费 {} 条", consumedBeforeSeek.get());

            scope.step(3, 4, "按位点回溯：resetCursor 重置游标至目标 MessageId...");
            if (targetSeekId == null) {
                return scope.fail("未能采集到目标回溯位点 MessageId (seekIndex=" + seekIdx + ")", null);
            }
            // 回溯前先结算：客户端的确认是分组延迟发送的（毫秒级一批），必须等首批消息的 ACK 全部送达 Broker 后再回溯。
            // 若回溯先于迟到的 ACK 被处理，迟到 ACK 会把已回溯出来的消息再次标记为已确认，导致重投不完整（实测漏投最后一条或全部不重投）
            Thread.sleep(500);
            seekPhase.set(1);
            tlqcnAdmin.topics().resetCursor(seekTopic, "seek_sub", targetSeekId);
            log.info(FUNCTION_TEST, "游标成功重置至 MessageId<{}>", targetSeekId);
            // 回溯点之后共有 seekTotal - seekIdx 条待重投，等到收满或超时（替代固定 3s 等待）
            int pendingAfterSeek = seekTotal - seekIdx;
            WaitHelper.await(() -> afterSeekValues.size() >= pendingAfterSeek, 8000);

            Long firstAfterSeekVal = afterSeekValues.isEmpty() ? null : afterSeekValues.get(0);
            boolean valueMatches = (firstAfterSeekVal != null
                    && (firstAfterSeekVal == (long) seekIdx || firstAfterSeekVal == (long) seekIdx + 1));
            boolean seqMonotonic = isStrictlyIncreasing(afterSeekValues);
            // 从实际回溯首条开始的后续消息必须全部重投：不多不少
            boolean seekComplete = firstAfterSeekVal != null
                    && (afterSeekValues.size() == seekTotal - firstAfterSeekVal);
            log.info(FUNCTION_TEST, "   [位点回溯核验] 目标基准位点值: {}, 回溯首条实际值: {}, 实际接收序列: {}, 严格单调保序: {}, 后续消息完整重投: {}",
                    seekIdx, firstAfterSeekVal, afterSeekValues, seqMonotonic, seekComplete);

            scope.step(4, 4, "按时间戳回溯：resetCursor 重置游标到第 " + timeSeekIndex + " 条消息的发布时间...");
            // publish_time 由生产端写入消息元数据，回溯落点以它为准，不受测试机与 Broker 时钟偏差影响
            long targetTimestamp = publishTimes[timeSeekIndex];
            if (targetTimestamp <= 0) {
                return scope.fail("首次消费未能采集到目标消息发布时间戳 (timeSeekIndex=" + timeSeekIndex + ")", null);
            }
            Thread.sleep(500); // 同上：等上一阶段重投消息的 ACK 刷出并处理完毕，避免串入本阶段统计
            seekPhase.set(2);
            tlqcnAdmin.topics().resetCursor(seekTopic, "seek_sub", targetTimestamp);
            log.info(FUNCTION_TEST, "游标成功重置到时间戳 {} ({})", targetTimestamp,
                    LocalDateTime.ofInstant(Instant.ofEpochMilli(targetTimestamp), ZoneId.systemDefault()));
            WaitHelper.await(() -> afterTimeSeekValues.size() >= finalTimeSeekExpected, 8000);

            Long firstAfterTimeSeekVal = afterTimeSeekValues.isEmpty() ? null : afterTimeSeekValues.get(0);
            boolean tsValueMatches = (firstAfterTimeSeekVal != null
                    && (firstAfterTimeSeekVal == (long) timeSeekIndex
                            || firstAfterTimeSeekVal == (long) timeSeekIndex + 1));
            boolean tsMonotonic = isStrictlyIncreasing(afterTimeSeekValues);
            // 从实际回溯首条开始的后续消息必须全部重投：不多（无更早消息混入）不少（无遗漏）
            boolean tsComplete = firstAfterTimeSeekVal != null
                    && (afterTimeSeekValues.size() == seekTotal - firstAfterTimeSeekVal);
            log.info(FUNCTION_TEST,
                    "   [时间戳回溯核验] 目标时间戳: {} (第{}条消息的发布时间), 回溯首条实际值: {}, 实际接收序列: {}, 严格单调保序: {}, 后续消息完整重投: {}",
                    targetTimestamp, timeSeekIndex, firstAfterTimeSeekVal, afterTimeSeekValues, tsMonotonic, tsComplete);

            boolean countPass = consumedBeforeSeek.get() >= seekTotal && seekComplete;
            boolean seekByPositionPass = valueMatches && seqMonotonic && seekComplete;
            boolean seekByTimePass = tsValueMatches && tsMonotonic && tsComplete;
            boolean pass = countPass && seekByPositionPass && seekByTimePass;
            long duration = scope.elapsedMs();
            String summary = String.format(
                    "消息回溯验证%s: 重置前消费=%d | 按位点回溯: 重投=%d, 首条位点值=%s(期望=%d), 保序=%s, 完整重投=%s | 按时间戳回溯: 重投=%d, 首条位点值=%s(期望=%d), 保序=%s, 完整重投=%s",
                    pass ? "通过" : "未达预期", consumedBeforeSeek.get(),
                    consumedAfterSeek.get(), firstAfterSeekVal, seekIdx, seqMonotonic, seekComplete,
                    consumedAfterTimeSeek.get(), firstAfterTimeSeekVal, timeSeekIndex, tsMonotonic, tsComplete);

            return scope.verdict(pass, summary,
                    "耗时: " + duration + "ms, 时间回溯目标=" + timeSeekIndex + "号消息 publishTime=" + targetTimestamp);
            } finally {
            TestLogHelper.safeClose(consumer, "SeekConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "SeekProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 2.1 全局顺序消息测试
    // ====================================================================================
    @TestCase(key = "messageOrderTest", name = "全局顺序消息测试", category = CaseCategory.FUNCTION, order = 110, poc = "POC 2.1",
            desc = "非分区单队列 Exclusive 订阅，1~10000 序号严格保序", switchKey = "enabled-message-order-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true) })
    public void messageOrderTest(CaseParams p) {
        prepare(p);
        int totalMsg = getParamInt("msgNum", 10);
        String baseTopic = getParamString("topic", topic);
        String orderTopic = baseTopic + (baseTopic.endsWith("_order") ? "" : "_order");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", orderTopic);
        params.put("msgNum", totalMsg);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-2.1", "顺序消息-全局严格保序", "messageOrderTest", params, scope -> {

            clearAndCreateTopic(orderTopic);
            Producer<Long> producer = null;
            Consumer<Long> consumer = null;
            try {
                scope.step(1, 3, "严格单队列顺序发送 0.." + (totalMsg - 1) + " 递增消息...");
                producer = createProducer(orderTopic, Schema.INT64);
                for (long i = 0; i < totalMsg; i++) {
                    MessageId mid = producer.send(i);
                    scope.send(i + 1, totalMsg, mid, i, "全局顺序提交");
                }

                scope.step(2, 3, "启动 Exclusive 独占单消费者拉取顺序消息...");
                consumer = tlqcnClient.newConsumer(Schema.INT64)
                        .topic(orderTopic)
                        .consumerName("order_consumer")
                        .subscriptionName("order_sub")
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                scope.step(3, 3, "逐条接收并验证顺序递增严格单调性...");
                List<Long> receivedList = new ArrayList<>();
                for (int i = 0; i < totalMsg; i++) {
                    Message<Long> msg = consumer.receive(5, TimeUnit.SECONDS);
                    if (msg == null) {
                        break;
                    }
                    receivedList.add(msg.getValue());
                    consumer.acknowledge(msg);
                    scope.receive(i + 1, totalMsg, "order_consumer",
                            msg.getMessageId(), msg.getValue(), "顺序单调校验");
                }

                boolean orderPreserved = (receivedList.size() == totalMsg);
                for (int i = 0; i < receivedList.size(); i++) {
                    if (receivedList.get(i) != (long) i) {
                        orderPreserved = false;
                        break;
                    }
                }

                long duration = scope.elapsedMs();
                String summary = String.format("全局顺序验证%s: 发送=%d, 消费=%d, 接收列表=%s",
                        orderPreserved ? "通过" : "未达预期", totalMsg, receivedList.size(), receivedList);

                return scope.verdict(orderPreserved, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "OrderConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "OrderProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 2.2 分区顺序消息测试
    // ====================================================================================
    @TestCase(key = "partitionOrderTest", name = "分区顺序消息测试", category = CaseCategory.FUNCTION, order = 120, poc = "POC 2.2",
            desc = "多 Key 发往分区 Topic，Key_Shared 消费同 Key 保序、不同 Key 并发", switchKey = "enabled-partition-order-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "partitionNum", cfg = "tlqcn.function-test-config.topic-partition-num"),
        @Param(key = "msgPerKey", value = "10") })
    public void partitionOrderTest(CaseParams p) {
        prepare(p);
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
        CaseTemplate.run(log, FUNCTION_TEST, "POC-2.2", "顺序消息-分区保序", "partitionOrderTest", params, scope -> {

            clearAndCreatePartitionedTopic(partTopic, partitions);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "启动 Key_Shared 订阅模式消费者...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(partTopic)
                        .consumerName("partition_order_consumer")
                        .subscriptionName("partition_order_sub")
                        .subscriptionType(SubscriptionType.Key_Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = createProducer(partTopic, Schema.STRING);
                scope.step(2, 3, "交替生产多 Key 递增消息 (总条数: " + totalMsg + ")...");
                int sentTotal = 0;
                for (int seq = 0; seq < msgPerKey; seq++) {
                    for (String key : keys) {
                        sentTotal++;
                        String val = key + "-seq-" + seq;
                        MessageId mid = producer.newMessage().key(key).value(val).send();
                        scope.send(sentTotal, totalMsg, mid, val,
                                "key=" + key + ", seq=" + seq);
                    }
                }

                scope.step(3, 3, "核验同 Key 内部严格顺序单调性与跨 Key 无序性...");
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
                    scope.receive(i + 1, totalMsg, "partition_order_consumer",
                            msg.getMessageId(), val, "key=" + key + ", seq=" + seq);
                    if (seq < 0) {
                        orderViolated = true;
                        log.error(FUNCTION_TEST, "分区消息体格式异常无法解析 seq: key<{}>, val<{}>", key, val);
                    } else if (lastSeqMap.containsKey(key) && seq <= lastSeqMap.get(key)) {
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

                long duration = scope.elapsedMs();
                boolean pass = !orderViolated && allCountMatch;
                String summary = String.format("分区保序验证%s: 总发送=%d, 分区统计=%s, 同Key保序性=%s",
                        pass ? "通过" : "未达预期", totalMsg, countMap, !orderViolated);

                return scope.verdict(pass, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "PartConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "PartProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 2.3 顺序消息失败重试保序测试
    // ====================================================================================
    @TestCase(key = "orderMessageRetryTest", name = "顺序消息重试测试", category = CaseCategory.FUNCTION, order = 250, poc = "POC 2.3",
            desc = "顺序消费模拟中间某条失败重试，重试完成后顺序严格不乱", switchKey = "enabled-order-message-retry-test", timeoutSec = 120, paramsProvider = "orderRetryParams",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "failSeq", value = "3") })
    public void orderMessageRetryTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String orderRetryTopic = baseTopic + (baseTopic.endsWith("_order_retry") ? "" : "_order_retry");
        int totalMsg = Math.max(2, getParamInt("msgNum", 10));
        long rawFailSeq = getParamLong("failSeq", 3L);
        final long failSeq = (rawFailSeq >= 0 && rawFailSeq < totalMsg) ? rawFailSeq : Math.max(0, totalMsg / 2);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", orderRetryTopic);
        params.put("msgNum", totalMsg);
        params.put("failSeq", failSeq);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-2.3", "顺序消息-失败重试保序", "orderMessageRetryTest", params, scope -> {

            clearAndCreateTopic(orderRetryTopic);
            Producer<Long> producer = null;
            Consumer<Long> consumer = null;
            try {
                scope.step(1, 3, "启动 Exclusive 独占单通道消费者...");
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
                scope.step(2, 3, "发送 0 到 " + (totalMsg - 1) + " 递增消息...");
                for (long i = 0; i < totalMsg; i++) {
                    MessageId mid = producer.send(i);
                    scope.send(i + 1, totalMsg, mid, i, "顺序重试基准序列");
                }

                scope.step(3, 3, "模拟序号 " + failSeq + " 消费失败并重投，校验重试后整体顺序未破...");
                List<Long> successfullyProcessedList = new ArrayList<>();
                AtomicBoolean simulatedFailDone = new AtomicBoolean(false);

                long deadline = System.currentTimeMillis() + 30_000;
                while (successfullyProcessedList.size() < totalMsg && System.currentTimeMillis() < deadline) {
                    Message<Long> msg = consumer.receive(5, TimeUnit.SECONDS);
                    if (msg == null)
                        continue;

                    Long seq = msg.getValue();
                    if (seq == failSeq && !simulatedFailDone.get()) {
                        log.warn(FUNCTION_TEST, "   [模拟失败] 命中序号<{}>, msgId<{}>，等待前置分组ACK刷出后触发 redeliverUnacknowledgedMessages...",
                                seq, msg.getMessageId());
                        simulatedFailDone.set(true);
                        Thread.sleep(300);
                        consumer.redeliverUnacknowledgedMessages();
                        Thread.sleep(2000);
                    } else {
                        consumer.acknowledge(msg);
                        successfullyProcessedList.add(seq);
                        scope.receive(successfullyProcessedList.size(), totalMsg,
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

                long duration = scope.elapsedMs();
                boolean pass = orderPreserved && successfullyProcessedList.size() == totalMsg && simulatedFailDone.get();
                String summary = String.format("顺序重试保序验证%s: 期望条数=%d, 实际成功=%d, 最终成功序列=%s",
                        pass ? "通过" : "未达预期", totalMsg, successfullyProcessedList.size(), successfullyProcessedList);

                return scope.verdict(pass, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "OrderRetryConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "OrderRetryProducer", log, FUNCTION_TEST);
            }
        });
    }

    /** 序列是否严格单调递增 */
    private static boolean isStrictlyIncreasing(List<Long> values) {
        for (int i = 1; i < values.size(); i++) {
            if (values.get(i) <= values.get(i - 1)) {
                return false;
            }
        }
        return true;
    }

    public Map<String, Object> seekParams() {
        return Map.of("seekIndex", Math.max(1, fcMsgNum() / 2));
    }

    public Map<String, Object> orderRetryParams() {
        return Map.of("msgNum", Math.max(fcMsgNum(), 5));
    }
}
