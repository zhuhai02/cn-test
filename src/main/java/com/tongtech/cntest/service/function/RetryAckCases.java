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
 * 重试与确认：死信队列、消费重试、手动 ACK/NACK。
 */
@Component
public class RetryAckCases extends FunctionTestSupport {
    @Autowired
    public RetryAckCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 5.6 死信队列测试
    // ====================================================================================
    @TestCase(key = "deadLetterQueueTest", name = "死信队列测试 (DLQ)", category = CaseCategory.FUNCTION, order = 100, poc = "POC 5.6",
            desc = "持续消费失败达到最大重试次数后转入 %DLQ% 隔离队列", switchKey = "enabled-dead-letter-queue-test", timeoutSec = 180,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "maxRedeliveries", value = "2") })
    public void deadLetterQueueTest(CaseParams p) {
        prepare(p);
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
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.6", "死信队列-最大重试转入DLQ", "deadLetterQueueTest", params, scope -> {

            clearAndCreateTopic(dlqSourceTopic);
            clearAndCreateTopic(deadLetterTopic);
            Consumer<String> normalConsumer = null;
            Consumer<String> dlqConsumer = null;
            Producer<String> producer = null;
            AtomicInteger dlqReceivedCount = new AtomicInteger(0);
            Set<String> dlqDistinctPayloads = ConcurrentHashMap.newKeySet();

            try {
                scope.step(1, 3, "创建业务消费者 (重试上限" + maxRedeliverCount + "次) 和死信队列专属消费者...");
                normalConsumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(dlqSourceTopic)
                        .consumerName("normal_consumer")
                        .subscriptionName("normal_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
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
                            if (msg.getValue() != null) {
                                dlqDistinctPayloads.add(msg.getValue());
                            }
                            int curr = dlqReceivedCount.incrementAndGet();
                            scope.receive(curr, sendCount, "dlq_consumer",
                                    msg.getMessageId(), msg.getValue(), "死信拦截成功");
                            try {
                                c.acknowledge(msg);
                            } catch (TlqcnClientException ignored) {
                            }
                        })
                        .subscribe();

                scope.step(2, 3, "发送 " + sendCount + " 条消息，触发多次消费失败重试...");
                producer = createProducer(dlqSourceTopic, Schema.STRING);
                for (int i = 0; i < sendCount; i++) {
                    String payload = "dlq-test-msg-" + i;
                    MessageId sendId = producer.send(payload);
                    scope.send(i + 1, sendCount, sendId, payload, "准备触发重试至DLQ");
                }

                scope.step(3, 3, "等待死信队列沉降并校验条数...");
                long waitMs = Math.max(15_000L, (maxRedeliverCount + 2L) * 3_000L + sendCount * 500L);
                long deadline = System.currentTimeMillis() + waitMs;
                while (dlqDistinctPayloads.size() < sendCount && System.currentTimeMillis() < deadline) {
                    Thread.sleep(500);
                }

                long duration = scope.elapsedMs();
                boolean pass = sendCount > 0 && dlqDistinctPayloads.size() == sendCount;
                String summary = String.format("死信队列验证%s: 发送=%d, 最终转入DLQ(去重)=%d/%d (总计=%d)",
                        pass ? "通过" : "未达预期", sendCount, dlqDistinctPayloads.size(), sendCount, dlqReceivedCount.get());

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(normalConsumer, "NormalConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(dlqConsumer, "DlqConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "DlqProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 5.5 消费重试测试
    // ====================================================================================
    @TestCase(key = "consumerRetryTest", name = "消费失败重试测试", category = CaseCategory.FUNCTION, order = 70, poc = "POC 5.5",
            desc = "negativeAcknowledge 触发阶梯递增退避重试并在最终成功", switchKey = "enabled-consumer-retry-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "maxRetry", value = "3"),
        @Param(key = "nackDelaySec", value = "2") })
    public void consumerRetryTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String retryTopic = baseTopic + (baseTopic.endsWith("_consumer_retry") ? "" : "_consumer_retry");
        final int targetSuccessAttempt = getParamInt("maxRetry", 3);
        final long nackDelaySec = getParamLong("nackDelaySec", 2L);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", retryTopic);
        params.put("maxRetry", targetSuccessAttempt);
        params.put("nackDelaySec", nackDelaySec);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.5", "消费模式-消息重试", "consumerRetryTest", params, scope -> {

            clearAndCreateTopic(retryTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3,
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
                scope.send(1, 1, msgId, messageBody, "重试源消息发送");

                scope.step(2, 3,
                        String.format("模拟前 %d 次业务失败 (NACK 重投)，第 %d 次成功 ACK 签收...",
                                Math.max(1, targetSuccessAttempt - 1), targetSuccessAttempt));
                int currentAttempt = 0;
                boolean success = false;

                while (currentAttempt < targetSuccessAttempt + 2) {
                    Message<String> msg = consumer.receive((int) (nackDelaySec + 6), TimeUnit.SECONDS);
                    if (msg == null)
                        break;

                    currentAttempt++;
                    scope.receive(currentAttempt, targetSuccessAttempt, "retry_consumer",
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

                scope.step(3, 3, "确认消费成功后，验证不再收到重试消息...");
                int silenceWaitSec = (int) Math.max(3L, nackDelaySec + 2L);
                Message<String> shouldBeNull = consumer.receive(silenceWaitSec, TimeUnit.SECONDS);
                boolean retryStopped = (shouldBeNull == null);

                long duration = scope.elapsedMs();
                boolean pass = success && currentAttempt == targetSuccessAttempt && retryStopped;
                String summary = String.format("消费重试验证%s: 目标尝试=%d, 实际尝试=%d, 最终成功=%s, 重试停止=%s",
                        pass ? "通过" : "未达预期", targetSuccessAttempt, currentAttempt, success, retryStopped);

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "RetryConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "RetryProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.17 手动确认-ACK/NACK测试
    // ====================================================================================
    @TestCase(key = "manualAckTest", name = "手动确认与拒绝 (ACK/NACK)", category = CaseCategory.FUNCTION, order = 220, poc = "POC 3.17",
            desc = "单条与批量手动 ACK 删除消息，NACK 重新投递", switchKey = "enabled-manual-ack-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "nackDelaySec", value = "3") })
    public void manualAckTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String manualTopic = baseTopic + (baseTopic.endsWith("_manual_ack") ? "" : "_manual_ack");
        final int nackRedeliveryDelaySec = getParamInt("nackDelaySec", 3);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", manualTopic);
        params.put("nackDelaySec", nackRedeliveryDelaySec);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.17", "手动确认-ACK/NACK机制", "manualAckTest", params, scope -> {

            clearAndCreateTopic(manualTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3,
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

                scope.step(2, 3, "阶段1: 手动 ACK -> 验证消息被删除，不再二次投递...");
                String ackBody = "ack-then-delete-msg";
                MessageId ackSendId = producer.send(ackBody);
                scope.send(1, 2, ackSendId, ackBody, "阶段1-发送待ACK消息");
                Message<String> ackMsg = consumer.receive(8, TimeUnit.SECONDS);

                boolean phase1Pass = false;
                if (ackMsg != null) {
                    scope.receive(1, 2, "manual_ack_consumer",
                            ackMsg.getMessageId(), ackMsg.getValue(), "阶段1-收到待ACK消息");
                    consumer.acknowledge(ackMsg);
                    // 等待分组 ACK 刷送至 Broker 后关闭并重建同一订阅消费者，真正验证服务端已删除该消息（避免被 30s ackTimeout 掩盖）
                    Thread.sleep(500L);
                    TestLogHelper.safeClose(consumer, "ManualConsumer(ReconnectCheck)", log, FUNCTION_TEST);
                    consumer = tlqcnClient.newConsumer(Schema.STRING)
                            .topic(manualTopic)
                            .consumerName("manual_ack_consumer")
                            .subscriptionName("manual_ack_sub")
                            .subscriptionType(SubscriptionType.Exclusive)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .ackTimeout(30, TimeUnit.SECONDS)
                            .negativeAckRedeliveryDelay(nackRedeliveryDelaySec, TimeUnit.SECONDS)
                            .subscribe();
                    log.info(FUNCTION_TEST, "   已手动执行 ACK 并重建消费者连接，验证 Broker 不再二次投递...");
                    Message<String> afterAck = consumer.receive(3, TimeUnit.SECONDS);
                    phase1Pass = (afterAck == null);
                }

                scope.step(3, 3, "阶段2: 手动 NACK -> 验证消息重新入队并于延迟后再次投递...");
                String nackBody = "nack-then-requeue-msg";
                MessageId nackSendId = producer.send(nackBody);
                scope.send(2, 2, nackSendId, nackBody, "阶段2-发送待NACK消息");
                Message<String> nackMsg = consumer.receive(8, TimeUnit.SECONDS);

                boolean phase2Pass = false;
                if (nackMsg != null) {
                    scope.receive(2, 2, "manual_ack_consumer",
                            nackMsg.getMessageId(), nackMsg.getValue(), "阶段2-收到待NACK消息(执行NACK)");
                    consumer.negativeAcknowledge(nackMsg);
                    log.info(FUNCTION_TEST, "   已手动执行 NACK，等待 {} 秒观察重新入队投递...", nackRedeliveryDelaySec);
                    Message<String> requeued = consumer.receive(nackRedeliveryDelaySec + 6, TimeUnit.SECONDS);
                    if (requeued != null && nackBody.equals(requeued.getValue())) {
                        phase2Pass = true;
                        consumer.acknowledge(requeued);
                        scope.receive(2, 2, "manual_ack_consumer",
                                requeued.getMessageId(), requeued.getValue(), "阶段2-重新入队后成功拉取并最终ACK");
                    }
                }

                long duration = scope.elapsedMs();
                boolean pass = phase1Pass && phase2Pass;
                String summary = String.format("手动确认验证%s: 阶段1(ACK删除)=%s, 阶段2(NACK重入队)=%s",
                        pass ? "通过" : "未达预期", phase1Pass, phase2Pass);

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "ManualConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "ManualProducer", log, FUNCTION_TEST);
            }
        });
    }
}
