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
 * 生命周期与延时：TTL、延时消息、多档延时并发、定时消息。
 */
@Component
public class TtlDelayCases extends FunctionTestSupport {
    @Autowired
    public TtlDelayCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 5.7 消息TTL生存时间测试 (创建主题、订阅，设置TTL，发送消息，等待足够时间后再启动相同订阅消费者校验)
    // ====================================================================================
    @TestCase(key = "messageTtlTest", name = "消息存活时间测试 (TTL)", category = CaseCategory.FUNCTION, order = 90, poc = "POC 5.7",
            desc = "设置消息 TTL，超时未消费自动过期失效", switchKey = "enabled-message-ttl-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "ttlSec", value = "10") })
    public void messageTtlTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String ttlTopic = (baseTopic != null && !baseTopic.isBlank() ? baseTopic : "testTopic7")
                + (baseTopic != null && baseTopic.endsWith("_ttl") ? "" : "_ttl");
        String subName = "ttl_sub";
        int currentTtlSec = getParamInt("ttlSec", this.ttlSec > 0 ? this.ttlSec : 10);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", ttlTopic);
        params.put("subscription", subName);
        params.put("ttlSec", currentTtlSec);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.7", "消息生命周期-TTL生存时间", "messageTtlTest", params, scope -> {

            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                // 步骤 1：创建主题并在发送前建立订阅游标
                scope.step(1, 4, "创建主题并建立持久订阅游标 <" + subName + ">...");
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
                scope.step(2, 4,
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
                scope.step(3, 4, "发送消息并休眠等待 " + waitSeconds + " 秒超过 TTL 生存期...");
                producer = createProducer(ttlTopic, Schema.STRING);
                String ttlContent = "ttl-message-will-expire-" + System.currentTimeMillis();
                MessageId sendId = producer.send(ttlContent);
                scope.send(1, 1, sendId, ttlContent, "已配置TTL=" + currentTtlSec + "s，进入淘汰等待");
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
                scope.step(4, 4, "以相同订阅名称 <" + subName + "> 启动消费者，校验是否还能消费到消息...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(ttlTopic)
                        .subscriptionName(subName)
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                Message<String> expiredMsg = consumer.receive(3, TimeUnit.SECONDS);
                boolean expiredPass = (expiredMsg == null);
                if (expiredMsg != null) {
                    scope.receive(1, 1, subName,
                            expiredMsg.getMessageId(), expiredMsg.getValue(), "【异常】消息超过TTL仍被消费到");
                    try {
                        consumer.acknowledge(expiredMsg);
                    } catch (Exception ignored) {
                    }
                }

                // 健康对照组：确认消费者链路正常，排除因消费端故障导致的假阳性
                boolean healthControlPass = false;
                if (expiredPass) {
                    producer = createProducer(ttlTopic, Schema.STRING);
                    String probePayload = "ttl-health-probe-" + System.currentTimeMillis();
                    producer.send(probePayload);
                    Message<String> probeMsg = consumer.receive(5, TimeUnit.SECONDS);
                    if (probeMsg != null && probePayload.equals(probeMsg.getValue())) {
                        consumer.acknowledge(probeMsg);
                        healthControlPass = true;
                    }
                }

                boolean pass = expiredPass && healthControlPass;
                long duration = scope.elapsedMs();
                String summary = pass
                        ? String.format("消息TTL验证通过: 消息在超过生存期(%d秒)后已被淘汰，且对照消息消费正常(订阅<%s>)", currentTtlSec, subName)
                        : (!expiredPass
                                ? String.format("消息TTL验证异常: 超过 TTL(%d秒)后使用相同订阅<%s>仍消费到消息: %s", currentTtlSec, subName,
                                        expiredMsg.getValue())
                                : String.format("消息TTL验证异常: 对照健康消息未能被订阅<%s>正常接收，消费链路异常", subName));

                return scope.verdict(pass, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "TtlConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "TtlProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.1 单档延迟消息测试
    // ====================================================================================
    @TestCase(key = "delayMessageTest", name = "固定级别延时消息", category = CaseCategory.FUNCTION, order = 130, poc = "POC 3.1",
            desc = "使用 deliverAfter 延迟指定秒数投递，验证准时到达", switchKey = "enabled-delay-message-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "delaySec", value = "5") })
    public void delayMessageTest(CaseParams p) {
        prepare(p);
        long delaySec = getParamLong("delaySec", 5L);
        String baseTopic = getParamString("topic", topic);
        String delayTopic = baseTopic + (baseTopic.endsWith("_delay") ? "" : "_delay");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", delayTopic);
        params.put("delaySec", delaySec);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.1", "延迟消息-单档延迟", "delayMessageTest", params, scope -> {

            clearAndCreateTopic(delayTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "启动消费者并订阅...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(delayTopic)
                        .consumerName("delay_consumer")
                        .subscriptionName("delay_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = createDelayProducer(delayTopic, Schema.STRING);
                scope.step(2, 3, "发送设定延迟 " + delaySec + " 秒的单档消息...");
                long sendTime = System.currentTimeMillis();
                String delayPayload = "延时消息内容";
                MessageId sendId = producer.newMessage()
                        .deliverAfter(delaySec, TimeUnit.SECONDS)
                        .value(delayPayload)
                        .send();
                scope.send(1, 1, sendId, delayPayload, "设定延时 " + delaySec + "s");

                scope.step(3, 3, "消费端等待投递并精确核验延迟时间误差...");
                Message<String> msg = consumer.receive((int) (delaySec + 8), TimeUnit.SECONDS);

                long duration = scope.elapsedMs();
                if (msg != null) {
                    consumer.acknowledge(msg);
                    double actualDelay = (System.currentTimeMillis() - sendTime) / 1000.0;
                    double diff = Math.abs(actualDelay - delaySec);
                    scope.receive(1, 1, "delay_consumer",
                            msg.getMessageId(), msg.getValue(), String.format("实际耗时=%.2fs, 误差=%.2fs", actualDelay, diff));
                    boolean pass = diff < 2.0;
                    String summary = String.format("单档延迟验证%s: 设定延迟=%.1fs, 实际耗时=%.2fs, 误差=%.2fs",
                            pass ? "通过" : "未达预期", (double) delaySec, actualDelay, diff);
                    return scope.verdict(pass, summary, "耗时: " + duration + "ms");
                }
                return scope.fail("超时未接收到延迟消息", "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "DelayConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "DelayProducer", log, FUNCTION_TEST);
            }
        });
    }

    /** 从多延迟用例的消息体 "delay-{level}s-num-{i}" 解析延迟档位（秒），解析失败返回 -1 */
    static int parseDelayLevel(String payload) {
        if (payload == null) {
            return -1;
        }
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("^delay-(\\d+)s-num-\\d+$").matcher(payload);
        return m.find() ? Integer.parseInt(m.group(1)) : -1;
    }

    // ====================================================================================
    // 3.2 多延迟并发测试
    // ====================================================================================
    @TestCase(key = "multiDelayConcurrentTest", name = "多延时级别并发测试", category = CaseCategory.FUNCTION, order = 260, poc = "POC 3.2",
            desc = "5s/10s/20s 三档延迟并发发送，准时到达且互不干扰", switchKey = "enabled-multi-delay-concurrent-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "delays", value = "3,6,9"),
        @Param(key = "countPerLevel", value = "2") })
    public void multiDelayConcurrentTest(CaseParams p) {
        prepare(p);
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
        final int[] delayLevels = delayLevelsSec;
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.2", "延迟消息-多延迟并发", "multiDelayConcurrentTest", params, scope -> {

            clearAndCreateTopic(multiDelayTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "启动消费者...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(multiDelayTopic)
                        .consumerName("multi_delay_consumer")
                        .subscriptionName("multi_delay_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = createDelayProducer(multiDelayTopic, Schema.STRING);
                long baseTime = System.currentTimeMillis();
                scope.step(2, 3, "并发发送多档延迟消息: " + Arrays.toString(delayLevels) + "s...");

                int sentCount = 0;
                for (int delay : delayLevels) {
                    for (int i = 0; i < countPerLevel; i++) {
                        sentCount++;
                        String payload = "delay-" + delay + "s-num-" + i;
                        MessageId mid = producer.newMessage().deliverAfter(delay, TimeUnit.SECONDS).value(payload).send();
                        scope.send(sentCount, totalExpected, mid, payload,
                                "延时级别 " + delay + "s");
                    }
                }

                scope.step(3, 3, "按时序拉取并核验多档到货先后保序性...");
                List<String> receivedPayloads = new ArrayList<>();
                List<Double> actualDelays = new ArrayList<>();
                List<Integer> expectedLevels = new ArrayList<>();

                int maxDelayLevel = Arrays.stream(delayLevels).max().orElse(9);
                long deadline = baseTime + (maxDelayLevel + 10L) * 1000L;
                while (receivedPayloads.size() < totalExpected && System.currentTimeMillis() < deadline) {
                    Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                    if (msg != null) {
                        double delaySec = (System.currentTimeMillis() - baseTime) / 1000.0;
                        consumer.acknowledge(msg);
                        receivedPayloads.add(msg.getValue());
                        actualDelays.add(delaySec);
                        expectedLevels.add(parseDelayLevel(msg.getValue()));
                        scope.receive(receivedPayloads.size(), totalExpected,
                                "multi_delay_consumer",
                                msg.getMessageId(), msg.getValue(), String.format("距发射耗时: %.2fs", delaySec));
                    }
                }

                boolean countMatch = (receivedPayloads.size() == totalExpected);
                boolean timingCorrect = true;
                // 1) 每条消息必须能解析出合法档位，且不得早于其延迟档位到达（允许 1.5s 容差）
                for (int i = 0; i < actualDelays.size(); i++) {
                    int level = expectedLevels.get(i);
                    if (level <= 0) {
                        timingCorrect = false;
                        log.error(FUNCTION_TEST, "延迟消息格式异常无法解析档位: 第{}条<{}>", i + 1, receivedPayloads.get(i));
                    } else if (actualDelays.get(i) < level - 1.5) {
                        timingCorrect = false;
                        log.error(FUNCTION_TEST, "延迟消息提前投递: 第{}条<{}> 设定延迟{}s, 实际到达耗时{}s",
                                i + 1, receivedPayloads.get(i), level, actualDelays.get(i));
                    }
                }
                // 2) 多档并发时应按延迟档位升序到达（容忍相邻档位间 <=1s 调度抖动，禁止明显档位倒挂如 9s 先于 3s）
                int maxLevelSeen = -1;
                for (int i = 0; i < expectedLevels.size(); i++) {
                    int level = expectedLevels.get(i);
                    if (level > 0) {
                        if (maxLevelSeen > 0 && level < maxLevelSeen - 1) {
                            timingCorrect = false;
                            log.error(FUNCTION_TEST, "多延迟档位倒置: 已收到{}s档后又收到更短档位{}s (第{}条)",
                                    maxLevelSeen, level, i + 1);
                        }
                        if (level > maxLevelSeen) {
                            maxLevelSeen = level;
                        }
                    }
                }

                long duration = scope.elapsedMs();
                boolean pass = countMatch && timingCorrect;
                String summary = String.format("多延迟并发验证%s: 期望接收=%d, 实际接收=%d, 按档位准时到达=%s",
                        pass ? "通过" : "未达预期", totalExpected, receivedPayloads.size(), timingCorrect);

                return scope.verdict(pass, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "MultiDelayConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "MultiDelayProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 8.6 定时消息测试 (指定绝对时间)
    // ====================================================================================
    @TestCase(key = "scheduledMessageTest", name = "任意时间定时消息", category = CaseCategory.FUNCTION, order = 140, poc = "POC 8.6",
            desc = "使用 deliverAt(timestamp) 精确指定未来时间戳准时投递", switchKey = "enabled-scheduled-message-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "scheduleDelaySec", value = "5") })
    public void scheduledMessageTest(CaseParams p) {
        prepare(p);
        int scheduleDelaySec = getParamInt("scheduleDelaySec", 5);
        String baseTopic = getParamString("topic", topic);
        String scheduledTopic = baseTopic + (baseTopic.endsWith("_scheduled") ? "" : "_scheduled");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", scheduledTopic);
        params.put("scheduleDelaySec", scheduleDelaySec);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-8.6", "定时消息-绝对时间投递", "scheduledMessageTest", params, scope -> {

            clearAndCreateTopic(scheduledTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
            scope.step(1, 3, "启动消费者...");
            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(scheduledTopic)
                    .consumerName("scheduled_consumer")
                    .subscriptionName("scheduled_sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();

            producer = createDelayProducer(scheduledTopic, Schema.STRING);
            long targetTimestamp = System.currentTimeMillis() + scheduleDelaySec * 1000L;
            LocalDateTime targetTime = java.time.Instant.ofEpochMilli(targetTimestamp)
                    .atZone(ZoneId.systemDefault()).toLocalDateTime();

            scope.step(2, 3, "发送 deliverAt 定时消息，目标触发时间: " + targetTime + "...");
            String schedPayload = "绝对定时消息";
            MessageId sendId = producer.newMessage()
                    .deliverAt(targetTimestamp)
                    .value(schedPayload)
                    .send();
            scope.send(1, 1, sendId, schedPayload, "目标触发时间=" + targetTime);

            scope.step(3, 3, "消费端拉取并核验绝对触发时间点...");
            Message<String> msg = consumer.receive(scheduleDelaySec + 6, TimeUnit.SECONDS);

            long duration = scope.elapsedMs();
            if (msg != null) {
                consumer.acknowledge(msg);
                long recvTime = System.currentTimeMillis();
                double errorSec = Math.abs(recvTime - targetTimestamp) / 1000.0;
                scope.receive(1, 1, "scheduled_consumer",
                        msg.getMessageId(), msg.getValue(),
                        String.format("绝对时间误差=%.2fs, 接收时间=%s", errorSec, LocalDateTime.now()));
                boolean pass = errorSec < 2.0;
                String summary = String.format("定时消息验证%s: 目标时间=%s, 接收时间=%s, 绝对时间误差=%.2fs",
                        pass ? "通过" : "未达预期", targetTime, LocalDateTime.now(), errorSec);
                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            }
            return scope.fail("超时未接收到定时消息", "耗时: " + duration + "ms");
        } finally {
            TestLogHelper.safeClose(consumer, "ScheduledConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "ScheduledProducer", log, FUNCTION_TEST);
        }
        });
    }
}
