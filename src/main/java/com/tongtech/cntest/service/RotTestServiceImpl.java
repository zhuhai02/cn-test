package com.tongtech.cntest.service;

import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.RotTestService;
import com.tongtech.cntest.utils.TestLogHelper;
import org.apache.rocketmq.client.consumer.DefaultMQPullConsumer;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.PullResult;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.protocol.heartbeat.MessageModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * RocketMQ 协议用例。每个用例自建 producer / consumer，用例结束后关闭，不再跨用例共享客户端；
 * 参数全部来自 {@link CaseParams}。
 */
@Service
public class RotTestServiceImpl implements RotTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    /** 空通配符（表示不过滤 tag） */
    private static final String ANY_TAG = "*";

    private static DefaultMQProducer createProducer(String url, String producerGroup) throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer(producerGroup);
        producer.setNamesrvAddr(url);
        // 用例级 producer 每次冷启动都要做一次路由查询，默认 3s 发送预算在 namesrv 响应慢时会把首条消息判为超时
        producer.setSendMsgTimeout(10_000);
        producer.start();
        log.info(PROTOCOL_TEST, "RocketMQ Producer 启动就绪, namesrvAddr={}, producerGroup={}", url, producerGroup);
        return producer;
    }

    private static void closeProducer(DefaultMQProducer producer) {
        if (producer != null) {
            try {
                producer.shutdown();
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "RocketMQ Producer 释放异常: {}", e.getMessage());
            }
        }
    }

    private static void closeConsumer(Object consumer) {
        if (consumer instanceof DefaultMQPushConsumer push) {
            try {
                push.shutdown();
            } catch (Exception ignored) {
                // 关闭阶段的异常不影响判定
            }
        } else if (consumer instanceof DefaultMQPullConsumer pull) {
            try {
                pull.shutdown();
            } catch (Exception ignored) {
                // 关闭阶段的异常不影响判定
            }
        }
    }

    /** tag 为空或 "*" 时生成本批次专属 tag，避免历史消息干扰；否则使用配置 tag */
    private static String resolveBatchTag(String tag) {
        if (tag == null || tag.isBlank() || ANY_TAG.equals(tag.trim())) {
            return "tag_" + UUID.randomUUID().toString().substring(0, 8);
        }
        return tag.trim();
    }

    private static Message buildMessage(String topic, String tag, String body) {
        return new Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
    }

    private static String bodyOf(MessageExt msg) {
        byte[] body = msg.getBody();
        return body != null ? new String(body, StandardCharsets.UTF_8) : "";
    }

    /**
     * 发送探活消息，确保 topic 路由已注册（部分实现需首条消息触发创建）。
     * 这是预热动作而非判定项：broker 短暂无响应时重试，全部失败才抛出。
     */
    private static void probeTopic(DefaultMQProducer producer, String topic) throws Exception {
        int attempts = 3;
        Exception last = null;
        for (int i = 1; i <= attempts; i++) {
            String msgStr = "创建topic，time:" + System.currentTimeMillis();
            try {
                producer.send(buildMessage(topic, "tag_create", msgStr));
                return;
            } catch (Exception e) {
                last = e;
                log.warn(PROTOCOL_TEST, "Rocketmq协议探活topic失败（第 {}/{} 次），topic：<{}>: {}", i, attempts, topic, e.toString());
                if (i < attempts) {
                    Thread.sleep(1000);
                }
            }
        }
        log.error(PROTOCOL_TEST, "Rocketmq协议探活topic最终失败，topic：<{}>", topic, last);
        throw new RuntimeException("RocketMQ 探活创建Topic失败: " + last.getMessage(), last);
    }

    private static void simpleSend(DefaultMQProducer producer, String topic, String tag, int size) throws Exception {
        for (int i = 0; i < size; i++) {
            String msgStr = "Rocketmq协议简单消息，num:" + i + ",time:" + System.currentTimeMillis();
            SendResult sendResult = producer.send(buildMessage(topic, tag, msgStr));
            TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, size, sendResult.getMsgId(), msgStr, "tag=" + tag);
        }
    }

    @Override
    @TestCase(key = "rotSyncSendTest", name = "RocketMQ 同步发送", category = CaseCategory.ROT, poc = "POC 3.2",
            desc = "原生 DefaultMQProducer 同步发送", switchKey = "enabled-sync-send-test", params = {
        @Param(key = "url", cfg = "tlqcn.rot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "producerGroup", cfg = "tlqcn.rot-test-config.producer-group") })
    public void syncSendTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        String tag = p.getString("tag", ANY_TAG);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", "syncSendTest", p.asMap());

        int successCount = 0;
        int failCount = 0;
        DefaultMQProducer producer = null;
        try {
            producer = createProducer(url, p.getString("producerGroup", "cn_test_producer_group"));
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "批量同步发送 " + msgNum + " 条消息...");
            for (int i = 0; i < msgNum; i++) {
                String msgStr = "Rocketmq协议同步发送消息，num:" + i + ",time:" + System.currentTimeMillis();
                try {
                    SendResult sendResult = producer.send(buildMessage(topic, tag, msgStr));
                    successCount++;
                    TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, sendResult.getMsgId(), msgStr,
                            "状态: " + sendResult.getSendStatus());
                } catch (Exception sendEx) {
                    failCount++;
                    log.error(PROTOCOL_TEST, "Rocketmq协议同步发送单条消息失败，num={}: {}", i, sendEx.toString());
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && successCount == msgNum;
            String summary = String.format("RocketMQ同步发送验证%s: 发送成功=%d/%d, 失败=%d",
                    pass ? "通过" : "未达预期", successCount, msgNum, failCount);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议同步发送流程异常，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", false,
                    "执行异常: " + e, null);
        } finally {
            closeProducer(producer);
        }
    }

    @Override
    @TestCase(key = "rotAsyncSendTest", name = "RocketMQ 异步发送", category = CaseCategory.ROT, poc = "POC 3.3",
            desc = "原生 DefaultMQProducer send+SendCallback 异步回调", switchKey = "enabled-async-send-test", params = {
        @Param(key = "url", cfg = "tlqcn.rot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "producerGroup", cfg = "tlqcn.rot-test-config.producer-group") })
    public void asyncSendTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        String tag = p.getString("tag", ANY_TAG);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", "asyncSendTest", p.asMap());

        DefaultMQProducer producer = null;
        try {
            producer = createProducer(url, p.getString("producerGroup", "cn_test_producer_group"));
            // 用例级 producer，关闭异步重试不会影响其他用例
            producer.setRetryTimesWhenSendAsyncFailed(0);
            final CountDownLatch countDownLatch = new CountDownLatch(msgNum);
            final AtomicInteger sendOk = new AtomicInteger(0);
            final AtomicInteger sendFail = new AtomicInteger(0);

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "异步并发发送 " + msgNum + " 条消息并等待回调...");
            for (int i = 0; i < msgNum; i++) {
                final String msgStr = "Rocketmq协议异步发送消息，num:" + i + ",time:" + System.currentTimeMillis();
                try {
                    producer.send(buildMessage(topic, tag, msgStr), new SendCallback() {
                        @Override
                        public void onSuccess(SendResult sendResult) {
                            int curr = sendOk.incrementAndGet();
                            TestLogHelper.logSend(log, PROTOCOL_TEST, curr, msgNum, sendResult.getMsgId(), msgStr, "RocketMQ异步回调成功");
                            countDownLatch.countDown();
                        }

                        @Override
                        public void onException(Throwable e) {
                            sendFail.incrementAndGet();
                            log.error(PROTOCOL_TEST, "Rocketmq协议异步发送异常: {}", e.toString());
                            countDownLatch.countDown();
                        }
                    });
                } catch (Exception e) {
                    sendFail.incrementAndGet();
                    log.error(PROTOCOL_TEST, "Rocketmq协议异步发送测试失败，topic：<{}>", topic, e);
                    countDownLatch.countDown();
                }
            }

            boolean completed = countDownLatch.await(30, TimeUnit.SECONDS);
            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && sendOk.get() == msgNum;
            String summary = String.format("RocketMQ异步发送验证%s: 成功=%d/%d, 失败=%d, 等待完成=%s",
                    pass ? "通过" : "未达预期", sendOk.get(), msgNum, sendFail.get(), completed);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议异步发送测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", false,
                    "执行异常: " + e, null);
        } finally {
            closeProducer(producer);
        }
    }

    @Override
    @TestCase(key = "rotOnewaySendTest", name = "RocketMQ 单向发送", category = CaseCategory.ROT, poc = "POC 3.4",
            desc = "原生 DefaultMQProducer sendOneway 单向快速发送", switchKey = "enabled-oneway-send-test", params = {
        @Param(key = "url", cfg = "tlqcn.rot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num", fallback = "10"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "producerGroup", cfg = "tlqcn.rot-test-config.producer-group") })
    public void onewaySendTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int onewayCount = p.getInt("msgNum", 10);
        String tag = p.getString("tag", ANY_TAG);
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("onewayCount", onewayCount);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", "onewaySendTest", params);

        DefaultMQProducer producer = null;
        try {
            producer = createProducer(url, p.getString("producerGroup", "cn_test_producer_group"));
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "执行 sendOneway 单向极速发送 " + onewayCount + " 条消息...");
            int sent = 0;
            List<Long> costs = new ArrayList<>();
            for (int i = 0; i < onewayCount; i++) {
                String msgStr = "Rocketmq协议oneway消息，num:" + i + ",time:" + System.currentTimeMillis();
                long t0 = System.nanoTime();
                producer.sendOneway(buildMessage(topic, tag, msgStr));
                long costNs = System.nanoTime() - t0;
                costs.add(costNs);
                sent++;
                TestLogHelper.logProgress(log, PROTOCOL_TEST, "RocketMQ单向发送", i + 1, onewayCount,
                        String.format("耗时: %.3f ms", costNs / 1_000_000.0));
            }
            double avgMs = costs.stream().mapToLong(Long::longValue).average().orElse(0) / 1_000_000.0;
            long duration = System.currentTimeMillis() - start;
            // 单向发送无回执：全部调用无异常即视为通过，平均耗时仅作为度量数据记录（不参与判定）
            boolean pass = onewayCount > 0 && sent == onewayCount;
            String summary = String.format("RocketMQ单向发送验证%s: 发送总数=%d/%d, 平均耗时=%.3fms",
                    pass ? "通过" : "未达预期", sent, onewayCount, avgMs);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", pass, summary,
                    "耗时: " + duration + "ms, 平均单条耗时(仅度量): " + String.format("%.3f", avgMs) + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议单向发送测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", false,
                    "执行异常: " + e, null);
        } finally {
            closeProducer(producer);
        }
    }

    @Override
    @TestCase(key = "rotConsumerPullTest", name = "RocketMQ 拉取消费", category = CaseCategory.ROT, poc = "POC 3.14",
            desc = "原生 DefaultMQPullConsumer 批量拉取消费", switchKey = "enabled-consumer-pull-test", params = {
        @Param(key = "url", cfg = "tlqcn.rot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num", fallback = "16"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "consumerGroup", cfg = "tlqcn.rot-test-config.consumer-group"),
        @Param(key = "producerGroup", cfg = "tlqcn.rot-test-config.producer-group") })
    public void consumerPullTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int pullCount = p.getInt("msgNum", 16);
        String pullTag = resolveBatchTag(p.getString("tag", ANY_TAG));
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("tag", pullTag);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", "consumerPullTest", params);

        DefaultMQProducer producer = null;
        DefaultMQPullConsumer consumer = null;
        try {
            producer = createProducer(url, p.getString("producerGroup", "cn_test_producer_group"));
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "准备测试 Topic 并初始化 PullConsumer...");
            probeTopic(producer, topic);

            // 固定消费组（<配置组>_pull）：位点可跨轮次延续；instanceName 区分进程内实例
            String pullGroup = p.getString("consumerGroup", "cn_test_consumer_group") + "_pull";
            consumer = new DefaultMQPullConsumer(pullGroup);
            consumer.setNamesrvAddr(url);
            consumer.setMessageModel(MessageModel.CLUSTERING);
            consumer.setInstanceName("PullInstance_" + ProcessHandle.current().pid());
            consumer.start();

            // 预先记录各队列在发送前的 maxOffset，避免拉取到历史残留消息
            Set<MessageQueue> mqs = consumer.fetchSubscribeMessageQueues(topic);
            Map<MessageQueue, Long> offsetTable = new HashMap<>();
            if (mqs != null) {
                for (MessageQueue mq : mqs) {
                    try {
                        offsetTable.put(mq, Math.max(0, consumer.maxOffset(mq)));
                    } catch (Exception e) {
                        log.warn(PROTOCOL_TEST, "读取队列 maxOffset 失败, mq={}: {}", mq, e.toString());
                    }
                }
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "生产 " + pullCount + " 条 " + pullTag + " 测试消息...");
            simpleSend(producer, topic, pullTag, pullCount);

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "遍历队列主动 Pull 拉取并更新 offset...");
            int totalPulled = 0;
            long deadline = System.currentTimeMillis() + 15000;

            while (totalPulled < pullCount && System.currentTimeMillis() < deadline) {
                if (mqs == null || mqs.isEmpty()) {
                    mqs = consumer.fetchSubscribeMessageQueues(topic);
                }
                if (mqs != null) {
                    for (MessageQueue mq : mqs) {
                        try {
                            long offset = offsetTable.get(mq) != null ? offsetTable.get(mq) : -1;
                            if (offset < 0) {
                                try {
                                    long committed = consumer.fetchConsumeOffset(mq, false);
                                    offset = committed >= 0 ? committed : Math.max(0, consumer.minOffset(mq));
                                } catch (Exception ex) {
                                    offset = Math.max(0, consumer.minOffset(mq));
                                }
                            }
                            PullResult pullResult = consumer.pullBlockIfNotFound(mq, pullTag, offset, 32);
                            List<MessageExt> messages = pullResult.getMsgFoundList();
                            if (messages != null && !messages.isEmpty()) {
                                for (MessageExt message : messages) {
                                    totalPulled++;
                                    TestLogHelper.logReceive(log, PROTOCOL_TEST, totalPulled, pullCount, "PullConsumer",
                                            message.getMsgId(), bodyOf(message),
                                            "queue=" + mq.getQueueId() + ", offset=" + message.getQueueOffset());
                                    consumer.updateConsumeOffset(mq, message.getQueueOffset() + 1);
                                }
                            }
                            offsetTable.put(mq, pullResult.getNextBeginOffset());
                        } catch (Exception e) {
                            log.error(PROTOCOL_TEST, "Pull 消费异常", e);
                        }
                    }
                }
                if (totalPulled >= pullCount) {
                    break;
                }
                Thread.sleep(500);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = pullCount > 0 && totalPulled >= pullCount;
            String summary = String.format("RocketMQ Pull消费验证%s: 预期=%d 条, 实际拉取=%d 条",
                    pass ? "通过" : "未达预期", pullCount, totalPulled);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议pull消费测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", false,
                    "执行异常: " + e, null);
        } finally {
            closeConsumer(consumer);
            closeProducer(producer);
        }
    }

    @Override
    @TestCase(key = "rotConsumerPushTest", name = "RocketMQ 推送消费", category = CaseCategory.ROT, poc = "POC 3.15",
            desc = "原生 DefaultMQPushConsumer 监听器推送消费", switchKey = "enabled-consumer-push-test", params = {
        @Param(key = "url", cfg = "tlqcn.rot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num", fallback = "20"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "consumerGroup", cfg = "tlqcn.rot-test-config.consumer-group"),
        @Param(key = "producerGroup", cfg = "tlqcn.rot-test-config.producer-group") })
    public void consumerPushTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int pushCount = p.getInt("msgNum", 20);
        String pushTag = resolveBatchTag(p.getString("tag", ANY_TAG));
        // 固定消费组 + 批次指纹：组位点跨轮次延续，历史消息靠指纹过滤
        String batchTag = "push_" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("tag", pushTag);
        params.put("batchTag", batchTag);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", "consumerPushTest", params);

        DefaultMQProducer producer = null;
        DefaultMQPushConsumer consumer = null;
        try {
            producer = createProducer(url, p.getString("producerGroup", "cn_test_producer_group"));
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "启动 PushConsumer 注册监听器...");
            probeTopic(producer, topic);

            String pushGroup = p.getString("consumerGroup", "cn_test_consumer_group") + "_push";
            consumer = new DefaultMQPushConsumer(pushGroup);
            consumer.setNamesrvAddr(url);
            consumer.setInstanceName("PushInstance_" + ProcessHandle.current().pid());
            consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            consumer.subscribe(topic, pushTag);
            consumer.setMessageModel(MessageModel.CLUSTERING);

            final AtomicInteger pushedCount = new AtomicInteger(0);
            final AtomicInteger skippedCount = new AtomicInteger(0);
            final CountDownLatch pushLatch = new CountDownLatch(pushCount);
            consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
                for (MessageExt ext : msgs) {
                    String body = bodyOf(ext);
                    if (body.contains(batchTag)) {
                        int c = pushedCount.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, pushCount, "PushConsumer",
                                ext.getMsgId(), body, "topic=" + ext.getTopic() + ", tags=" + ext.getTags());
                        pushLatch.countDown();
                    } else {
                        skippedCount.incrementAndGet();
                        log.debug(PROTOCOL_TEST, "跳过非本批次消息: {}", body);
                    }
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            });
            consumer.start();

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "生产 " + pushCount + " 条 " + pushTag + " 消息...");
            for (int i = 0; i < pushCount; i++) {
                String msgStr = "Rocketmq协议push消息[" + batchTag + "],num:" + i + ",time:" + System.currentTimeMillis();
                SendResult sendResult = producer.send(buildMessage(topic, pushTag, msgStr));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, pushCount, sendResult.getMsgId(), msgStr,
                        "状态: " + sendResult.getSendStatus());
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "自适应等待 Push 推送消费 (CountDownLatch)...");
            boolean completed = pushLatch.await(20, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = pushCount > 0 && pushedCount.get() >= pushCount;
            String summary = String.format("RocketMQ Push消费验证%s: 预期=%d 条, 实际推送接收=%d 条, 跳过历史/非本批次=%d 条",
                    pass ? "通过" : "未达预期", pushCount, pushedCount.get(), skippedCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", pass, summary,
                    "耗时: " + duration + "ms, 等待完成=" + completed);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议push消费测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", false,
                    "执行异常: " + e, null);
        } finally {
            closeConsumer(consumer);
            closeProducer(producer);
        }
    }
}
