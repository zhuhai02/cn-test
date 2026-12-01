package com.tongtech.cntest.service;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.RotTestService;
import lombok.extern.slf4j.Slf4j;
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
import org.apache.rocketmq.shaded.io.grpc.netty.shaded.io.netty.util.internal.StringUtil;
import com.tongtech.cntest.utils.TestLogHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import jakarta.annotation.PreDestroy;

import java.util.*;
import java.util.concurrent.CountDownLatch;

@Service
public class RotTestServiceImpl implements RotTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private final TlqcnProperties tlqcnProperties;

    private String url;

    private String topic;

    private int msgNum = 0;

    private String tag;

    private DefaultMQProducer producer;

    @Autowired
    public RotTestServiceImpl(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        refreshParams();
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties.getRotTestConfig() != null) {
            String newUrl = tlqcnProperties.getRotTestConfig().getUrl();
            if (this.url != null && !this.url.equals(newUrl)) {
                closeProducer();
            }
            this.url = newUrl;
            this.topic = tlqcnProperties.getRotTestConfig().getTopic();
            this.msgNum = tlqcnProperties.getRotTestConfig().getMsgNum();
            this.tag = StringUtil.isNullOrEmpty(tlqcnProperties.getRotTestConfig().getTag()) ? "*"
                    : tlqcnProperties.getRotTestConfig().getTag();
        }
    }

    private synchronized DefaultMQProducer getOrCreateProducer() throws Exception {
        if (producer == null) {
            producer = new DefaultMQProducer(tlqcnProperties.getRotTestConfig().getProducerGroup());
            producer.setNamesrvAddr(url);
            producer.start();
            log.info(PROTOCOL_TEST, "RocketMQ Producer 启动就绪, namesrvAddr={}", url);
        }
        return producer;
    }

    @PreDestroy
    public synchronized void closeProducer() {
        if (producer != null) {
            try {
                producer.shutdown();
                log.info(PROTOCOL_TEST, "RocketMQ Producer 已安全释放");
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "RocketMQ Producer 释放异常: {}", e.getMessage());
            } finally {
                producer = null;
            }
        }
    }

    @Override
    public void startTest() {
        refreshParams();
        try {
            getOrCreateProducer();

            if (tlqcnProperties.getRotTestConfig().isEnabledSyncSendTest()) {
                syncSendTest();
            }

            if (tlqcnProperties.getRotTestConfig().isEnabledAsyncSendTest()) {
                asyncSendTest();
            }

            if (tlqcnProperties.getRotTestConfig().isEnabledOnewaySendTest()) {
                onewaySendTest();
            }

            if (tlqcnProperties.getRotTestConfig().isEnabledConsumerPushTest()) {
                consumerPushTest();
            }

            if (tlqcnProperties.getRotTestConfig().isEnabledConsumerPullTest()) {
                consumerPullTest();
            }
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议测试失败，topic：<{}>", topic, e);
        }

        log.info(PROTOCOL_TEST, "---------------Rocketmq协议测试结束----------------");
    }

    private void createTopic() {
        try {
            Date date = new Date();
            String msgStr = "创建topic，time:" + date.getTime();
            Message msg = new Message(topic,
                    "tag_create",
                    (msgStr).getBytes(RemotingHelper.DEFAULT_CHARSET));
            producer.send(msg);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议创建/探活topic失败，topic：<{}>", topic, e);
            throw new RuntimeException("RocketMQ 探活创建Topic失败: " + e.getMessage(), e);
        }
    }

    private void simpleSend(int size, String tag) {
        try {
            for (int i = 0; i < size; i++) {
                Date date = new Date();

                String msgStr = "Rocketmq协议简单消息，num:" + i + ",time:" + date.getTime();

                Message msg = new Message(topic,
                        tag,
                        (msgStr).getBytes(RemotingHelper.DEFAULT_CHARSET));

                SendResult sendResult = producer.send(msg);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, size, sendResult.getMsgId(), msgStr, "tag=" + tag);
            }
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议标准消息发送失败，topic：<{}>", topic, e);
            throw new RuntimeException("RocketMQ 简单消息发送失败: " + e.getMessage(), e);
        }
    }

    @Override
    @TestCase(key = "rotSyncSendTest", name = "RocketMQ 同步发送", category = CaseCategory.ROT, poc = "POC 3.2",
            desc = "原生 DefaultMQProducer 同步发送", switchKey = "enabled-sync-send-test", params = {
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*") })
    public void syncSendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", "syncSendTest", params);

        int successCount = 0;
        int failCount = 0;
        try {
            getOrCreateProducer();
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "批量同步发送 " + msgNum + " 条消息...");
            for (int i = 0; i < msgNum; i++) {
                try {
                    Date date = new Date();
                    String msgStr = "Rocketmq协议同步发送消息，num:" + i + ",time:" + date.getTime();
                    Message msg = new Message(topic, tag, (msgStr).getBytes(RemotingHelper.DEFAULT_CHARSET));
                    SendResult sendResult = producer.send(msg);
                    successCount++;
                    TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, sendResult.getMsgId(), msgStr,
                            "状态: " + sendResult.getSendStatus());
                } catch (Exception sendEx) {
                    failCount++;
                    log.error(PROTOCOL_TEST, "Rocketmq协议同步发送单条消息失败，num={}: {}", i, sendEx.getMessage());
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = (msgNum > 0) ? (successCount == msgNum) : (successCount > 0);
            String summary = String.format("RocketMQ同步发送验证%s: 发送成功=%d/%d, 失败=%d",
                    pass ? "通过" : "未达预期", successCount, msgNum, failCount);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议同步发送流程异常，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", false,
                    "执行异常: " + e.getMessage(), null);
        }
    }

    @Override
    @TestCase(key = "rotAsyncSendTest", name = "RocketMQ 异步发送", category = CaseCategory.ROT, poc = "POC 3.3",
            desc = "原生 DefaultMQProducer send+SendCallback 异步回调", switchKey = "enabled-async-send-test", params = {
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*") })
    public void asyncSendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", "asyncSendTest", params);

        try {
            getOrCreateProducer();
            producer.setRetryTimesWhenSendAsyncFailed(0);
            final CountDownLatch countDownLatch = new CountDownLatch(msgNum);
            final java.util.concurrent.atomic.AtomicInteger sendOk = new java.util.concurrent.atomic.AtomicInteger(0);
            final java.util.concurrent.atomic.AtomicInteger sendFail = new java.util.concurrent.atomic.AtomicInteger(0);

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "异步并发发送 " + msgNum + " 条消息并等待回调...");
            for (int i = 0; i < msgNum; i++) {
                final int idx = i;
                try {
                    Date date = new Date();
                    String msgStr = "Rocketmq协议异步发送消息，num:" + i + ",time:" + date.getTime();
                    Message msg = new Message(topic, tag, msgStr.getBytes(RemotingHelper.DEFAULT_CHARSET));
                    producer.send(msg, new SendCallback() {
                        @Override
                        public void onSuccess(SendResult sendResult) {
                            int curr = sendOk.incrementAndGet();
                            TestLogHelper.logSend(log, PROTOCOL_TEST, curr, msgNum, sendResult.getMsgId(), msgStr, "RocketMQ异步回调成功");
                            countDownLatch.countDown();
                        }

                        @Override
                        public void onException(Throwable e) {
                            sendFail.incrementAndGet();
                            log.error(PROTOCOL_TEST, "Rocketmq协议异步发送异常: {}", e.getMessage());
                            countDownLatch.countDown();
                        }
                    });
                } catch (Exception e) {
                    sendFail.incrementAndGet();
                    log.error(PROTOCOL_TEST, "Rocketmq协议异步发送测试失败，topic：<{}>", topic, e);
                    countDownLatch.countDown();
                }
            }

            countDownLatch.await(30, java.util.concurrent.TimeUnit.SECONDS);
            long duration = System.currentTimeMillis() - start;
            boolean pass = sendOk.get() == msgNum;
            String summary = String.format("RocketMQ异步发送验证%s: 成功=%d/%d, 失败=%d",
                    pass ? "通过" : "未达预期", sendOk.get(), msgNum, sendFail.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议异步发送测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-2", "RocketMQ协议-异步发送", false,
                    "执行异常: " + e.getMessage(), null);
        }
    }

    @Override
    @TestCase(key = "rotOnewaySendTest", name = "RocketMQ 单向发送", category = CaseCategory.ROT, poc = "POC 3.4",
            desc = "原生 DefaultMQProducer sendOneway 单向快速发送", switchKey = "enabled-oneway-send-test", params = {
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*") })
    public void onewaySendTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int onewayCount = msgNum > 0 ? msgNum : 10;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("onewayCount", onewayCount);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", "onewaySendTest", params);

        try {
            getOrCreateProducer();
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "执行 sendOneway 单向极速发送 " + onewayCount + " 条消息...");
            List<Long> costs = new ArrayList<>();
            for (int i = 0; i < onewayCount; i++) {
                Date date = new Date();
                String msgStr = "Rocketmq协议oneway消息，num:" + i + ",time:" + date.getTime();
                Message msg = new Message(topic, tag, msgStr.getBytes(RemotingHelper.DEFAULT_CHARSET));
                long t0 = System.nanoTime();
                producer.sendOneway(msg);
                long costNs = System.nanoTime() - t0;
                costs.add(costNs);
                TestLogHelper.logProgress(log, PROTOCOL_TEST, "RocketMQ单向发送", i + 1, onewayCount,
                        String.format("耗时: %.3f ms", costNs / 1_000_000.0));
            }
            double avgMs = costs.stream().mapToLong(Long::longValue).average().orElse(0) / 1_000_000.0;
            long duration = System.currentTimeMillis() - start;
            boolean pass = avgMs < 10.0;
            String summary = String.format("RocketMQ单向发送验证%s: 发送总数=%d, 平均耗时=%.3fms",
                    pass ? "通过" : "未达预期", onewayCount, avgMs);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议单向发送测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-3", "RocketMQ协议-单向发送", false,
                    "执行异常: " + e.getMessage(), null);
        }
    }

    @Override
    @TestCase(key = "rotConsumerPullTest", name = "RocketMQ 拉取消费", category = CaseCategory.ROT, poc = "POC 3.14",
            desc = "原生 DefaultLitePullConsumer 批量拉取消费", switchKey = "enabled-consumer-pull-test", params = {
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "consumerGroup", cfg = "tlqcn.rot-test-config.consumer-group") })
    public void consumerPullTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int pullCount = msgNum > 0 ? msgNum : 16;
        String pullTag = (StringUtil.isNullOrEmpty(tag) || "*".equals(tag))
                ? "tag_pull_" + (System.currentTimeMillis() % 1000000)
                : tag;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", pullCount);
        params.put("tag", pullTag);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", "consumerPullTest", params);

        DefaultMQPullConsumer consumer = null;
        try {
            getOrCreateProducer();
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "准备测试 Topic 并初始化 PullConsumer...");
            createTopic();

            // 为本次测试生成独立隔离的消费组，避免旧实例干扰及历史位点残留
            String pullGroup = tlqcnProperties.getRotTestConfig().getConsumerGroup() + "_pull_" + System.currentTimeMillis();
            consumer = new DefaultMQPullConsumer(pullGroup);
            consumer.setNamesrvAddr(url);
            consumer.setMessageModel(MessageModel.CLUSTERING);
            consumer.setInstanceName("PullInstance_" + System.currentTimeMillis());
            consumer.start();

            // 预先记录各队列在发送前的初始 maxOffset，避免拉取到历史残留消息，也避免拉取起始位点错位
            Set<MessageQueue> mqs = consumer.fetchSubscribeMessageQueues(topic);
            Map<MessageQueue, Long> offsetTable = new HashMap<>();
            if (mqs != null) {
                for (MessageQueue mq : mqs) {
                    try {
                        long cur = consumer.maxOffset(mq);
                        offsetTable.put(mq, Math.max(0, cur));
                    } catch (Exception ignored) {}
                }
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "生产 " + pullCount + " 条 " + pullTag + " 测试消息...");
            simpleSend(pullCount, pullTag);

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
                                            message.getMsgId(), new String(message.getBody()),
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
            boolean pass = totalPulled >= pullCount;
            String summary = String.format("RocketMQ Pull消费验证%s: 预期=%d 条, 实际拉取=%d 条",
                    pass ? "通过" : "未达预期", pullCount, totalPulled);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议pull消费测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-5", "RocketMQ协议-Pull消费", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            if (consumer != null) {
                try {
                    consumer.shutdown();
                } catch (Exception ignored) {}
            }
        }
    }

    @Override
    @TestCase(key = "rotConsumerPushTest", name = "RocketMQ 推送消费", category = CaseCategory.ROT, poc = "POC 3.15",
            desc = "原生 DefaultMQPushConsumer 监听器推送消费", switchKey = "enabled-consumer-push-test", params = {
        @Param(key = "topic", cfg = "tlqcn.rot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.rot-test-config.msg-num"),
        @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"),
        @Param(key = "consumerGroup", cfg = "tlqcn.rot-test-config.consumer-group") })
    public void consumerPushTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        int pushCount = msgNum > 0 ? msgNum : 20;
        String pushTag = (StringUtil.isNullOrEmpty(tag) || "*".equals(tag))
                ? "tag_push_" + (System.currentTimeMillis() % 1000000)
                : tag;
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", pushCount);
        params.put("tag", pushTag);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", "consumerPushTest", params);

        DefaultMQPushConsumer consumer = null;
        try {
            getOrCreateProducer();
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "启动 PushConsumer 注册监听器...");
            createTopic();

            // 为本次测试生成独立隔离的消费组，避免旧实例干扰及历史位点残留
            String pushGroup = tlqcnProperties.getRotTestConfig().getConsumerGroup() + "_push_" + System.currentTimeMillis();
            consumer = new DefaultMQPushConsumer(pushGroup);
            consumer.setNamesrvAddr(url);
            consumer.setInstanceName("PushInstance_" + System.currentTimeMillis());
            consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
            consumer.subscribe(topic, pushTag);
            consumer.setMessageModel(MessageModel.CLUSTERING);

            final java.util.concurrent.atomic.AtomicInteger pushedCount = new java.util.concurrent.atomic.AtomicInteger(0);
            final CountDownLatch pushLatch = new CountDownLatch(pushCount);
            consumer.registerMessageListener(new MessageListenerConcurrently() {
                public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs,
                        ConsumeConcurrentlyContext context) {
                    for (MessageExt ext : msgs) {
                        int c = pushedCount.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, pushCount, "PushConsumer",
                                ext.getMsgId(), new String(ext.getBody()), "topic=" + ext.getTopic() + ", tags=" + ext.getTags());
                        pushLatch.countDown();
                    }
                    return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                }
            });
            consumer.start();

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "生产 " + pushCount + " 条 " + pushTag + " 消息...");
            simpleSend(pushCount, pushTag);

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "自适应等待 Push 推送消费 (CountDownLatch)...");
            pushLatch.await(20, java.util.concurrent.TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = pushedCount.get() >= pushCount;
            String summary = String.format("RocketMQ Push消费验证%s: 预期=%d 条, 实际推送接收=%d 条",
                    pass ? "通过" : "未达预期", pushCount, pushedCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", pass, summary,
                    "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Rocketmq协议push消费测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "ROT-4", "RocketMQ协议-Push消费", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            if (consumer != null) {
                try {
                    consumer.shutdown();
                } catch (Exception ignored) {}
            }
        }
    }
}
