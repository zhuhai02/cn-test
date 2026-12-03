package com.tongtech.cntest.service;

import com.tongtech.cnjms.TlqcnConnectionFactory;
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.JmsTestService;
import com.tongtech.cntest.utils.TestLogHelper;
import jakarta.jms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * JMS 规范用例。每个用例自建 Connection / JMSContext，用例结束后关闭；参数全部来自 {@link CaseParams}。
 */
@Service
public class JmsTestServiceImpl implements JmsTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    /** 发送间隔（毫秒），给订阅端留出分发时间；若环境吞吐充足可调小 */
    private static final long SEND_INTERVAL_MS = 50;

    /** 消费等待上限（毫秒） */
    private static final long CONSUME_TIMEOUT_MS = 10000;

    private static Map<String, Object> connectionProperties(String brokerServiceUrl, String webServiceUrl) {
        Map<String, Object> properties = new HashMap<>();
        properties.put("brokerServiceUrl", brokerServiceUrl);
        if (webServiceUrl != null && !webServiceUrl.isBlank()) {
            properties.put("webServiceUrl", webServiceUrl);
        }
        properties.put("jms.precreateQueueSubscription", "false");
        properties.put("jms.useTlqcnAdmin", "false");
        return properties;
    }

    private static TlqcnConnectionFactory factory(String brokerServiceUrl, String webServiceUrl) {
        return new TlqcnConnectionFactory(connectionProperties(brokerServiceUrl, webServiceUrl));
    }

    /** 轮询等待直到条件满足或超时 */
    private static boolean await(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean() && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        return condition.getAsBoolean();
    }

    private static void closeQuietly(AutoCloseable closeable, String name) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "JMS 资源关闭异常, {}: {}", name, e.toString());
            }
        }
    }

    private static TextMessage textMessage(Session session, String body, String batchTag) throws JMSException {
        TextMessage tm = session.createTextMessage(body);
        tm.setStringProperty("batchTag", batchTag);
        return tm;
    }

    @Override
    @TestCase(key = "jms2P2PTest", name = "JMS 2.0 点对点 (P2P Queue)", category = CaseCategory.JMS, poc = "POC 4.10",
            desc = "JMSContext 简化 API 点对点队列收发", switchKey = "enabled-jms2-p2p-test", params = {
        @Param(key = "brokerServiceUrl", cfg = "tlqcn.jms-test-config.broker-service-url"),
        @Param(key = "webServiceUrl", cfg = "tlqcn.jms-test-config.web-service-url"),
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms2P2PTest(CaseParams p) {
        String brokerServiceUrl = p.getString("brokerServiceUrl", "");
        String webServiceUrl = p.getString("webServiceUrl", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", "jms2P2PTest", p.asMap());

        JMSContext context = null;
        JMSConsumer consumer = null;
        try {
            context = factory(brokerServiceUrl, webServiceUrl).createContext();
            Queue queue = context.createQueue(topic);
            String batchTag = "jms2_p2p_" + Long.toHexString(System.nanoTime());

            AtomicInteger recvCount = new AtomicInteger(0);
            consumer = context.createConsumer(queue);
            consumer.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms2P2PConsumer",
                                textMessage.getJMSMessageID(), textMessage.getText(), "tag=" + batchTag);
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms2.0协议点对点消息消费失败，topic：<{}>", topic, e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "发送 " + msgNum + " 条 JMS 2.0 点对点消息...");
            JMSProducer producer = context.createProducer();
            for (int i = 0; i < msgNum; i++) {
                String msg = "Jms协议消息，num:" + i + ",time:" + System.currentTimeMillis();
                TextMessage tm = context.createTextMessage(msg);
                tm.setStringProperty("batchTag", batchTag);
                producer.send(queue, tm);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2点对点");
                Thread.sleep(SEND_INTERVAL_MS);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 2, "等待接收并核验消费数...");
            boolean completed = await(() -> recvCount.get() >= msgNum, CONSUME_TIMEOUT_MS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && recvCount.get() >= msgNum;
            String summary = String.format("JMS2.0点对点验证%s: 发送=%d, 成功消费=%d",
                    pass ? "通过" : "未达预期", msgNum, recvCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", pass, summary,
                    "耗时: " + duration + "ms, 等待完成=" + completed);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms协议点对点测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", false,
                    "执行异常: " + e, null);
        } finally {
            closeQuietly(consumer, "JMSConsumer");
            closeQuietly(context, "JMSContext");
        }
    }

    @Override
    @TestCase(key = "jms1P2PTest", name = "JMS 1.1 点对点 (P2P Queue)", category = CaseCategory.JMS, poc = "POC 4.8",
            desc = "QueueConnection / QueueSession 点对点队列收发", switchKey = "enabled-jms1-p2p-test", params = {
        @Param(key = "brokerServiceUrl", cfg = "tlqcn.jms-test-config.broker-service-url"),
        @Param(key = "webServiceUrl", cfg = "tlqcn.jms-test-config.web-service-url"),
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms1P2PTest(CaseParams p) {
        String brokerServiceUrl = p.getString("brokerServiceUrl", "");
        String webServiceUrl = p.getString("webServiceUrl", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", "jms1P2PTest", p.asMap());

        Connection connection = null;
        try {
            connection = factory(brokerServiceUrl, webServiceUrl).createConnection();
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(topic);
            String batchTag = "jms1_p2p_" + Long.toHexString(System.nanoTime());

            AtomicInteger recvCount = new AtomicInteger(0);
            MessageConsumer consumer = session.createConsumer(queue);
            consumer.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms1P2PConsumer",
                                textMessage.getJMSMessageID(), textMessage.getText(), "tag=" + batchTag);
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms1.1协议点对点消息消费失败，topic：<{}>", topic, e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "发送 " + msgNum + " 条 JMS 1.1 点对点消息...");
            MessageProducer producer = session.createProducer(queue);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);

            for (int i = 0; i < msgNum; i++) {
                String msg = "Jms协议消息，num:" + i + ",time:" + System.currentTimeMillis();
                TextMessage textMessage = textMessage(session, msg, batchTag);
                producer.send(textMessage);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1点对点");
                Thread.sleep(SEND_INTERVAL_MS);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 2, "等待接收并核验消费数...");
            boolean completed = await(() -> recvCount.get() >= msgNum, CONSUME_TIMEOUT_MS);

            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && recvCount.get() >= msgNum;
            String summary = String.format("JMS1.1点对点验证%s: 发送=%d, 成功消费=%d",
                    pass ? "通过" : "未达预期", msgNum, recvCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", pass, summary,
                    "耗时: " + duration + "ms, 等待完成=" + completed);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms1.1协议点对点测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", false,
                    "执行异常: " + e, null);
        } finally {
            closeQuietly(connection, "Connection");
        }
    }

    @Override
    @TestCase(key = "jms1PubSubTest", name = "JMS 1.1 发布订阅 (Pub/Sub)", category = CaseCategory.JMS, poc = "POC 4.9",
            desc = "TopicConnection / TopicSession 发布订阅主题收发", switchKey = "enabled-jms1-pub-sub-test", params = {
        @Param(key = "brokerServiceUrl", cfg = "tlqcn.jms-test-config.broker-service-url"),
        @Param(key = "webServiceUrl", cfg = "tlqcn.jms-test-config.web-service-url"),
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms1PubSubTest(CaseParams p) {
        String brokerServiceUrl = p.getString("brokerServiceUrl", "");
        String webServiceUrl = p.getString("webServiceUrl", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        long tsSuffix = System.currentTimeMillis() % 1000000;
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("subscriber1", "jms1_sub1_" + tsSuffix);
        params.put("subscriber2", "jms1_sub2_" + tsSuffix);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", "jms1PubSubTest", params);

        Connection connection = null;
        AtomicInteger recvCount1 = new AtomicInteger(0);
        AtomicInteger recvCount2 = new AtomicInteger(0);

        try {
            connection = factory(brokerServiceUrl, webServiceUrl).createConnection();
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topicObj = session.createTopic(topic);
            String batchTag = "jms1_pubsub_" + Long.toHexString(System.nanoTime());

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "注册 2 个独立 Topic 订阅者并验证广播分发...");
            MessageConsumer consumer1 = session.createConsumer(topicObj);
            consumer1.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount1.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms1Subscriber_1",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=1");
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms1.1订阅者1消费失败", e);
                }
            });

            MessageConsumer consumer2 = session.createConsumer(topicObj);
            consumer2.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount2.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms1Subscriber_2",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=2");
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms1.1订阅者2消费失败", e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Topic 发布 " + msgNum + " 条广播消息...");
            MessageProducer producer = session.createProducer(topicObj);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);

            for (int i = 0; i < msgNum; i++) {
                String msg = "JMS1.1广播消息，num:" + i + ",time:" + System.currentTimeMillis();
                TextMessage textMessage = textMessage(session, msg, batchTag);
                producer.send(textMessage);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1发布广播");
                Thread.sleep(SEND_INTERVAL_MS);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待两个独立订阅者均完成全量消费并核验广播系数...");
            boolean completed = await(() -> recvCount1.get() >= msgNum && recvCount2.get() >= msgNum, CONSUME_TIMEOUT_MS);

            long duration = System.currentTimeMillis() - start;
            int c1 = recvCount1.get();
            int c2 = recvCount2.get();
            int total = c1 + c2;
            boolean pass = msgNum > 0 && c1 >= msgNum && c2 >= msgNum;
            String summary = String.format("JMS1.1发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (总消费=%d条, 广播系数=%.1fX)",
                    pass ? "通过" : "未达预期", msgNum, c1, c2, total, msgNum > 0 ? (double) total / msgNum : 1.0);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", pass, summary,
                    "耗时: " + duration + "ms, 等待完成=" + completed);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms1.1协议发布订阅测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", false,
                    "执行异常: " + e, null);
        } finally {
            closeQuietly(connection, "Connection");
        }
    }

    @Override
    @TestCase(key = "jms2PubSubTest", name = "JMS 2.0 发布订阅 (Pub/Sub)", category = CaseCategory.JMS, poc = "POC 4.11",
            desc = "JMSContext 简化 API 发布订阅主题收发", switchKey = "enabled-jms2-pub-sub-test", params = {
        @Param(key = "brokerServiceUrl", cfg = "tlqcn.jms-test-config.broker-service-url"),
        @Param(key = "webServiceUrl", cfg = "tlqcn.jms-test-config.web-service-url"),
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms2PubSubTest(CaseParams p) {
        String brokerServiceUrl = p.getString("brokerServiceUrl", "");
        String webServiceUrl = p.getString("webServiceUrl", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("subscriber1", "jms2_sub1_" + (System.currentTimeMillis() % 1000000));
        params.put("subscriber2", "jms2_sub2_" + (System.currentTimeMillis() % 1000000));
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", "jms2PubSubTest", params);

        JMSContext context = null;
        JMSConsumer consumer1 = null;
        JMSConsumer consumer2 = null;
        AtomicInteger recvCount1 = new AtomicInteger(0);
        AtomicInteger recvCount2 = new AtomicInteger(0);

        try {
            context = factory(brokerServiceUrl, webServiceUrl).createContext();
            Topic topicObj = context.createTopic(topic);
            String batchTag = "jms2_pubsub_" + Long.toHexString(System.nanoTime());

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "注册 2 个 JMS 2.0 独立 Topic 订阅者并验证广播...");
            consumer1 = context.createConsumer(topicObj);
            consumer1.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount1.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms2Subscriber_1",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=1");
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms2.0订阅者1消费失败", e);
                }
            });

            consumer2 = context.createConsumer(topicObj);
            consumer2.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount2.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms2Subscriber_2",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=2");
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms2.0订阅者2消费失败", e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Topic 发布 " + msgNum + " 条 JMS 2.0 广播消息...");
            JMSProducer producer = context.createProducer();
            for (int i = 0; i < msgNum; i++) {
                String msg = "JMS2.0广播消息，num:" + i + ",time:" + System.currentTimeMillis();
                TextMessage tm = context.createTextMessage(msg);
                tm.setStringProperty("batchTag", batchTag);
                producer.send(topicObj, tm);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2.0发布广播");
                Thread.sleep(SEND_INTERVAL_MS);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待两个订阅者均完成消费并核验广播系数...");
            boolean completed = await(() -> recvCount1.get() >= msgNum && recvCount2.get() >= msgNum, CONSUME_TIMEOUT_MS);

            long duration = System.currentTimeMillis() - start;
            int c1 = recvCount1.get();
            int c2 = recvCount2.get();
            int total = c1 + c2;
            boolean pass = msgNum > 0 && c1 >= msgNum && c2 >= msgNum;
            String summary = String.format("JMS2.0发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (总消费=%d条, 广播系数=%.1fX)",
                    pass ? "通过" : "未达预期", msgNum, c1, c2, total, msgNum > 0 ? (double) total / msgNum : 1.0);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", pass, summary,
                    "耗时: " + duration + "ms, 等待完成=" + completed);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms2.0协议发布订阅测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", false,
                    "执行异常: " + e, null);
        } finally {
            closeQuietly(consumer1, "JMSConsumer1");
            closeQuietly(consumer2, "JMSConsumer2");
            closeQuietly(context, "JMSContext");
        }
    }
}
