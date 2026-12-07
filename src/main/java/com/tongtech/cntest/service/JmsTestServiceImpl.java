package com.tongtech.cntest.service;

import com.tongtech.cnjms.TlqcnConnectionFactory;
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.WaitHelper;
import jakarta.jms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * JMS 规范用例。每个用例自建 TlqcnConnectionFactory / Connection / JMSContext，用例结束后关闭；参数全部来自 {@link CaseParams}。
 */
@Service
public class JmsTestServiceImpl {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    /** 发送间隔（毫秒），给订阅端留出分发时间；若环境吞吐充足可调小 */
    private static final long SEND_INTERVAL_MS = 50;

    /** 消费等待基础上限（毫秒） */
    private static final long CONSUME_TIMEOUT_MS = 10000;

    private static long consumeTimeoutMs(int msgNum) {
        return Math.max(CONSUME_TIMEOUT_MS, Math.max(0, msgNum) * 50L + 5000L);
    }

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

    private static void closeQuietly(AutoCloseable closeable, String name) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "JMS 资源关闭异常, {}: {}", name, e.toString());
            }
        }
    }

    private static TextMessage textMessage(Session session, String body, String batchTag, int seq) throws JMSException {
        TextMessage tm = session.createTextMessage(body);
        tm.setStringProperty("batchTag", batchTag);
        tm.setIntProperty("msgSeq", seq);
        return tm;
    }

    /** 点对点 / 广播通用：在 listener 中按批次指纹 + 序号去重计数，非 TextMessage 或非本批次消息忽略 */
    private static MessageListener countingListener(CaseTemplate.Scope scope, String consumerName, String batchTag,
            int expected, AtomicInteger totalCounter, Set<String> distinctKeys) {
        return message -> {
            try {
                if (!(message instanceof TextMessage textMessage)) {
                    return;
                }
                if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                    String dedupKey = textMessage.propertyExists("msgSeq")
                            ? String.valueOf(textMessage.getIntProperty("msgSeq"))
                            : textMessage.getJMSMessageID();
                    if (dedupKey != null) {
                        distinctKeys.add(dedupKey);
                    }
                    int c = totalCounter.incrementAndGet();
                    scope.receive(c, expected, consumerName, textMessage.getJMSMessageID(), textMessage.getText(),
                            "tag=" + batchTag);
                }
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "{} 消息消费失败", consumerName, e);
            }
        };
    }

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
        CaseTemplate.run(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", "jms2P2PTest", p.asMap(), scope -> {
            TlqcnConnectionFactory connectionFactory = null;
            JMSContext consumerContext = null;
            JMSContext producerContext = null;
            JMSConsumer consumer = null;
            try {
                connectionFactory = factory(brokerServiceUrl, webServiceUrl);
                consumerContext = connectionFactory.createContext();
                producerContext = connectionFactory.createContext();
                Queue queue = consumerContext.createQueue(topic);
                Queue prodQueue = producerContext.createQueue(topic);
                String batchTag = "jms2_p2p_" + Long.toHexString(System.nanoTime());
                AtomicInteger recvCount = new AtomicInteger(0);
                Set<String> distinctIds = ConcurrentHashMap.newKeySet();
                consumer = consumerContext.createConsumer(queue);
                consumer.setMessageListener(
                        countingListener(scope, "Jms2P2PConsumer", batchTag, msgNum, recvCount, distinctIds));

                scope.step(1, 2, "发送 " + msgNum + " 条 JMS 2.0 点对点消息...");
                JMSProducer producer = producerContext.createProducer();
                for (int i = 0; i < msgNum; i++) {
                    String msg = "Jms协议消息，num:" + i + ",time:" + System.currentTimeMillis();
                    TextMessage tm = producerContext.createTextMessage(msg);
                    tm.setStringProperty("batchTag", batchTag);
                    tm.setIntProperty("msgSeq", i);
                    producer.send(prodQueue, tm);
                    scope.send(i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2点对点");
                    Thread.sleep(SEND_INTERVAL_MS);
                }

                scope.step(2, 2, "等待接收并核验消费数...");
                boolean completed = WaitHelper.await(() -> distinctIds.size() >= msgNum, consumeTimeoutMs(msgNum));

                boolean pass = msgNum > 0 && distinctIds.size() >= msgNum;
                String summary = String.format("JMS2.0点对点验证%s: 发送=%d, 去重消费=%d (总接收=%d)",
                        pass ? "通过" : "未达预期", msgNum, distinctIds.size(), recvCount.get());
                return scope.verdict(pass, summary, "耗时: " + scope.elapsedMs() + "ms, 等待完成=" + completed);
            } finally {
                closeQuietly(consumer, "JMSConsumer");
                closeQuietly(producerContext, "ProducerJMSContext");
                closeQuietly(consumerContext, "ConsumerJMSContext");
                closeQuietly(connectionFactory, "TlqcnConnectionFactory");
            }
        });
    }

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
        CaseTemplate.run(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", "jms1P2PTest", p.asMap(), scope -> {
            TlqcnConnectionFactory connectionFactory = null;
            Connection connection = null;
            Session consumerSession = null;
            Session producerSession = null;
            try {
                connectionFactory = factory(brokerServiceUrl, webServiceUrl);
                connection = connectionFactory.createConnection();
                consumerSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                producerSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                Queue consumerQueue = consumerSession.createQueue(topic);
                Queue producerQueue = producerSession.createQueue(topic);
                String batchTag = "jms1_p2p_" + Long.toHexString(System.nanoTime());
                AtomicInteger recvCount = new AtomicInteger(0);
                Set<String> distinctIds = ConcurrentHashMap.newKeySet();
                MessageConsumer consumer = consumerSession.createConsumer(consumerQueue);
                consumer.setMessageListener(
                        countingListener(scope, "Jms1P2PConsumer", batchTag, msgNum, recvCount, distinctIds));
                connection.start();

                scope.step(1, 2, "发送 " + msgNum + " 条 JMS 1.1 点对点消息...");
                MessageProducer producer = producerSession.createProducer(producerQueue);
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                for (int i = 0; i < msgNum; i++) {
                    String msg = "Jms协议消息，num:" + i + ",time:" + System.currentTimeMillis();
                    TextMessage textMessage = textMessage(producerSession, msg, batchTag, i);
                    producer.send(textMessage);
                    scope.send(i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1点对点");
                    Thread.sleep(SEND_INTERVAL_MS);
                }

                scope.step(2, 2, "等待接收并核验消费数...");
                boolean completed = WaitHelper.await(() -> distinctIds.size() >= msgNum, consumeTimeoutMs(msgNum));

                boolean pass = msgNum > 0 && distinctIds.size() >= msgNum;
                String summary = String.format("JMS1.1点对点验证%s: 发送=%d, 去重消费=%d (总接收=%d)",
                        pass ? "通过" : "未达预期", msgNum, distinctIds.size(), recvCount.get());
                return scope.verdict(pass, summary, "耗时: " + scope.elapsedMs() + "ms, 等待完成=" + completed);
            } finally {
                closeQuietly(producerSession, "ProducerSession");
                closeQuietly(consumerSession, "ConsumerSession");
                closeQuietly(connection, "Connection");
                closeQuietly(connectionFactory, "TlqcnConnectionFactory");
            }
        });
    }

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
        long tsSuffix = System.currentTimeMillis() % 1000000;
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("subscriber1", "jms1_sub1_" + tsSuffix);
        params.put("subscriber2", "jms1_sub2_" + tsSuffix);
        CaseTemplate.run(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", "jms1PubSubTest", params, scope -> {
            TlqcnConnectionFactory connectionFactory = null;
            Connection connection = null;
            Session consumerSession1 = null;
            Session consumerSession2 = null;
            Session producerSession = null;
            AtomicInteger recvCount1 = new AtomicInteger(0);
            AtomicInteger recvCount2 = new AtomicInteger(0);
            Set<String> distinct1 = ConcurrentHashMap.newKeySet();
            Set<String> distinct2 = ConcurrentHashMap.newKeySet();
            try {
                connectionFactory = factory(brokerServiceUrl, webServiceUrl);
                connection = connectionFactory.createConnection();
                consumerSession1 = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                consumerSession2 = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                producerSession = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                String batchTag = "jms1_pubsub_" + Long.toHexString(System.nanoTime());

                scope.step(1, 3, "注册 2 个独立 Topic 订阅者并验证广播分发...");
                MessageConsumer consumer1 = consumerSession1.createConsumer(consumerSession1.createTopic(topic));
                consumer1.setMessageListener(
                        countingListener(scope, "Jms1Subscriber_1", batchTag, msgNum, recvCount1, distinct1));
                MessageConsumer consumer2 = consumerSession2.createConsumer(consumerSession2.createTopic(topic));
                consumer2.setMessageListener(
                        countingListener(scope, "Jms1Subscriber_2", batchTag, msgNum, recvCount2, distinct2));
                connection.start();

                scope.step(2, 3, "向 Topic 发布 " + msgNum + " 条广播消息...");
                Topic prodTopic = producerSession.createTopic(topic);
                MessageProducer producer = producerSession.createProducer(prodTopic);
                producer.setDeliveryMode(DeliveryMode.PERSISTENT);
                for (int i = 0; i < msgNum; i++) {
                    String msg = "JMS1.1广播消息，num:" + i + ",time:" + System.currentTimeMillis();
                    TextMessage textMessage = textMessage(producerSession, msg, batchTag, i);
                    producer.send(textMessage);
                    scope.send(i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1发布广播");
                    Thread.sleep(SEND_INTERVAL_MS);
                }

                scope.step(3, 3, "等待两个独立订阅者均完成全量消费并核验广播系数...");
                boolean completed = WaitHelper.await(
                        () -> distinct1.size() >= msgNum && distinct2.size() >= msgNum, consumeTimeoutMs(msgNum));

                int c1 = distinct1.size();
                int c2 = distinct2.size();
                boolean pass = msgNum > 0 && c1 >= msgNum && c2 >= msgNum;
                String summary = String.format("JMS1.1发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (去重总计=%d条, 广播系数=%.1fX)",
                        pass ? "通过" : "未达预期", msgNum, c1, c2, c1 + c2, msgNum > 0 ? (double) (c1 + c2) / msgNum : 1.0);
                return scope.verdict(pass, summary, "耗时: " + scope.elapsedMs() + "ms, 等待完成=" + completed);
            } finally {
                closeQuietly(producerSession, "ProducerSession");
                closeQuietly(consumerSession1, "ConsumerSession1");
                closeQuietly(consumerSession2, "ConsumerSession2");
                closeQuietly(connection, "Connection");
                closeQuietly(connectionFactory, "TlqcnConnectionFactory");
            }
        });
    }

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
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("subscriber1", "jms2_sub1_" + (System.currentTimeMillis() % 1000000));
        params.put("subscriber2", "jms2_sub2_" + (System.currentTimeMillis() % 1000000));
        CaseTemplate.run(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", "jms2PubSubTest", params, scope -> {
            TlqcnConnectionFactory connectionFactory = null;
            JMSContext consumerContext1 = null;
            JMSContext consumerContext2 = null;
            JMSContext producerContext = null;
            JMSConsumer consumer1 = null;
            JMSConsumer consumer2 = null;
            AtomicInteger recvCount1 = new AtomicInteger(0);
            AtomicInteger recvCount2 = new AtomicInteger(0);
            Set<String> distinct1 = ConcurrentHashMap.newKeySet();
            Set<String> distinct2 = ConcurrentHashMap.newKeySet();
            try {
                connectionFactory = factory(brokerServiceUrl, webServiceUrl);
                consumerContext1 = connectionFactory.createContext();
                consumerContext2 = connectionFactory.createContext();
                producerContext = connectionFactory.createContext();
                String batchTag = "jms2_pubsub_" + Long.toHexString(System.nanoTime());

                scope.step(1, 3, "注册 2 个 JMS 2.0 独立 Topic 订阅者并验证广播...");
                consumer1 = consumerContext1.createConsumer(consumerContext1.createTopic(topic));
                consumer1.setMessageListener(
                        countingListener(scope, "Jms2Subscriber_1", batchTag, msgNum, recvCount1, distinct1));
                consumer2 = consumerContext2.createConsumer(consumerContext2.createTopic(topic));
                consumer2.setMessageListener(
                        countingListener(scope, "Jms2Subscriber_2", batchTag, msgNum, recvCount2, distinct2));

                scope.step(2, 3, "向 Topic 发布 " + msgNum + " 条 JMS 2.0 广播消息...");
                Topic prodTopic = producerContext.createTopic(topic);
                JMSProducer producer = producerContext.createProducer();
                for (int i = 0; i < msgNum; i++) {
                    String msg = "JMS2.0广播消息，num:" + i + ",time:" + System.currentTimeMillis();
                    TextMessage tm = producerContext.createTextMessage(msg);
                    tm.setStringProperty("batchTag", batchTag);
                    tm.setIntProperty("msgSeq", i);
                    producer.send(prodTopic, tm);
                    scope.send(i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2.0发布广播");
                    Thread.sleep(SEND_INTERVAL_MS);
                }

                scope.step(3, 3, "等待两个订阅者均完成消费并核验广播系数...");
                boolean completed = WaitHelper.await(
                        () -> distinct1.size() >= msgNum && distinct2.size() >= msgNum, consumeTimeoutMs(msgNum));

                int c1 = distinct1.size();
                int c2 = distinct2.size();
                boolean pass = msgNum > 0 && c1 >= msgNum && c2 >= msgNum;
                String summary = String.format("JMS2.0发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (去重总计=%d条, 广播系数=%.1fX)",
                        pass ? "通过" : "未达预期", msgNum, c1, c2, c1 + c2, msgNum > 0 ? (double) (c1 + c2) / msgNum : 1.0);
                return scope.verdict(pass, summary, "耗时: " + scope.elapsedMs() + "ms, 等待完成=" + completed);
            } finally {
                closeQuietly(consumer1, "JMSConsumer1");
                closeQuietly(consumer2, "JMSConsumer2");
                closeQuietly(producerContext, "ProducerJMSContext");
                closeQuietly(consumerContext1, "ConsumerJMSContext1");
                closeQuietly(consumerContext2, "ConsumerJMSContext2");
                closeQuietly(connectionFactory, "TlqcnConnectionFactory");
            }
        });
    }
}
