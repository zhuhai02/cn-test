package com.tongtech.cntest.service;

import com.tongtech.cnjms.TlqcnConnectionFactory;
import com.tongtech.cntest.config.TlqcnProperties;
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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import jakarta.annotation.PreDestroy;

import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class JmsTestServiceImpl implements JmsTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private final TlqcnProperties tlqcnProperties;

    private String brokerServiceUrl;
    private String webServiceUrl;
    private String topic;
    private int msgNum = 0;
    JMSContext context;

    @Autowired
    public JmsTestServiceImpl(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        refreshParams();
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties.getJmsTestConfig() != null) {
            String newBrokerUrl = tlqcnProperties.getJmsTestConfig().getBrokerServiceUrl();
            String newWebUrl = tlqcnProperties.getJmsTestConfig().getWebServiceUrl();
            if ((this.brokerServiceUrl != null && !this.brokerServiceUrl.equals(newBrokerUrl))
                    || (this.webServiceUrl != null && !this.webServiceUrl.equals(newWebUrl))) {
                closeContext();
            }
            this.brokerServiceUrl = newBrokerUrl;
            this.webServiceUrl = newWebUrl;
            this.topic = tlqcnProperties.getJmsTestConfig().getTopic();
            this.msgNum = tlqcnProperties.getJmsTestConfig().getMsgNum();
        }
    }

    private synchronized JMSContext getOrCreateContext() {
        if (context == null) {
            Map<String, Object> properties = new HashMap<>();
            properties.put("brokerServiceUrl", brokerServiceUrl);
            if (webServiceUrl != null && !webServiceUrl.isBlank()) {
                properties.put("webServiceUrl", webServiceUrl);
            }
            properties.put("jms.precreateQueueSubscription", "false");
            properties.put("jms.useTlqcnAdmin", "false");
            TlqcnConnectionFactory factory = new TlqcnConnectionFactory(properties);
            this.context = factory.createContext();
            log.info(PROTOCOL_TEST, "JMS 2.0 Context 初始化就绪, brokerServiceUrl={}", brokerServiceUrl);
        }
        return context;
    }

    @PreDestroy
    public synchronized void closeContext() {
        if (context != null) {
            try {
                context.close();
                log.info(PROTOCOL_TEST, "JMS 2.0 Context 已安全释放");
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "JMS 2.0 Context 释放异常: {}", e.getMessage());
            } finally {
                context = null;
            }
        }
    }

    @Override
    public void startTest() {
        refreshParams();
        try {
            getOrCreateContext();

            if (tlqcnProperties.getJmsTestConfig().isEnabledJms1P2PTest()) {
                jms1P2PTest();
            }

            if (tlqcnProperties.getJmsTestConfig().isEnabledJms1PubSubTest()) {
                jms1PubSubTest();
            }

            if (tlqcnProperties.getJmsTestConfig().isEnabledJms2P2PTest()) {
                jms2P2PTest();
            }

            if (tlqcnProperties.getJmsTestConfig().isEnabledJms2PubSubTest()) {
                jms2PubSubTest();
            }
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms协议测试失败，topic：<{}>", topic, e);
        }
        log.info(PROTOCOL_TEST, "---------------Jms协议测试结束----------------");
    }

    @Override
    @TestCase(key = "jms2P2PTest", name = "JMS 2.0 点对点 (P2P Queue)", category = CaseCategory.JMS, poc = "POC 4.10",
            desc = "JMSContext 简化 API 点对点队列收发", switchKey = "enabled-jms2-p2p-test", params = {
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms2P2PTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", "jms2P2PTest", params);

        JMSConsumer consumer = null;
        try {
            getOrCreateContext();
            Queue queue = context.createQueue(topic);
            String batchTag = "jms2_p2p_" + System.currentTimeMillis();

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
                Date date = new Date();
                String msg = "Jms协议消息，num:" + i + ",time:" + date.getTime();
                TextMessage tm = context.createTextMessage(msg);
                tm.setStringProperty("batchTag", batchTag);
                producer.send(queue, tm);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2点对点");
                Thread.sleep(200);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 2, "等待接收并核验消费数...");
            long deadline = System.currentTimeMillis() + 8000;
            while (recvCount.get() < msgNum && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = recvCount.get() >= msgNum;
            String summary = String.format("JMS2.0点对点验证%s: 发送=%d, 成功消费=%d",
                    pass ? "通过" : "未达预期", msgNum, recvCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms协议点对点测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-3", "JMS2.0协议-点对点Queue", false, "执行异常: " + e.getMessage(), null);
        } finally {
            if (consumer != null) {
                try {
                    consumer.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    @Override
    @TestCase(key = "jms1P2PTest", name = "JMS 1.1 点对点 (P2P Queue)", category = CaseCategory.JMS, poc = "POC 4.8",
            desc = "QueueConnection / QueueSession 点对点队列收发", switchKey = "enabled-jms1-p2p-test", params = {
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms1P2PTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", "jms1P2PTest", params);

        Connection connection = null;
        try {
            Map<String, Object> properties = new HashMap<>();
            properties.put("brokerServiceUrl", brokerServiceUrl);
            if (webServiceUrl != null && !webServiceUrl.isBlank()) {
                properties.put("webServiceUrl", webServiceUrl);
            }
            properties.put("jms.precreateQueueSubscription", "false");
            properties.put("jms.useTlqcnAdmin", "false");

            TlqcnConnectionFactory factory = new TlqcnConnectionFactory(properties);
            connection = factory.createConnection();
            connection.start();

            Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Queue queue = session.createQueue(topic);
            String batchTag = "jms1_p2p_" + System.currentTimeMillis();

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
                Date date = new Date();
                String msg = "Jms协议消息，num:" + i + ",time:" + date.getTime();
                TextMessage textMessage = session.createTextMessage(msg);
                textMessage.setStringProperty("batchTag", batchTag);
                producer.send(textMessage);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1点对点");
                Thread.sleep(200);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 2, "等待接收并核验消费数...");
            long deadline = System.currentTimeMillis() + 8000;
            while (recvCount.get() < msgNum && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = recvCount.get() >= msgNum;
            String summary = String.format("JMS1.1点对点验证%s: 发送=%d, 成功消费=%d",
                    pass ? "通过" : "未达预期", msgNum, recvCount.get());

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms1.1协议点对点测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-1", "JMS1.1协议-点对点Queue", false, "执行异常: " + e.getMessage(), null);
        } finally {
            if (connection != null) {
                try {
                    connection.close();
                } catch (Exception ignored) {
                }
            }
        }
    }

    @Override
    @TestCase(key = "jms1PubSubTest", name = "JMS 1.1 发布订阅 (Pub/Sub)", category = CaseCategory.JMS, poc = "POC 4.9",
            desc = "TopicConnection / TopicSession 发布订阅主题收发", switchKey = "enabled-jms1-pub-sub-test", params = {
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms1PubSubTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        long tsSuffix = System.currentTimeMillis() % 1000000;
        String sub1 = "jms1_sub1_" + tsSuffix;
        String sub2 = "jms1_sub2_" + tsSuffix;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        params.put("subscriber1", sub1);
        params.put("subscriber2", sub2);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", "jms1PubSubTest", params);

        Connection connection = null;
        Session session = null;
        MessageConsumer consumer1 = null;
        MessageConsumer consumer2 = null;
        AtomicInteger recvCount1 = new AtomicInteger(0);
        AtomicInteger recvCount2 = new AtomicInteger(0);

        try {
            Map<String, Object> properties = new HashMap<>();
            properties.put("brokerServiceUrl", brokerServiceUrl);
            if (webServiceUrl != null && !webServiceUrl.isBlank()) {
                properties.put("webServiceUrl", webServiceUrl);
            }
            properties.put("jms.precreateQueueSubscription", "false");
            properties.put("jms.useTlqcnAdmin", "false");

            TlqcnConnectionFactory factory = new TlqcnConnectionFactory(properties);
            connection = factory.createConnection();
            connection.start();

            session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            Topic topicObj = session.createTopic(topic);
            String batchTag = "jms1_pubsub_" + System.currentTimeMillis();

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "注册 2 个独立 Topic 订阅者 (" + sub1 + ", " + sub2 + ") 验证广播分发...");
            consumer1 = session.createConsumer(topicObj);
            consumer1.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount1.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms1Subscriber_1",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=" + sub1);
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms1.1订阅者1消费失败", e);
                }
            });

            consumer2 = session.createConsumer(topicObj);
            consumer2.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount2.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms1Subscriber_2",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=" + sub2);
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms1.1订阅者2消费失败", e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Topic 发布 " + msgNum + " 条广播消息...");
            MessageProducer producer = session.createProducer(topicObj);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);

            for (int i = 0; i < msgNum; i++) {
                Date date = new Date();
                String msg = "JMS1.1广播消息，num:" + i + ",time:" + date.getTime();
                TextMessage textMessage = session.createTextMessage(msg);
                textMessage.setStringProperty("batchTag", batchTag);
                producer.send(textMessage);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, textMessage.getJMSMessageID(), msg, "JMS1.1发布广播");
                Thread.sleep(100);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待两个独立订阅者均完成全量消费并核验广播系数...");
            long deadline = System.currentTimeMillis() + 10000;
            while ((recvCount1.get() < msgNum || recvCount2.get() < msgNum) && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            int c1 = recvCount1.get();
            int c2 = recvCount2.get();
            int total = c1 + c2;
            boolean pass = c1 >= msgNum && c2 >= msgNum;
            String summary = String.format("JMS1.1发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (总消费=%d条, 广播系数=%.1fX)",
                    pass ? "通过" : "未达预期", msgNum, c1, c2, total, msgNum > 0 ? (double) total / msgNum : 1.0);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms1.1协议发布订阅测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-2", "JMS1.1协议-双订阅者广播Topic", false, "执行异常: " + e.getMessage(), null);
        } finally {
            if (consumer1 != null) { try { consumer1.close(); } catch (Exception ignored) {} }
            if (consumer2 != null) { try { consumer2.close(); } catch (Exception ignored) {} }
            if (connection != null) {
                try { connection.close(); } catch (Exception ignored) {}
            }
        }
    }

    @Override
    @TestCase(key = "jms2PubSubTest", name = "JMS 2.0 发布订阅 (Pub/Sub)", category = CaseCategory.JMS, poc = "POC 4.11",
            desc = "JMSContext 简化 API 发布订阅主题收发", switchKey = "enabled-jms2-pub-sub-test", params = {
        @Param(key = "topic", cfg = "tlqcn.jms-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.jms-test-config.msg-num") })
    public void jms2PubSubTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        long tsSuffix = System.currentTimeMillis() % 1000000;
        String sub1 = "jms2_sub1_" + tsSuffix;
        String sub2 = "jms2_sub2_" + tsSuffix;

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        params.put("subscriber1", sub1);
        params.put("subscriber2", sub2);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", "jms2PubSubTest", params);

        JMSConsumer consumer1 = null;
        JMSConsumer consumer2 = null;
        AtomicInteger recvCount1 = new AtomicInteger(0);
        AtomicInteger recvCount2 = new AtomicInteger(0);

        try {
            getOrCreateContext();
            Topic topicObj = context.createTopic(topic);
            String batchTag = "jms2_pubsub_" + System.currentTimeMillis();

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "注册 2 个 JMS 2.0 独立 Topic 订阅者 (" + sub1 + ", " + sub2 + ") 验证广播...");
            consumer1 = context.createConsumer(topicObj);
            consumer1.setMessageListener(message -> {
                try {
                    TextMessage textMessage = (TextMessage) message;
                    if (batchTag.equals(textMessage.getStringProperty("batchTag"))) {
                        int c = recvCount1.incrementAndGet();
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "Jms2Subscriber_1",
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=" + sub1);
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
                                textMessage.getJMSMessageID(), textMessage.getText(), "sub=" + sub2);
                    }
                } catch (JMSException e) {
                    log.error(PROTOCOL_TEST, "Jms2.0订阅者2消费失败", e);
                }
            });

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Topic 发布 " + msgNum + " 条 JMS 2.0 广播消息...");
            JMSProducer producer = context.createProducer();
            for (int i = 0; i < msgNum; i++) {
                Date date = new Date();
                String msg = "JMS2.0广播消息，num:" + i + ",time:" + date.getTime();
                TextMessage tm = context.createTextMessage(msg);
                tm.setStringProperty("batchTag", batchTag);
                producer.send(topicObj, tm);
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, tm.getJMSMessageID(), msg, "JMS2.0发布广播");
                Thread.sleep(100);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待两个订阅者均完成消费并核验广播系数...");
            long deadline = System.currentTimeMillis() + 10000;
            while ((recvCount1.get() < msgNum || recvCount2.get() < msgNum) && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }

            long duration = System.currentTimeMillis() - start;
            int c1 = recvCount1.get();
            int c2 = recvCount2.get();
            int total = c1 + c2;
            boolean pass = c1 >= msgNum && c2 >= msgNum;
            String summary = String.format("JMS2.0发布订阅验证%s: 发送=%d条, 订阅者1接收=%d条, 订阅者2接收=%d条 (总消费=%d条, 广播系数=%.1fX)",
                    pass ? "通过" : "未达预期", msgNum, c1, c2, total, msgNum > 0 ? (double) total / msgNum : 1.0);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Jms2.0协议发布订阅测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "JMS-4", "JMS2.0协议-双订阅者广播Topic", false, "执行异常: " + e.getMessage(), null);
        } finally {
            if (consumer1 != null) { try { consumer1.close(); } catch (Exception ignored) {} }
            if (consumer2 != null) { try { consumer2.close(); } catch (Exception ignored) {} }
        }
    }
}
