package com.tongtech.cntest.service;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.MotTestService;
import com.tongtech.cntest.utils.TestLogHelper;
import org.eclipse.paho.client.mqttv3.*;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import jakarta.annotation.PreDestroy;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class MotTestServiceImpl implements MotTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private final TlqcnProperties tlqcnProperties;

    private String url;

    private String topic;

    private int msgNum = 0;

    private int qos = 1;

    private MqttClient client;

    @Autowired
    public MotTestServiceImpl(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        refreshParams();
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties.getMotTestConfig() != null) {
            String newUrl = tlqcnProperties.getMotTestConfig().getUrl();
            if (this.url != null && !this.url.equals(newUrl)) {
                closeClient();
            }
            this.url = newUrl;
            this.topic = tlqcnProperties.getMotTestConfig().getTopic();
            this.msgNum = tlqcnProperties.getMotTestConfig().getMsgNum();
            this.qos = tlqcnProperties.getMotTestConfig().getQos();
        }
    }

    private synchronized MqttClient getOrCreateClient() throws Exception {
        if (client == null || !client.isConnected()) {
            if (client != null) {
                try {
                    client.close();
                } catch (Exception ignored) {
                }
            }
            String[] brokerUrls = url.split(",");
            String clientId = "mqtt-client-" + System.currentTimeMillis();
            this.client = new MqttClient(brokerUrls[0], clientId, new MemoryPersistence());

            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setConnectionTimeout(10);
            options.setKeepAliveInterval(20);
            options.setServerURIs(brokerUrls);

            this.client.setCallback(new MqttCallback() {
                public void connectionLost(Throwable cause) {
                    log.info(PROTOCOL_TEST, "Mqtt协议测试连接断开，clientId：<{}>，cause：<{}> ", clientId, cause != null ? cause.getMessage() : "未知");
                }

                public void messageArrived(String topic, MqttMessage message) {
                }

                public void deliveryComplete(IMqttDeliveryToken token) {
                }
            });

            this.client.connect(options);
            log.info(PROTOCOL_TEST, "MQTT Client 初始化成功并连接, brokerUrls={}, clientId={}", Arrays.toString(brokerUrls), clientId);
        }
        return client;
    }

    @PreDestroy
    public synchronized void closeClient() {
        if (client != null) {
            try {
                if (client.isConnected()) {
                    client.disconnect();
                }
                client.close();
                log.info(PROTOCOL_TEST, "MQTT Client 已安全关闭");
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "MQTT Client 关闭异常: {}", e.getMessage());
            } finally {
                client = null;
            }
        }
    }

    @Override
    public void startTest() {
        refreshParams();
        try {
            getOrCreateClient();

            if (tlqcnProperties.getMotTestConfig().isEnabledSimpleTest()) {
                simpleTest();
            }
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Mqtt协议测试失败，topic：<{}>", topic, e);
        }

        log.info(PROTOCOL_TEST, "---------------Mqtt协议测试结束----------------");
    }

    @Override
    @TestCase(key = "motSimpleTest", name = "MQTT 原生发布订阅", category = CaseCategory.MOT, poc = "POC 4.7",
            desc = "Eclipse Paho MqttClient 发布与订阅消息", switchKey = "enabled-simple-test", params = {
        @Param(key = "topic", cfg = "tlqcn.mot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.mot-test-config.msg-num"),
        @Param(key = "qos", cfg = "tlqcn.mot-test-config.qos") })
    public void simpleTest() {
        refreshParams();
        long start = System.currentTimeMillis();
        String batchTag = "mot_" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("msgNum", msgNum);
        params.put("qos", qos);
        params.put("batchTag", batchTag);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "MOT-1", "MQTT协议-独立双客户端发布与订阅", "simpleTest", params);

        MqttClient subClient = null;
        MqttClient pubClient = null;
        AtomicInteger recvCount = new AtomicInteger(0);
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(msgNum);

        try {
            String[] brokerUrls = url.split(",");
            String subClientId = "sub-" + batchTag;
            String pubClientId = "pub-" + batchTag;

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "建立独立订阅客户端 <" + subClientId + "> 并订阅 Topic(QoS=" + qos + ")...");
            subClient = new MqttClient(brokerUrls[0].trim(), subClientId, new MemoryPersistence());
            MqttConnectOptions subOpts = new MqttConnectOptions();
            subOpts.setCleanSession(true);
            subOpts.setConnectionTimeout(10);
            subOpts.setKeepAliveInterval(30);
            subOpts.setServerURIs(brokerUrls);
            subClient.connect(subOpts);

            IMqttMessageListener listener = (t, message) -> {
                String payload = new String(message.getPayload());
                if (payload.contains(batchTag)) {
                    int c = recvCount.incrementAndGet();
                    TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "MqttSubscriber",
                            message.getId() > 0 ? message.getId() : c, payload, "topic=" + t + ", qos=" + message.getQos());
                    latch.countDown();
                } else {
                    log.debug(PROTOCOL_TEST, "跳过非本批次MQTT消息: {}", payload);
                }
            };
            subClient.subscribe(topic, qos, listener);

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "建立独立发布客户端 <" + pubClientId + "> 并发送 " + msgNum + " 条 QoS=" + qos + " 消息...");
            pubClient = new MqttClient(brokerUrls[0].trim(), pubClientId, new MemoryPersistence());
            MqttConnectOptions pubOpts = new MqttConnectOptions();
            pubOpts.setCleanSession(true);
            pubOpts.setConnectionTimeout(10);
            pubOpts.setKeepAliveInterval(30);
            pubOpts.setServerURIs(brokerUrls);
            pubClient.connect(pubOpts);

            for (int i = 0; i < msgNum; i++) {
                Date date = new Date();
                String msg = String.format("MQTT协议跨客户端消息[%s],num:%d,time:%d", batchTag, i, date.getTime());
                MqttMessage mqttMessage = new MqttMessage(msg.getBytes());
                mqttMessage.setQos(qos);
                pubClient.publish(topic, mqttMessage);
                int mqttMsgId = mqttMessage.getId();
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum, mqttMsgId > 0 ? mqttMsgId : (i + 1), msg, "pubClient=" + pubClientId + ", qos=" + qos);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "自适应等待订阅端全量接收并核验 QoS 交付保障...");
            boolean completed = latch.await(Math.max(6000, msgNum * 300L), java.util.concurrent.TimeUnit.MILLISECONDS);

            long duration = System.currentTimeMillis() - start;
            int totalReceived = recvCount.get();
            boolean pass = totalReceived >= msgNum;
            String summary = String.format("MQTT发布订阅验证%s: 发布端[%s] -> 订阅端[%s], QoS=%d, 发送=%d, 成功消费=%d",
                    pass ? "通过" : "未达预期", pubClientId, subClientId, qos, msgNum, totalReceived);
            String detail = String.format("耗时=%dms, topic=%s, qos=%d, 等待超时=%s", duration, topic, qos, !completed);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "MOT-1", "MQTT协议-独立双客户端发布与订阅", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "MOT-1", "MQTT协议-独立双客户端发布与订阅", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "Mqtt协议多端发布订阅测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "MOT-1", "MQTT协议-独立双客户端发布与订阅", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            if (subClient != null) {
                try {
                    if (subClient.isConnected()) {
                        subClient.unsubscribe(topic);
                        subClient.disconnect();
                    }
                    subClient.close();
                } catch (Exception ignored) {}
            }
            if (pubClient != null) {
                try {
                    if (pubClient.isConnected()) pubClient.disconnect();
                    pubClient.close();
                } catch (Exception ignored) {}
            }
        }
    }
}
