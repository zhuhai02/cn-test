package com.tongtech.cntest.service;

import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.CaseTemplate;
import org.eclipse.paho.client.mqttv3.IMqttMessageListener;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * MQTT 协议用例。每个用例自建订阅 / 发布客户端，用例结束后关闭；参数全部来自 {@link CaseParams}。
 */
@Service
public class MotTestServiceImpl {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private static MqttClient connect(String url, String clientId) throws Exception {
        String[] brokerUrls = java.util.Arrays.stream(url == null ? new String[0] : url.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
        if (brokerUrls.length == 0) {
            throw new IllegalArgumentException("MQTT Broker URL 不能为空");
        }
        MqttClient client = new MqttClient(brokerUrls[0], clientId, new MemoryPersistence());
        try {
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setConnectionTimeout(10);
            options.setKeepAliveInterval(30);
            options.setServerURIs(brokerUrls);
            client.connect(options);
            return client;
        } catch (Exception e) {
            closeQuietly(client);
            throw e;
        }
    }

    private static void closeQuietly(MqttClient client) {
        if (client == null) {
            return;
        }
        try {
            if (client.isConnected()) {
                client.disconnect(3000);
            }
        } catch (Exception e) {
            log.warn(PROTOCOL_TEST, "MQTT Client 断开异常, clientId={}: {}", client.getClientId(), e.toString());
        }
        try {
            client.close();
        } catch (Exception e) {
            log.warn(PROTOCOL_TEST, "MQTT Client 关闭异常, clientId={}: {}", client.getClientId(), e.toString());
        }
    }

    @TestCase(key = "motSimpleTest", name = "MQTT 原生发布订阅", category = CaseCategory.MOT, poc = "POC 4.7",
            desc = "Eclipse Paho MqttClient 发布与订阅消息", switchKey = "enabled-simple-test", params = {
        @Param(key = "url", cfg = "tlqcn.mot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.mot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.mot-test-config.msg-num"),
        @Param(key = "qos", cfg = "tlqcn.mot-test-config.qos") })
    public void simpleTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        int qos = p.getInt("qos", 1);
        String batchTag = "mot_" + UUID.randomUUID().toString().substring(0, 8);
        String subClientId = "sub-" + batchTag;
        String pubClientId = "pub-" + batchTag;
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("batchTag", batchTag);

        CaseTemplate.run(log, PROTOCOL_TEST, "MOT-1", "MQTT协议-独立双客户端发布与订阅", "simpleTest", params, scope -> {
            MqttClient subClient = null;
            MqttClient pubClient = null;
            AtomicInteger recvCount = new AtomicInteger(0);
            java.util.Set<String> distinctPayloads = java.util.concurrent.ConcurrentHashMap.newKeySet();
            CountDownLatch latch = new CountDownLatch(Math.max(0, msgNum));
            try {
                scope.step(1, 3, "建立独立订阅客户端 <" + subClientId + "> 并订阅 Topic(QoS=" + qos + ")...");
                subClient = connect(url, subClientId);
                IMqttMessageListener listener = (t, message) -> {
                    String payload = new String(message.getPayload(), StandardCharsets.UTF_8);
                    if (payload.contains(batchTag)) {
                        int c = recvCount.incrementAndGet();
                        scope.receive(c, msgNum, "MqttSubscriber", message.getId() > 0 ? message.getId() : c, payload,
                                "topic=" + t + ", qos=" + message.getQos());
                        if (distinctPayloads.add(payload)) {
                            latch.countDown();
                        }
                    } else {
                        log.debug(PROTOCOL_TEST, "跳过非本批次MQTT消息: {}", payload);
                    }
                };
                subClient.subscribe(topic, qos, listener);

                scope.step(2, 3, "建立独立发布客户端 <" + pubClientId + "> 并发送 " + msgNum + " 条 QoS=" + qos + " 消息...");
                pubClient = connect(url, pubClientId);
                for (int i = 0; i < msgNum; i++) {
                    String msg = String.format("MQTT协议跨客户端消息[%s],num:%d,time:%d", batchTag, i, System.currentTimeMillis());
                    MqttMessage mqttMessage = new MqttMessage(msg.getBytes(StandardCharsets.UTF_8));
                    mqttMessage.setQos(qos);
                    pubClient.publish(topic, mqttMessage);
                    int mqttMsgId = mqttMessage.getId();
                    scope.send(i + 1, msgNum, mqttMsgId > 0 ? mqttMsgId : (i + 1), msg, "pubClient=" + pubClientId + ", qos=" + qos);
                }

                scope.step(3, 3, "自适应等待订阅端全量接收并核验 QoS 交付保障...");
                boolean completed = latch.await(Math.max(6000, msgNum * 300L), TimeUnit.MILLISECONDS);

                int distinctReceived = distinctPayloads.size();
                boolean pass = msgNum > 0 && distinctReceived >= msgNum;
                String summary = String.format("MQTT发布订阅验证%s: 发布端[%s] -> 订阅端[%s], QoS=%d, 发送=%d, 去重消费=%d (总接收=%d)",
                        pass ? "通过" : "未达预期", pubClientId, subClientId, qos, msgNum, distinctReceived, recvCount.get());
                String detail = String.format("耗时=%dms, topic=%s, qos=%d, 等待完成=%s", scope.elapsedMs(), topic, qos, completed);
                return scope.verdict(pass, summary, detail);
            } finally {
                if (subClient != null && subClient.isConnected()) {
                    try {
                        subClient.unsubscribe(topic);
                    } catch (Exception ignored) {
                        // 关闭阶段的异常不影响判定
                    }
                }
                closeQuietly(subClient);
                closeQuietly(pubClient);
            }
        });
    }
}
