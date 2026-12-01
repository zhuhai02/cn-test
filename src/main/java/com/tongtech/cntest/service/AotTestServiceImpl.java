package com.tongtech.cntest.service;

import com.rabbitmq.client.*;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.AotTestService;
import com.tongtech.cntest.utils.TestLogHelper;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

@Service
public class AotTestServiceImpl implements AotTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private final TlqcnProperties tlqcnProperties;

    private String url;

    private Address[] addresses;

    private String host;

    private int port = 0;

    private String virtualHost;

    private String username;

    private String password;

    private String[] routingKeys;

    private String exchangeName;

    private String queueName;

    private int msgNum = 0;

    @Autowired
    public AotTestServiceImpl(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        refreshParams();
    }

    @Override
    public synchronized void refreshParams() {
        if (tlqcnProperties.getAotTestConfig() != null) {
            this.url = tlqcnProperties.getAotTestConfig().getUrl();
            this.virtualHost = tlqcnProperties.getAotTestConfig().getVirtualHost();
            this.username = tlqcnProperties.getAotTestConfig().getUsername();
            this.password = tlqcnProperties.getAotTestConfig().getPassword();

            if (this.url != null && !this.url.isBlank()) {
                String cleanUrl = this.url.trim();
                if (cleanUrl.startsWith("amqp://")) {
                    cleanUrl = cleanUrl.substring("amqp://".length());
                } else if (cleanUrl.startsWith("tcp://")) {
                    cleanUrl = cleanUrl.substring("tcp://".length());
                }
                String[] urlList = cleanUrl.split(",");
                if (urlList.length == 1) {
                    String[] hosts = urlList[0].trim().split(":");
                    this.host = hosts[0].trim();
                    this.port = hosts.length > 1 ? Integer.parseInt(hosts[1].trim()) : 5672;
                    this.addresses = null;
                } else {
                    this.host = null;
                    this.port = 0;
                    this.addresses = Arrays.stream(urlList)
                            .map(String::trim)
                            .filter(s -> !s.isEmpty())
                            .map(s -> s.split(":"))
                            .map(parts -> new Address(parts[0].trim(), parts.length > 1 ? Integer.parseInt(parts[1].trim()) : 5672))
                            .toArray(Address[]::new);
                }
            }

            this.msgNum = tlqcnProperties.getAotTestConfig().getMsgNum();
            if (tlqcnProperties.getAotTestConfig().getRoutingKeys() != null) {
                this.routingKeys = tlqcnProperties.getAotTestConfig().getRoutingKeys().split(",");
            }
            this.exchangeName = tlqcnProperties.getAotTestConfig().getExchangeName();
            this.queueName = tlqcnProperties.getAotTestConfig().getQueueName();
        }
    }

    @Override
    public void startTest() {
        refreshParams();
        if (tlqcnProperties.getAotTestConfig().isEnabledDefaultExchangeTest() || tlqcnProperties.getAotTestConfig().isEnabledDefaulExchangeTest()) {
            try {
                defaultExchangeTest();
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "AMQP默认交换机测试失败", e);
            }
        }

        if (tlqcnProperties.getAotTestConfig().isEnabledDirectExchangeTest()) {
            try {
                directExchangeTest();
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "AMQP Direct交换机测试失败", e);
            }
        }

        if (tlqcnProperties.getAotTestConfig().isEnabledFanoutExchangeTest()) {
            try {
                fanoutExchangeTest();
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "AMQP Fanout交换机测试失败", e);
            }
        }

        if (tlqcnProperties.getAotTestConfig().isEnabledTopicExchangeTest()) {
            try {
                topicExchangeTest();
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "AMQP Topic交换机测试失败", e);
            }
        }

        log.info(PROTOCOL_TEST, "---------------AMQP协议测试结束----------------");
    }

    private Connection createConnection(String virtualHost) throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        if (StringUtils.isNotBlank(virtualHost)) {
            factory.setVirtualHost(virtualHost);
        }
        if (StringUtils.isNotBlank(this.username)) {
            factory.setUsername(this.username.trim());
        }
        if (StringUtils.isNotBlank(this.password)) {
            factory.setPassword(this.password.trim());
        }
        // 心跳检测间隔（单位：秒）
        factory.setRequestedHeartbeat(30);
        // 可选：启用自动恢复，提高容错性
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);
        factory.setConnectionTimeout(5000);
        factory.setHandshakeTimeout(5000);
        factory.setChannelRpcTimeout(5000);

        Connection connection;

        if (addresses != null && addresses.length > 1) {
            connection = factory.newConnection(addresses);
        } else {
            factory.setHost(host);
            factory.setPort(port);
            connection = factory.newConnection();
        }

        connection.addShutdownListener((ShutdownSignalException cause) -> {
            log.debug(PROTOCOL_TEST, "连接关闭，原因: {}", cause.getMessage());
            if (cause.getReason() != null) {
                log.debug(PROTOCOL_TEST, "详细原因: {}", cause.getReason());
            }
        });

        return connection;
    }

    /**
     * 根据通配符绑定模式构造匹配的实际发送 RoutingKey
     * 例如 "*.orange.*" -> "quick.orange.fox"
     * 例如 "lazy.#" -> "lazy.pink.rabbit"
     * 无通配符时直接使用原 pattern
     */
    private String deriveConcreteRoutingKey(String pattern) {
        if (StringUtils.isBlank(pattern)) {
            return "quick.orange.fox";
        }
        String trimmed = pattern.trim();
        if (!trimmed.contains("*") && !trimmed.contains("#")) {
            return trimmed;
        }
        String[] parts = trimmed.split("\\.");
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            String part = parts[i];
            if ("*".equals(part)) {
                sb.append("quick");
            } else if ("#".equals(part)) {
                sb.append("pink.rabbit");
            } else {
                sb.append(part);
            }
            if (i < parts.length - 1) {
                sb.append(".");
            }
        }
        return sb.toString();
    }

    @Override
    public void defaulExchangeTest() {
        defaultExchangeTest();
    }

    @Override
    @TestCase(key = "aotDefaultExchangeTest", name = "AMQP 默认交换机路由", category = CaseCategory.AOT, poc = "POC 4.1",
            desc = "RabbitMQ 原生 client 发送到默认交换机并路由到同名队列", switchKey = "enabled-default-exchange-test", params = {
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num") })
    public void defaultExchangeTest() {
        refreshParams();
        long startTime = System.currentTimeMillis();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("url", url);
        params.put("virtualHost", virtualHost);
        params.put("username", username);
        params.put("queueName", queueName + "_default");
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", "defaultExchangeTest", params);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(msgNum);
        Connection connection = null;
        Channel channel = null;

        try {
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "建立 AMQP 连接 (vhost=" + virtualHost + ") 并声明默认队列...");
            connection = createConnection(this.virtualHost);
            channel = connection.createChannel();
            String defaultQueue = this.queueName + "_default";
            channel.queueDeclare(defaultQueue, true, false, false, null);

            // 清理历史残留脏消息
            try {
                AMQP.Queue.PurgeOk purgeOk = channel.queuePurge(defaultQueue);
                log.info(PROTOCOL_TEST, "队列 {} 已清空，清理残留消息 {} 条", defaultQueue, purgeOk.getMessageCount());
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "队列 {} 清空异常: {}", defaultQueue, e.getMessage());
            }

            // 创建消费者
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                String msgId = delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                        ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
                int curr = receivedCount.incrementAndGet();
                TestLogHelper.logReceive(log, PROTOCOL_TEST, curr, msgNum,
                        "DefaultConsumer", msgId, message, "queue=" + defaultQueue);
                latch.countDown();
            };

            channel.basicConsume(defaultQueue, true, deliverCallback, consumerTag -> {});

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向默认交换机投递 " + msgNum + " 条持久化消息...");
            for (int i = 1; i <= msgNum; i++) {
                Date date = new Date();
                String msgId = "amqp-def-" + i;
                String message = "AMQP协议默认交换机消息，num:" + i + ",time:" + date.getTime();
                AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                        .messageId(msgId)
                        .contentType("text/plain")
                        .deliveryMode(2) // 2=持久化消息
                        .build();
                channel.basicPublish("", defaultQueue, props, message.getBytes(StandardCharsets.UTF_8));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i, msgNum, msgId, message, "defaultExchange");
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待消费确认与消息完整性核验...");
            boolean completed = latch.await(Math.max(5000, msgNum * 200L), TimeUnit.MILLISECONDS);
            long duration = System.currentTimeMillis() - startTime;
            int totalReceived = receivedCount.get();
            boolean pass = totalReceived >= msgNum;

            String summary = String.format("AOT DefaultExchange 测试完成: 目标=%d条, 成功消费=%d条", msgNum, totalReceived);
            String detail = String.format("耗时=%dms, vhost=%s, queue=%s, 超时等待=%s", duration, virtualHost, defaultQueue, completed);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", pass, duration);
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error(PROTOCOL_TEST, "AMQP协议defaultExchange测试失败，vhost: <{}>, queue: <{}>", virtualHost, queueName, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", false,
                    "AMQP默认交换机测试异常: " + e.getMessage(), "vhost=" + virtualHost);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", false, duration);
            throw new RuntimeException("AMQP默认交换机测试失败", e);
        } finally {
            if (channel != null) {
                try { channel.close(); } catch (Exception ignored) {}
            }
            if (connection != null) {
                try { connection.close(); } catch (Exception ignored) {}
            }
        }
    }

    @Override
    @TestCase(key = "aotDirectExchangeTest", name = "AMQP 直连交换机路由", category = CaseCategory.AOT, poc = "POC 4.2",
            desc = "Direct Exchange 精准 routingKey 绑定路由", switchKey = "enabled-direct-exchange-test", params = {
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num"),
        @Param(key = "routingKey", cfg = "tlqcn.aot-test-config.routing-keys", fallback = "test.key") })
    public void directExchangeTest() {
        refreshParams();
        long startTime = System.currentTimeMillis();
        String directRoutingKey = (routingKeys != null && routingKeys.length > 0 && StringUtils.isNotBlank(routingKeys[0]))
                ? routingKeys[0].trim() : "direct_routing_key";

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("url", url);
        params.put("virtualHost", virtualHost);
        params.put("username", username);
        params.put("exchange", exchangeName + "_direct");
        params.put("queueName", queueName + "_direct");
        params.put("routingKey", directRoutingKey);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", "directExchangeTest", params);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(msgNum);
        Connection connection = null;
        Channel channel = null;

        try {
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "建立 AMQP 连接并声明 Direct 交换机与队列绑定...");
            connection = createConnection(this.virtualHost);

            String directQueue = this.queueName + "_direct";
            String directExchange = this.exchangeName + "_direct";

            channel = connection.createChannel();
            channel.basicQos(5);
            channel.exchangeDeclare(directExchange, "direct", true);
            channel.queueDeclare(directQueue, true, false, false, null);
            channel.queueBind(directQueue, directExchange, directRoutingKey);

            // 清理历史残留脏消息
            try {
                AMQP.Queue.PurgeOk purgeOk = channel.queuePurge(directQueue);
                log.info(PROTOCOL_TEST, "队列 {} 已清空，清理残留消息 {} 条", directQueue, purgeOk.getMessageCount());
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "队列 {} 清空异常: {}", directQueue, e.getMessage());
            }

            channel.confirmSelect();

            Channel finalChannel = channel;
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                try {
                    String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    String msgId = delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                            ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
                    int curr = receivedCount.incrementAndGet();
                    TestLogHelper.logReceive(log, PROTOCOL_TEST, curr, msgNum,
                            "DirectConsumer", msgId, message, "routingKey=" + directRoutingKey);
                    finalChannel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    latch.countDown();
                } catch (Exception e) {
                    try {
                        finalChannel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                    } catch (Exception ignored) {}
                    log.error(PROTOCOL_TEST, "AMQP directExchange 消息确认失败", e);
                }
            };

            channel.basicConsume(directQueue, false, deliverCallback, consumerTag -> {});

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 4, "向 Direct 交换机发送 " + msgNum + " 条带 RoutingKey<" + directRoutingKey + "> 的匹配消息...");
            for (int i = 1; i <= msgNum; i++) {
                Date date = new Date();
                String msgId = "amqp-dir-" + i;
                String message = "AMQP协议Direct消息，num:" + i + ",time:" + date.getTime();
                AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                        .messageId(msgId)
                        .contentType("text/plain")
                        .deliveryMode(2) // 2=持久化消息
                        .build();

                channel.basicPublish(directExchange, directRoutingKey, props, message.getBytes(StandardCharsets.UTF_8));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i, msgNum, msgId, message, "directExchange=" + directExchange);
                channel.waitForConfirmsOrDie(5000);
            }

            String unmatchedKey = directRoutingKey + "_unmatched";
            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 4, "向 Direct 交换机发送 2 条不匹配路由键 (RoutingKey=<" + unmatchedKey + ">) 进行反向否定校验...");
            for (int i = 1; i <= 2; i++) {
                String msgId = "amqp-dir-unmatched-" + i;
                String message = "AMQP协议Direct未匹配消息-" + i;
                AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                        .messageId(msgId)
                        .contentType("text/plain")
                        .deliveryMode(2)
                        .build();
                channel.basicPublish(directExchange, unmatchedKey, props, message.getBytes(StandardCharsets.UTF_8));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i, 2, msgId, message, "反向否定校验(预期丢弃)");
                channel.waitForConfirmsOrDie(5000);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 4, 4, "等待消费确认与精准路由核验...");
            boolean completed = latch.await(Math.max(5000, msgNum * 200L), TimeUnit.MILLISECONDS);
            Thread.sleep(500); // 观察是否有不匹配消息被误收
            long duration = System.currentTimeMillis() - startTime;
            int totalReceived = receivedCount.get();
            boolean pass = totalReceived == msgNum;

            String summary = String.format("AOT DirectExchange 测试完成: 匹配发送=%d条, 消费确认=%d条, 不匹配丢弃=2条", msgNum, totalReceived);
            String detail = String.format("耗时=%dms, vhost=%s, exchange=%s, routingKey=%s, unmatchedKey=%s", duration, virtualHost, directExchange, directRoutingKey, unmatchedKey);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", pass, duration);
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error(PROTOCOL_TEST, "AMQP协议directExchange测试失败，vhost: <{}>, exchange: <{}>", virtualHost, exchangeName, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", false,
                    "AMQP Direct交换机测试异常: " + e.getMessage(), "vhost=" + virtualHost);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", false, duration);
            throw new RuntimeException("AMQP Direct交换机测试失败", e);
        } finally {
            if (channel != null) {
                try { channel.close(); } catch (Exception ignored) {}
            }
            if (connection != null) {
                try { connection.close(); } catch (Exception ignored) {}
            }
        }
    }

    @Override
    @TestCase(key = "aotFanoutExchangeTest", name = "AMQP 广播交换机路由", category = CaseCategory.AOT, poc = "POC 4.3",
            desc = "Fanout Exchange 忽略路由键广播到所有绑定队列", switchKey = "enabled-fanout-exchange-test", params = {
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num") })
    public void fanoutExchangeTest() {
        refreshParams();
        long startTime = System.currentTimeMillis();
        String fanoutQueueA = this.queueName + "_fanout_a";
        String fanoutQueueB = this.queueName + "_fanout_b";
        String fanoutExchange = this.exchangeName + "_fanout";

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("url", url);
        params.put("virtualHost", virtualHost);
        params.put("username", username);
        params.put("exchange", fanoutExchange);
        params.put("queueA", fanoutQueueA);
        params.put("queueB", fanoutQueueB);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", "fanoutExchangeTest", params);

        AtomicInteger receivedCountA = new AtomicInteger(0);
        AtomicInteger receivedCountB = new AtomicInteger(0);
        CountDownLatch latchA = new CountDownLatch(msgNum);
        CountDownLatch latchB = new CountDownLatch(msgNum);
        Connection connection = null;
        Channel channel = null;

        try {
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "建立 AMQP 连接并声明 Fanout 交换机与 2 个独立广播队列绑定...");
            connection = createConnection(this.virtualHost);
            channel = connection.createChannel();
            channel.basicQos(5);
            channel.exchangeDeclare(fanoutExchange, "fanout", true);

            // 声明两个独立队列并同时绑定到该 Fanout 交换机
            channel.queueDeclare(fanoutQueueA, true, false, false, null);
            channel.queueDeclare(fanoutQueueB, true, false, false, null);
            channel.queueBind(fanoutQueueA, fanoutExchange, "");
            channel.queueBind(fanoutQueueB, fanoutExchange, "");

            // 清理历史残留脏消息
            try {
                AMQP.Queue.PurgeOk purgeA = channel.queuePurge(fanoutQueueA);
                AMQP.Queue.PurgeOk purgeB = channel.queuePurge(fanoutQueueB);
                log.info(PROTOCOL_TEST, "Fanout队列已清空: {}残留{}条, {}残留{}条",
                        fanoutQueueA, purgeA.getMessageCount(), fanoutQueueB, purgeB.getMessageCount());
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "Fanout队列清空异常: {}", e.getMessage());
            }

            channel.confirmSelect();

            Channel finalChannel = channel;
            // 消费者 A 监听队列 A
            channel.basicConsume(fanoutQueueA, false, (consumerTag, delivery) -> {
                try {
                    String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    String msgId = delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                            ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
                    int curr = receivedCountA.incrementAndGet();
                    TestLogHelper.logReceive(log, PROTOCOL_TEST, curr, msgNum,
                            "FanoutConsumer_A", msgId, message, "queue=" + fanoutQueueA);
                    finalChannel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    latchA.countDown();
                } catch (Exception e) {
                    try { finalChannel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true); } catch (Exception ignored) {}
                    log.error(PROTOCOL_TEST, "AMQP fanoutQueueA 消息确认失败", e);
                }
            }, consumerTag -> {});

            // 消费者 B 监听队列 B
            channel.basicConsume(fanoutQueueB, false, (consumerTag, delivery) -> {
                try {
                    String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    String msgId = delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                            ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
                    int curr = receivedCountB.incrementAndGet();
                    TestLogHelper.logReceive(log, PROTOCOL_TEST, curr, msgNum,
                            "FanoutConsumer_B", msgId, message, "queue=" + fanoutQueueB);
                    finalChannel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    latchB.countDown();
                } catch (Exception e) {
                    try { finalChannel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true); } catch (Exception ignored) {}
                    log.error(PROTOCOL_TEST, "AMQP fanoutQueueB 消息确认失败", e);
                }
            }, consumerTag -> {});

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Fanout 广播交换机投递 " + msgNum + " 条广播消息...");
            for (int i = 1; i <= msgNum; i++) {
                Date date = new Date();
                String msgId = "amqp-fan-" + i;
                String message = "AMQP协议Fanout广播消息，num:" + i + ",time:" + date.getTime();
                AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                        .messageId(msgId)
                        .contentType("text/plain")
                        .deliveryMode(2) // 2=持久化消息
                        .build();

                channel.basicPublish(fanoutExchange, "", props, message.getBytes(StandardCharsets.UTF_8));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i, msgNum, msgId, message, "fanoutExchange=" + fanoutExchange);
                channel.waitForConfirmsOrDie(5000);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待两个广播队列均完成全量消费确认...");
            boolean completedA = latchA.await(Math.max(5000, msgNum * 200L), TimeUnit.MILLISECONDS);
            boolean completedB = latchB.await(Math.max(5000, msgNum * 200L), TimeUnit.MILLISECONDS);
            long duration = System.currentTimeMillis() - startTime;
            int countA = receivedCountA.get();
            int countB = receivedCountB.get();
            int total = countA + countB;
            boolean pass = countA >= msgNum && countB >= msgNum;

            String summary = String.format("AOT FanoutExchange 广播测试完成: 发送=%d条, 队列A接收=%d条, 队列B接收=%d条 (总消费=%d条, 扇出系数=%.1fX)",
                    msgNum, countA, countB, total, msgNum > 0 ? (double) total / msgNum : 1.0);
            String detail = String.format("耗时=%dms, vhost=%s, exchange=%s, queueA=%s, queueB=%s, 等待结果=(A:%s, B:%s)",
                    duration, virtualHost, fanoutExchange, fanoutQueueA, fanoutQueueB, completedA, completedB);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", pass, duration);
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error(PROTOCOL_TEST, "AMQP协议fanoutExchange测试失败，vhost: <{}>, exchange: <{}>", virtualHost, exchangeName, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", false,
                    "AMQP Fanout交换机测试异常: " + e.getMessage(), "vhost=" + virtualHost);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", false, duration);
            throw new RuntimeException("AMQP Fanout交换机测试失败", e);
        } finally {
            if (channel != null) {
                try { channel.close(); } catch (Exception ignored) {}
            }
            if (connection != null) {
                try { connection.close(); } catch (Exception ignored) {}
            }
        }
    }

    @Override
    @TestCase(key = "aotTopicExchangeTest", name = "AMQP 通配符主题路由", category = CaseCategory.AOT, poc = "POC 4.4",
            desc = "Topic Exchange 基于 * 和 # 通配符模糊匹配路由", switchKey = "enabled-topic-exchange-test", params = {
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num"),
        @Param(key = "routingKey", cfg = "tlqcn.aot-test-config.routing-keys", fallback = "test.key") })
    public void topicExchangeTest() {
        refreshParams();
        long startTime = System.currentTimeMillis();
        String[] effectiveKeys = (routingKeys != null && routingKeys.length > 0)
                ? routingKeys : new String[]{"*.orange.*", "lazy.#", "quick.brown.fox"};
        String patternToTest = effectiveKeys[0].trim();
        String matchedKey = deriveConcreteRoutingKey(patternToTest);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("url", url);
        params.put("virtualHost", virtualHost);
        params.put("username", username);
        params.put("exchange", exchangeName + "_topic");
        params.put("queueName", queueName + "_topic");
        params.put("routingKeys", String.join(",", effectiveKeys));
        params.put("boundPattern", patternToTest);
        params.put("publishRoutingKey", matchedKey);
        params.put("msgNum", msgNum);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", "topicExchangeTest", params);

        AtomicInteger receivedCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(msgNum);
        Connection connection = null;
        Channel channel = null;

        try {
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "建立 AMQP 连接并声明 Topic 交换机与多通配符键绑定...");
            connection = createConnection(this.virtualHost);

            String topicQueue = this.queueName + "_topic";
            String topicExchange = this.exchangeName + "_topic";

            channel = connection.createChannel();
            channel.basicQos(5);
            channel.exchangeDeclare(topicExchange, "topic", true);
            channel.queueDeclare(topicQueue, true, false, false, null);

            // 清理历史残留脏消息
            try {
                AMQP.Queue.PurgeOk purgeOk = channel.queuePurge(topicQueue);
                log.info(PROTOCOL_TEST, "队列 {} 已清空，清理残留消息 {} 条", topicQueue, purgeOk.getMessageCount());
            } catch (Exception e) {
                log.warn(PROTOCOL_TEST, "队列 {} 清空异常: {}", topicQueue, e.getMessage());
            }

            for (String routingKey : effectiveKeys) {
                channel.queueBind(topicQueue, topicExchange, routingKey.trim());
            }
            channel.confirmSelect();

            Channel finalChannel = channel;
            DeliverCallback deliverCallback = (consumerTag, delivery) -> {
                try {
                    String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    String msgId = delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                            ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
                    int curr = receivedCount.incrementAndGet();
                    TestLogHelper.logReceive(log, PROTOCOL_TEST, curr, msgNum,
                            "TopicConsumer", msgId, message, "routingKey=" + delivery.getEnvelope().getRoutingKey());
                    finalChannel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    latch.countDown();
                } catch (Exception e) {
                    try {
                        finalChannel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
                    } catch (Exception ignored) {}
                    log.error(PROTOCOL_TEST, "AMQP topicExchange 消息确认失败", e);
                }
            };

            channel.basicConsume(topicQueue, false, deliverCallback, consumerTag -> {});

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "向 Topic 交换机发送 " + msgNum + " 条匹配通配符模式 <" + patternToTest + "> 的实体消息 (RoutingKey=<" + matchedKey + ">)...");
            for (int i = 1; i <= msgNum; i++) {
                Date date = new Date();
                String msgId = "amqp-top-" + i;
                String message = "AMQP协议Topic消息，num:" + i + ",time:" + date.getTime();
                AMQP.BasicProperties props = new AMQP.BasicProperties.Builder()
                        .messageId(msgId)
                        .contentType("text/plain")
                        .deliveryMode(2) // 2=持久化消息
                        .build();

                channel.basicPublish(topicExchange, matchedKey, props, message.getBytes(StandardCharsets.UTF_8));
                TestLogHelper.logSend(log, PROTOCOL_TEST, i, msgNum, msgId, message, "routingKey=" + matchedKey);
                channel.waitForConfirmsOrDie(5000);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "等待 Topic 通配符消费确认与消息核验...");
            boolean completed = latch.await(Math.max(5000, msgNum * 200L), TimeUnit.MILLISECONDS);
            long duration = System.currentTimeMillis() - startTime;
            int totalReceived = receivedCount.get();
            boolean pass = totalReceived >= msgNum;

            String summary = String.format("AOT TopicExchange 测试完成: 目标=%d条, 成功消费=%d条", msgNum, totalReceived);
            String detail = String.format("耗时=%dms, vhost=%s, exchange=%s, boundPattern=%s, publishKey=%s", duration, virtualHost, topicExchange, patternToTest, matchedKey);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", pass, summary, detail);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", pass, duration);
        } catch (Exception e) {
            long duration = System.currentTimeMillis() - startTime;
            log.error(PROTOCOL_TEST, "AMQP协议topicExchange测试失败，vhost: <{}>, exchange: <{}>", virtualHost, exchangeName, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", false,
                    "AMQP Topic交换机测试异常: " + e.getMessage(), "vhost=" + virtualHost);
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", false, duration);
            throw new RuntimeException("AMQP Topic交换机测试失败", e);
        } finally {
            if (channel != null) {
                try { channel.close(); } catch (Exception ignored) {}
            }
            if (connection != null) {
                try { connection.close(); } catch (Exception ignored) {}
            }
        }
    }
}