package com.tongtech.cntest.service;

import com.rabbitmq.client.*;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.WaitHelper;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * AMQP 协议用例。每个用例自建 Connection / Channel，用例结束后关闭；参数全部来自 {@link CaseParams}
 * （密码除外，直接读取配置，避免出现在用例参数列表中）。
 */
@Service
public class AotTestServiceImpl {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private static final int DEFAULT_PORT = 5672;

    /** 队列消费等待：max(5000ms, msgNum × 200ms) */
    private static final long MIN_WAIT_MS = 5000;
    private static final long PER_MSG_WAIT_MS = 200;

    /** publisher confirm 等待上限：broker 既不回 ack 也不回 nack 即判定为未确认 */
    private static final long CONFIRM_TIMEOUT_MS = 5000;

    /** 资源优雅关闭的最长等待；超过即视为 broker 连接卡死，强制中断连接 */
    private static final long CLOSE_TIMEOUT_MS = 3000;

    private static final ExecutorService CLOSE_EXECUTOR = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "amqp-resource-close");
        t.setDaemon(true);
        return t;
    });

    private final TlqcnProperties tlqcnProperties;

    public AotTestServiceImpl(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
    }

    /** 解析后的 broker 地址：单节点走 host/port，多节点走 Address 列表（客户端自动选择可用节点） */
    private record Endpoint(String host, int port, Address[] addresses) {
        boolean multiNode() {
            return addresses != null && addresses.length > 1;
        }
    }

    /** 支持 "host:port" 或 "amqp://host:port" / "tcp://host:port"，多节点逗号分隔（每个节点独立去前缀） */
    static Endpoint parseEndpoint(String url) {
        String cleanUrl = url == null ? "" : url.trim();
        Address[] addresses = Arrays.stream(cleanUrl.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(s -> {
                    String item = s;
                    if (item.startsWith("amqp://")) {
                        item = item.substring("amqp://".length());
                    } else if (item.startsWith("amqps://")) {
                        item = item.substring("amqps://".length());
                    } else if (item.startsWith("tcp://")) {
                        item = item.substring("tcp://".length());
                    }
                    int slash = item.indexOf('/');
                    if (slash >= 0) {
                        item = item.substring(0, slash);
                    }
                    int colon = item.lastIndexOf(':');
                    if (colon > 0 && colon + 1 < item.length()) {
                        return new Address(item.substring(0, colon).trim(),
                                Integer.parseInt(item.substring(colon + 1).trim()));
                    }
                    return new Address(item.trim(), DEFAULT_PORT);
                })
                .toArray(Address[]::new);
        if (addresses.length == 0) {
            return new Endpoint("", DEFAULT_PORT, null);
        }
        if (addresses.length == 1) {
            return new Endpoint(addresses[0].getHost(), addresses[0].getPort(), null);
        }
        return new Endpoint(null, 0, addresses);
    }

    private Connection createConnection(Endpoint endpoint, String virtualHost, String username) throws IOException, TimeoutException {
        ConnectionFactory factory = new ConnectionFactory();
        if (StringUtils.isNotBlank(virtualHost)) {
            factory.setVirtualHost(virtualHost);
        }
        if (StringUtils.isNotBlank(username)) {
            factory.setUsername(username.trim());
        }
        String password = tlqcnProperties.getAotTestConfig() != null ? tlqcnProperties.getAotTestConfig().getPassword() : null;
        if (StringUtils.isNotBlank(password)) {
            factory.setPassword(password.trim());
        }
        factory.setRequestedHeartbeat(30);
        factory.setAutomaticRecoveryEnabled(true);
        factory.setNetworkRecoveryInterval(5000);
        factory.setConnectionTimeout(5000);
        factory.setHandshakeTimeout(5000);
        // broker 不回包时避免 RPC 无限阻塞
        factory.setChannelRpcTimeout(5000);

        Connection connection;
        if (endpoint.multiNode()) {
            connection = factory.newConnection(endpoint.addresses());
        } else {
            factory.setHost(endpoint.host());
            factory.setPort(endpoint.port());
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
     * 有上限的关闭：优雅关闭最多等待 {@link #CLOSE_TIMEOUT_MS}，超时说明 broker 连接卡死（关闭请求得不到回包），
     * 此时先中断所属连接以唤醒被阻塞的关闭请求，再强制中断该资源，避免用例被关闭动作拖到看门狗。
     *
     * @param owner 该资源所属的连接；关闭连接本身时传入连接
     */
    private static void closeQuietly(AutoCloseable closeable, String name, Connection owner) {
        if (closeable == null) {
            return;
        }
        Future<?> closeTask = CLOSE_EXECUTOR.submit(() -> {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // 关闭阶段的异常不参与判定，由调用方按超时策略处理
            }
        });
        try {
            closeTask.get(CLOSE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            log.warn(PROTOCOL_TEST, "AMQP 资源 {} 优雅关闭超时（{}ms），判定 broker 连接卡死，强制中断", name, CLOSE_TIMEOUT_MS);
            abortQuietly(owner != null ? owner : closeable, name);
        }
    }

    /**
     * 强制中断连接：不等待服务端回包。
     * 必须用带超时的 {@code abort(timeout)}：无参 {@code abort()} 内部是无超时且不可中断的等待，
     * 连接卡死时会一直等下去；带超时的版本超时后直接关闭 socket，阻塞在 close 上等待回包的线程会随之被唤醒。
     */
    private static void abortQuietly(AutoCloseable closeable, String name) {
        try {
            if (closeable instanceof Connection connection) {
                connection.abort((int) CLOSE_TIMEOUT_MS);
            } else if (closeable instanceof Channel channel) {
                channel.getConnection().abort((int) CLOSE_TIMEOUT_MS);
            }
        } catch (Exception e) {
            log.warn(PROTOCOL_TEST, "AMQP 资源强制中断异常, {}: {}", name, e.toString());
        }
    }

    /** 清理队列历史残留消息，便于按批次精确计数 */
    private static void purgeQuietly(Channel channel, String queue) {
        try {
            AMQP.Queue.PurgeOk purgeOk = channel.queuePurge(queue);
            log.info(PROTOCOL_TEST, "队列 {} 已清空，清理残留消息 {} 条", queue, purgeOk.getMessageCount());
        } catch (Exception e) {
            log.warn(PROTOCOL_TEST, "队列 {} 清空异常: {}", queue, e.toString());
        }
    }

    private static AMQP.BasicProperties persistentProps(String msgId) {
        return new AMQP.BasicProperties.Builder()
                .messageId(msgId)
                .contentType("text/plain")
                .deliveryMode(2)
                .build();
    }

    private static String messageIdOf(Delivery delivery) {
        return delivery.getProperties() != null && delivery.getProperties().getMessageId() != null
                ? delivery.getProperties().getMessageId() : "tag-" + delivery.getEnvelope().getDeliveryTag();
    }

    private static long waitMs(int msgNum) {
        return Math.max(MIN_WAIT_MS, msgNum * PER_MSG_WAIT_MS);
    }

    /** 基本消费回调：先执行手动 ack，确认成功后再计数，防止 ack 失败仍误判通过 */
    private static DeliverCallback countingConsumer(CaseTemplate.Scope scope, String name, int expected, AtomicInteger counter,
            boolean autoAck, Channel channel) {
        return (consumerTag, delivery) -> {
            try {
                String message = new String(delivery.getBody(), StandardCharsets.UTF_8);
                if (!autoAck) {
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                }
                int curr = counter.incrementAndGet();
                scope.receive(curr, expected, name, messageIdOf(delivery), message,
                        "routingKey=" + delivery.getEnvelope().getRoutingKey());
            } catch (Exception e) {
                log.error(PROTOCOL_TEST, "AMQP {} 消息确认失败", name, e);
            }
        };
    }

    /**
     * 根据通配符绑定模式构造匹配的实际发送 RoutingKey
     * 例如 "*.orange.*" -> "quick.orange.fox"；"lazy.#" -> "lazy.pink.rabbit"；无通配符时直接使用原 pattern
     */
    static String deriveConcreteRoutingKey(String pattern) {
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

    /** routing-keys 配置按逗号拆分；为空时返回空数组 */
    private static String[] splitRoutingKeys(String routingKeys) {
        if (StringUtils.isBlank(routingKeys)) {
            return new String[0];
        }
        return Arrays.stream(routingKeys.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toArray(String[]::new);
    }

    /** Direct 用例使用 routing-keys 的第一个键；为空时用默认键 */
    private static String firstRoutingKey(CaseParams p) {
        String[] keys = splitRoutingKeys(p.getString("routingKey", ""));
        return keys.length > 0 ? keys[0] : "direct_routing_key";
    }

    @TestCase(key = "aotDefaultExchangeTest", name = "AMQP 默认交换机路由", category = CaseCategory.AOT, poc = "POC 4.1",
            desc = "RabbitMQ 原生 client 发送到默认交换机并路由到同名队列", switchKey = "enabled-default-exchange-test", params = {
        @Param(key = "url", cfg = "tlqcn.aot-test-config.url"),
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num") })
    public void defaultExchangeTest(CaseParams p) {
        String virtualHost = p.getString("virtualHost", "/");
        String username = p.getString("username", "guest");
        String defaultQueue = p.getString("queue", "") + "_default";
        int msgNum = p.getInt("msgNum", 0);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("queueName", defaultQueue);
        CaseTemplate.run(log, PROTOCOL_TEST, "AOT-1", "AMQP协议-默认交换机路由", "defaultExchangeTest", params, scope -> {
            Connection connection = null;
            Channel pubChannel = null;
            Channel consChannel = null;
            try {
                scope.step(1, 3, "建立 AMQP 连接 (vhost=" + virtualHost + ") 并声明默认队列...");
                connection = createConnection(parseEndpoint(p.getString("url", "")), virtualHost, username);
                pubChannel = connection.createChannel();
                consChannel = connection.createChannel();
                pubChannel.queueDeclare(defaultQueue, true, false, false, null);
                purgeQuietly(pubChannel, defaultQueue);

                AtomicInteger receivedCount = new AtomicInteger(0);
                consChannel.basicConsume(defaultQueue, true,
                        countingConsumer(scope, "DefaultConsumer", msgNum, receivedCount, true, consChannel),
                        consumerTag -> { });

                // 默认交换机没有显式绑定，必须用 confirm + mandatory 才能判定 broker 是否真的接收并路由了消息：
                // 不可路由时 broker 应回 basic.return（312 NO_ROUTE），confirm 模式必须回 ack / nack；
                // 普通 publish 没有任何回执，broker 不投递时只能等到超时才知道
                AtomicInteger returnedCount = new AtomicInteger(0);
                pubChannel.confirmSelect();
                pubChannel.addReturnListener((replyCode, replyText, exchange, routingKey, properties, body) -> {
                    returnedCount.incrementAndGet();
                    log.info(PROTOCOL_TEST, "   [broker 退回] routingKey={}, replyCode={} {}", routingKey, replyCode, replyText);
                });

                scope.step(2, 3, "开启 confirm + mandatory，向默认交换机投递 " + msgNum + " 条持久化消息...");
                for (int i = 1; i <= msgNum; i++) {
                    String msgId = "amqp-def-" + i;
                    String message = "AMQP协议默认交换机消息，num:" + i + ",time:" + System.currentTimeMillis();
                    pubChannel.basicPublish("", defaultQueue, true, persistentProps(msgId), message.getBytes(StandardCharsets.UTF_8));
                    scope.send(i, msgNum, msgId, message, "defaultExchange(mandatory)");
                }

                scope.step(3, 3, "等待 broker 确认（最长 " + CONFIRM_TIMEOUT_MS + "ms）并核验消费完整性...");
                String failReason = null;
                try {
                    if (!pubChannel.waitForConfirms(CONFIRM_TIMEOUT_MS)) {
                        failReason = CONFIRM_TIMEOUT_MS + "ms 内未收到 broker 的 publisher confirm（broker 未确认接收消息）";
                    }
                } catch (java.util.concurrent.TimeoutException e) {
                    failReason = CONFIRM_TIMEOUT_MS + "ms 内未收到 broker 的 publisher confirm（broker 未确认接收消息）";
                } catch (Exception e) {
                    failReason = "等待 publisher confirm 异常: " + e;
                }
                int totalReturned = returnedCount.get();
                if (failReason == null && totalReturned > 0) {
                    failReason = "broker 退回 " + totalReturned + " 条消息（basic.return，默认交换机未按队列名投递）";
                }
                // broker 未确认时连接通常已卡死，不再空等消费
                boolean completed = failReason == null && WaitHelper.await(() -> receivedCount.get() >= msgNum, waitMs(msgNum));
                int totalReceived = receivedCount.get();
                boolean pass = msgNum > 0 && failReason == null && totalReceived == msgNum;
                String summary = String.format("AMQP 默认交换机路由验证%s: 目标=%d条, 成功消费=%d条, broker确认=%s, 被退回=%d条",
                        pass ? "通过" : "未达预期", msgNum, totalReceived, failReason == null ? "已确认" : "未确认", totalReturned);
                String detail = String.format("耗时=%dms, vhost=%s, queue=%s, 等待完成=%s", scope.elapsedMs(), virtualHost, defaultQueue, completed);
                if (failReason != null) {
                    detail = "失败原因: " + failReason + " | " + detail;
                }
                return scope.verdict(pass, summary, detail);
            } finally {
                closeQuietly(consChannel, "ConsumeChannel", connection);
                closeQuietly(pubChannel, "PublishChannel", connection);
                closeQuietly(connection, "Connection", connection);
            }
        });
    }

    @TestCase(key = "aotDirectExchangeTest", name = "AMQP 直连交换机路由", category = CaseCategory.AOT, poc = "POC 4.2",
            desc = "Direct Exchange 精准 routingKey 绑定路由", switchKey = "enabled-direct-exchange-test", params = {
        @Param(key = "url", cfg = "tlqcn.aot-test-config.url"),
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num"),
        @Param(key = "routingKey", cfg = "tlqcn.aot-test-config.routing-keys", fallback = "direct_routing_key") })
    public void directExchangeTest(CaseParams p) {
        String virtualHost = p.getString("virtualHost", "/");
        String username = p.getString("username", "guest");
        String directRoutingKey = firstRoutingKey(p);
        String directQueue = p.getString("queue", "") + "_direct";
        String directExchange = p.getString("exchange", "") + "_direct";
        int msgNum = p.getInt("msgNum", 0);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("exchange", directExchange);
        params.put("queueName", directQueue);
        params.put("routingKey", directRoutingKey);
        CaseTemplate.run(log, PROTOCOL_TEST, "AOT-2", "AMQP协议-Direct交换机精准路由", "directExchangeTest", params, scope -> {
            Connection connection = null;
            Channel pubChannel = null;
            Channel consChannel = null;
            try {
                scope.step(1, 4, "建立 AMQP 连接并声明 Direct 交换机与队列绑定...");
                connection = createConnection(parseEndpoint(p.getString("url", "")), virtualHost, username);
                pubChannel = connection.createChannel();
                consChannel = connection.createChannel();
                consChannel.basicQos(5);
                pubChannel.exchangeDeclare(directExchange, "direct", true);
                pubChannel.queueDeclare(directQueue, true, false, false, null);
                pubChannel.queueBind(directQueue, directExchange, directRoutingKey);
                purgeQuietly(pubChannel, directQueue);
                pubChannel.confirmSelect();
                final Channel cch = consChannel;

                AtomicInteger receivedCount = new AtomicInteger(0);
                consChannel.basicConsume(directQueue, false,
                        countingConsumer(scope, "DirectConsumer", msgNum, receivedCount, false, cch), consumerTag -> { });

                scope.step(2, 4, "向 Direct 交换机发送 " + msgNum + " 条带 RoutingKey<" + directRoutingKey + "> 的匹配消息...");
                for (int i = 1; i <= msgNum; i++) {
                    String msgId = "amqp-dir-" + i;
                    String message = "AMQP协议Direct消息，num:" + i + ",time:" + System.currentTimeMillis();
                    pubChannel.basicPublish(directExchange, directRoutingKey, persistentProps(msgId), message.getBytes(StandardCharsets.UTF_8));
                    scope.send(i, msgNum, msgId, message, "directExchange=" + directExchange);
                    pubChannel.waitForConfirmsOrDie(5000);
                }

                String unmatchedKey = directRoutingKey + "_unmatched";
                scope.step(3, 4, "向 Direct 交换机发送 2 条不匹配路由键 (RoutingKey=<" + unmatchedKey + ">) 进行反向否定校验...");
                for (int i = 1; i <= 2; i++) {
                    String msgId = "amqp-dir-unmatched-" + i;
                    String message = "AMQP协议Direct未匹配消息-" + i;
                    pubChannel.basicPublish(directExchange, unmatchedKey, persistentProps(msgId), message.getBytes(StandardCharsets.UTF_8));
                    scope.send(i, 2, msgId, message, "反向否定校验(预期丢弃)");
                    pubChannel.waitForConfirmsOrDie(5000);
                }

                scope.step(4, 4, "等待消费确认与精准路由核验...");
                boolean completed = WaitHelper.await(() -> receivedCount.get() >= msgNum, waitMs(msgNum));
                // 观察窗口：确认不匹配消息没有被误投递
                Thread.sleep(500);
                int totalReceived = receivedCount.get();
                // 严格相等：多收说明不匹配路由被误投递，少收说明路由丢失
                boolean pass = msgNum > 0 && totalReceived == msgNum;
                String summary = String.format("AMQP Direct 路由验证%s: 匹配发送=%d条, 消费确认=%d条, 不匹配丢弃=2条",
                        pass ? "通过" : "未达预期", msgNum, totalReceived);
                return scope.verdict(pass, summary, String.format("耗时=%dms, vhost=%s, exchange=%s, routingKey=%s, unmatchedKey=%s, 等待完成=%s",
                        scope.elapsedMs(), virtualHost, directExchange, directRoutingKey, unmatchedKey, completed));
            } finally {
                closeQuietly(consChannel, "ConsumeChannel", connection);
                closeQuietly(pubChannel, "PublishChannel", connection);
                closeQuietly(connection, "Connection", connection);
            }
        });
    }

    @TestCase(key = "aotFanoutExchangeTest", name = "AMQP 广播交换机路由", category = CaseCategory.AOT, poc = "POC 4.3",
            desc = "Fanout Exchange 忽略路由键广播到所有绑定队列", switchKey = "enabled-fanout-exchange-test", params = {
        @Param(key = "url", cfg = "tlqcn.aot-test-config.url"),
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num") })
    public void fanoutExchangeTest(CaseParams p) {
        String virtualHost = p.getString("virtualHost", "/");
        String username = p.getString("username", "guest");
        String fanoutQueueA = p.getString("queue", "") + "_fanout_a";
        String fanoutQueueB = p.getString("queue", "") + "_fanout_b";
        String fanoutExchange = p.getString("exchange", "") + "_fanout";
        int msgNum = p.getInt("msgNum", 0);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("exchange", fanoutExchange);
        params.put("queueA", fanoutQueueA);
        params.put("queueB", fanoutQueueB);
        CaseTemplate.run(log, PROTOCOL_TEST, "AOT-3", "AMQP协议-Fanout广播交换机扇出路由", "fanoutExchangeTest", params, scope -> {
            Connection connection = null;
            Channel pubChannel = null;
            Channel consChannelA = null;
            Channel consChannelB = null;
            try {
                scope.step(1, 3, "建立 AMQP 连接并声明 Fanout 交换机与 2 个独立广播队列绑定...");
                connection = createConnection(parseEndpoint(p.getString("url", "")), virtualHost, username);
                pubChannel = connection.createChannel();
                consChannelA = connection.createChannel();
                consChannelB = connection.createChannel();
                consChannelA.basicQos(5);
                consChannelB.basicQos(5);
                pubChannel.exchangeDeclare(fanoutExchange, "fanout", true);
                pubChannel.queueDeclare(fanoutQueueA, true, false, false, null);
                pubChannel.queueDeclare(fanoutQueueB, true, false, false, null);
                pubChannel.queueBind(fanoutQueueA, fanoutExchange, "");
                pubChannel.queueBind(fanoutQueueB, fanoutExchange, "");
                purgeQuietly(pubChannel, fanoutQueueA);
                purgeQuietly(pubChannel, fanoutQueueB);
                pubChannel.confirmSelect();
                final Channel chA = consChannelA;
                final Channel chB = consChannelB;

                AtomicInteger receivedCountA = new AtomicInteger(0);
                AtomicInteger receivedCountB = new AtomicInteger(0);
                consChannelA.basicConsume(fanoutQueueA, false, countingConsumer(scope, "FanoutConsumer_A", msgNum, receivedCountA, false, chA),
                        consumerTag -> { });
                consChannelB.basicConsume(fanoutQueueB, false, countingConsumer(scope, "FanoutConsumer_B", msgNum, receivedCountB, false, chB),
                        consumerTag -> { });

                scope.step(2, 3, "向 Fanout 广播交换机投递 " + msgNum + " 条广播消息...");
                for (int i = 1; i <= msgNum; i++) {
                    String msgId = "amqp-fan-" + i;
                    String message = "AMQP协议Fanout广播消息，num:" + i + ",time:" + System.currentTimeMillis();
                    pubChannel.basicPublish(fanoutExchange, "", persistentProps(msgId), message.getBytes(StandardCharsets.UTF_8));
                    scope.send(i, msgNum, msgId, message, "fanoutExchange=" + fanoutExchange);
                    pubChannel.waitForConfirmsOrDie(5000);
                }

                scope.step(3, 3, "等待两个广播队列均完成全量消费确认...");
                boolean completed = WaitHelper.await(() -> receivedCountA.get() >= msgNum && receivedCountB.get() >= msgNum,
                        waitMs(msgNum));
                int countA = receivedCountA.get();
                int countB = receivedCountB.get();
                // 严格相等：每个队列恰好收到全部消息才算扇出正确
                boolean pass = msgNum > 0 && countA == msgNum && countB == msgNum;
                String summary = String.format("AMQP Fanout 广播验证%s: 发送=%d条, 队列A接收=%d条, 队列B接收=%d条 (总消费=%d条, 扇出系数=%.1fX)",
                        pass ? "通过" : "未达预期", msgNum, countA, countB, countA + countB,
                        msgNum > 0 ? (double) (countA + countB) / msgNum : 1.0);
                return scope.verdict(pass, summary, String.format("耗时=%dms, vhost=%s, exchange=%s, queueA=%s, queueB=%s, 等待完成=%s",
                        scope.elapsedMs(), virtualHost, fanoutExchange, fanoutQueueA, fanoutQueueB, completed));
            } finally {
                closeQuietly(consChannelA, "ConsumeChannelA", connection);
                closeQuietly(consChannelB, "ConsumeChannelB", connection);
                closeQuietly(pubChannel, "PublishChannel", connection);
                closeQuietly(connection, "Connection", connection);
            }
        });
    }

    @TestCase(key = "aotTopicExchangeTest", name = "AMQP 通配符主题路由", category = CaseCategory.AOT, poc = "POC 4.4",
            desc = "Topic Exchange 基于 * 和 # 通配符模糊匹配路由", switchKey = "enabled-topic-exchange-test", params = {
        @Param(key = "url", cfg = "tlqcn.aot-test-config.url"),
        @Param(key = "virtualHost", cfg = "tlqcn.aot-test-config.virtual-host", fallback = "/"),
        @Param(key = "username", cfg = "tlqcn.aot-test-config.username", fallback = "guest"),
        @Param(key = "exchange", cfg = "tlqcn.aot-test-config.exchange-name"),
        @Param(key = "queue", cfg = "tlqcn.aot-test-config.queue-name"),
        @Param(key = "msgNum", cfg = "tlqcn.aot-test-config.msg-num"),
        @Param(key = "routingKeys", cfg = "tlqcn.aot-test-config.routing-keys", fallback = "*.orange.*,lazy.#,quick.brown.fox") })
    public void topicExchangeTest(CaseParams p) {
        String virtualHost = p.getString("virtualHost", "/");
        String username = p.getString("username", "guest");
        String[] effectiveKeys = splitRoutingKeys(p.getString("routingKeys", ""));
        if (effectiveKeys.length == 0) {
            effectiveKeys = new String[] {"*.orange.*", "lazy.#", "quick.brown.fox"};
        }
        // 优先挑选包含 * 或 # 的通配符模式，确保默认配置下真正覆盖通配符路由匹配
        String patternToTest = Arrays.stream(effectiveKeys)
                .map(String::trim)
                .filter(k -> k.contains("*") || k.contains("#"))
                .findFirst()
                .orElse(effectiveKeys[0].trim());
        String matchedKey = deriveConcreteRoutingKey(patternToTest);
        String topicQueue = p.getString("queue", "") + "_topic";
        String topicExchange = p.getString("exchange", "") + "_topic";
        int msgNum = p.getInt("msgNum", 0);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("exchange", topicExchange);
        params.put("queueName", topicQueue);
        params.put("routingKeys", String.join(",", effectiveKeys));
        params.put("boundPattern", patternToTest);
        params.put("publishRoutingKey", matchedKey);
        final String[] bindKeys = effectiveKeys;
        CaseTemplate.run(log, PROTOCOL_TEST, "AOT-4", "AMQP协议-Topic通配符主题路由", "topicExchangeTest", params, scope -> {
            Connection connection = null;
            Channel pubChannel = null;
            Channel consChannel = null;
            try {
                scope.step(1, 3, "建立 AMQP 连接并声明 Topic 交换机与多通配符键绑定...");
                connection = createConnection(parseEndpoint(p.getString("url", "")), virtualHost, username);
                pubChannel = connection.createChannel();
                consChannel = connection.createChannel();
                consChannel.basicQos(5);
                pubChannel.exchangeDeclare(topicExchange, "topic", true);
                pubChannel.queueDeclare(topicQueue, true, false, false, null);
                purgeQuietly(pubChannel, topicQueue);
                for (String routingKey : bindKeys) {
                    pubChannel.queueBind(topicQueue, topicExchange, routingKey.trim());
                }
                pubChannel.confirmSelect();
                final Channel cch = consChannel;

                AtomicInteger receivedCount = new AtomicInteger(0);
                consChannel.basicConsume(topicQueue, false, countingConsumer(scope, "TopicConsumer", msgNum, receivedCount, false, cch),
                        consumerTag -> { });

                scope.step(2, 3, "向 Topic 交换机发送 " + msgNum + " 条匹配通配符模式 <" + patternToTest + "> 的实体消息 (RoutingKey=<" + matchedKey + ">)...");
                for (int i = 1; i <= msgNum; i++) {
                    String msgId = "amqp-top-" + i;
                    String message = "AMQP协议Topic消息，num:" + i + ",time:" + System.currentTimeMillis();
                    pubChannel.basicPublish(topicExchange, matchedKey, persistentProps(msgId), message.getBytes(StandardCharsets.UTF_8));
                    scope.send(i, msgNum, msgId, message, "routingKey=" + matchedKey);
                    pubChannel.waitForConfirmsOrDie(5000);
                }

                scope.step(3, 3, "等待 Topic 通配符消费确认与消息核验...");
                boolean completed = WaitHelper.await(() -> receivedCount.get() >= msgNum, waitMs(msgNum));
                int totalReceived = receivedCount.get();
                boolean pass = msgNum > 0 && totalReceived == msgNum;
                String summary = String.format("AMQP Topic 通配符路由验证%s: 目标=%d条, 成功消费=%d条",
                        pass ? "通过" : "未达预期", msgNum, totalReceived);
                return scope.verdict(pass, summary, String.format("耗时=%dms, vhost=%s, exchange=%s, boundPattern=%s, publishKey=%s, 等待完成=%s",
                        scope.elapsedMs(), virtualHost, topicExchange, patternToTest, matchedKey, completed));
            } finally {
                closeQuietly(consChannel, "ConsumeChannel", connection);
                closeQuietly(pubChannel, "PublishChannel", connection);
                closeQuietly(connection, "Connection", connection);
            }
        });
    }
}
