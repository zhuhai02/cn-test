package com.tongtech.cntest.service;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.ConnectivityItem;
import com.tongtech.cntest.model.ConnectivityReport;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.net.*;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;

/**
 * 多协议网络端口与集群端点连通性预检服务
 */
@Slf4j
@Service
public class ConnectivityService {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int DEFAULT_TIMEOUT_MS = 2000;

    private final TlqcnProperties tlqcnProperties;
    private final ExecutorService checkExecutor;

    @Autowired
    public ConnectivityService(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        this.checkExecutor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "connectivity-probe");
            t.setDaemon(true);
            return t;
        });
    }

    @PreDestroy
    public void destroy() {
        if (this.checkExecutor != null) {
            this.checkExecutor.shutdownNow();
        }
    }

    /**
     * 执行全量多协议端点连通性探测
     */
    public ConnectivityReport checkAll() {
        return checkAll(DEFAULT_TIMEOUT_MS);
    }

    /**
     * 执行全量多协议端点连通性探测（指定超时时间）
     */
    public ConnectivityReport checkAll(int timeoutMs) {
        long startTime = System.currentTimeMillis();
        List<EndpointTask> tasks = collectConfiguredEndpoints();

        List<CompletableFuture<ConnectivityItem>> futures = new ArrayList<>();
        for (EndpointTask task : tasks) {
            futures.add(CompletableFuture.supplyAsync(() -> probeEndpoint(task, timeoutMs), checkExecutor));
        }

        List<ConnectivityItem> items = new ArrayList<>();
        int reachable = 0;
        int unreachable = 0;
        int notConfigured = 0;

        for (CompletableFuture<ConnectivityItem> future : futures) {
            try {
                ConnectivityItem item = future.get(timeoutMs + 1000L, TimeUnit.MILLISECONDS);
                items.add(item);
                if (item.getHost() == null || item.getHost().isBlank()) {
                    notConfigured++;
                } else if (item.isReachable()) {
                    reachable++;
                } else {
                    unreachable++;
                }
            } catch (Exception e) {
                log.warn("探测端点等待异常: {}", e.getMessage());
            }
        }

        long duration = System.currentTimeMillis() - startTime;

        return ConnectivityReport.builder()
                .total(items.size())
                .reachable(reachable)
                .unreachable(unreachable)
                .notConfigured(notConfigured)
                .checkDurationMs(duration)
                .checkTime(LocalDateTime.now().format(FORMATTER))
                .items(items)
                .build();
    }

    /**
     * 单端点直接探测（支持通过 host+port 或 rawUrl）
     */
    public ConnectivityItem probeSingle(String host, Integer port, String url, Integer timeoutMs) {
        int timeout = (timeoutMs != null && timeoutMs > 0) ? timeoutMs : DEFAULT_TIMEOUT_MS;
        String raw = url;
        String targetHost = host;
        int targetPort = (port != null && port > 0) ? port : 0;

        if ((targetHost == null || targetHost.isBlank()) && url != null && !url.isBlank()) {
            HostPort hp = parseHostPort(url, 80);
            if (hp != null) {
                targetHost = hp.host;
                targetPort = hp.port;
            }
        } else if (raw == null && targetHost != null) {
            raw = targetHost + ":" + targetPort;
        }

        EndpointTask task = new EndpointTask("CUSTOM", "自定义端点探测", "manual.input", raw, targetHost, targetPort);
        return probeEndpoint(task, timeout);
    }

    /**
     * 收集 application.yml 中配置的所有协议服务端点
     */
    private List<EndpointTask> collectConfiguredEndpoints() {
        List<EndpointTask> list = new ArrayList<>();

        if (tlqcnProperties == null) {
            return list;
        }

        // 1. TLQ-CN 原生集群
        if (tlqcnProperties.getClient() != null) {
            addTasksForUrl(list, "TLQ-CN", "TLQ-CN 原生集群接入点", "tlqcn.client.service-url",
                    tlqcnProperties.getClient().getServiceUrl(), 27294);
            addTasksForUrl(list, "TLQ-CN", "TLQ-CN HTTP 管理服务", "tlqcn.client.service-http-url",
                    tlqcnProperties.getClient().getServiceHttpUrl(), 8080);

            if (tlqcnProperties.getClient().getFailoverConfig() != null) {
                addTasksForUrl(list, "TLQ-CN", "TLQ-CN 主集群接入点 (Failover Primary)",
                        "tlqcn.client.failover-config.primary-url",
                        tlqcnProperties.getClient().getFailoverConfig().getPrimaryUrl(), 27294);
                addTasksForUrl(list, "TLQ-CN", "TLQ-CN 备集群接入点 (Failover Secondary)",
                        "tlqcn.client.failover-config.secondary-url",
                        tlqcnProperties.getClient().getFailoverConfig().getSecondaryUrl(), 27294);
            }
        }

        // 2. RocketMQ (Rot)
        if (tlqcnProperties.getRotTestConfig() != null) {
            addTasksForUrl(list, "RocketMQ", "RocketMQ NameServer", "tlqcn.rot-test-config.url",
                    tlqcnProperties.getRotTestConfig().getUrl(), 9876);
        }

        // 3. AMQP / RabbitMQ (Aot)
        if (tlqcnProperties.getAotTestConfig() != null) {
            addTasksForUrl(list, "AMQP", "AMQP / RabbitMQ Broker 代理", "tlqcn.aot-test-config.url",
                    tlqcnProperties.getAotTestConfig().getUrl(), 5672);
        }

        // 4. Kafka (Kot)
        if (tlqcnProperties.getKotTestConfig() != null) {
            addTasksForUrl(list, "Kafka", "Kafka Broker (Bootstrap Servers)", "tlqcn.kot-test-config.url",
                    tlqcnProperties.getKotTestConfig().getUrl(), 9092);
        }

        // 5. MQTT (Mot)
        if (tlqcnProperties.getMotTestConfig() != null) {
            addTasksForUrl(list, "MQTT", "MQTT Broker 代理", "tlqcn.mot-test-config.url",
                    tlqcnProperties.getMotTestConfig().getUrl(), 1883);
        }

        // 6. JMS (Jms)
        if (tlqcnProperties.getJmsTestConfig() != null) {
            addTasksForUrl(list, "JMS", "JMS Broker 消息代理", "tlqcn.jms-test-config.broker-service-url",
                    tlqcnProperties.getJmsTestConfig().getBrokerServiceUrl(), 6650);
            addTasksForUrl(list, "JMS", "JMS Web 管理服务", "tlqcn.jms-test-config.web-service-url",
                    tlqcnProperties.getJmsTestConfig().getWebServiceUrl(), 8080);
        }

        return list;
    }

    private void addTasksForUrl(List<EndpointTask> list, String protocol, String baseName, String configKey,
                                String rawString, int defaultPort) {
        if (rawString == null || rawString.isBlank()) {
            list.add(new EndpointTask(protocol, baseName, configKey, "未配置", null, 0));
            return;
        }

        String[] parts = rawString.trim().split("[,;]");
        List<String> validParts = Arrays.stream(parts).map(String::trim).filter(s -> !s.isEmpty()).toList();

        if (validParts.isEmpty()) {
            list.add(new EndpointTask(protocol, baseName, configKey, "未配置", null, 0));
            return;
        }

        for (int i = 0; i < validParts.size(); i++) {
            String p = validParts.get(i);
            String name = (validParts.size() > 1) ? (baseName + " (节点 " + (i + 1) + ")") : baseName;
            HostPort hp = parseHostPort(p, defaultPort);
            if (hp != null) {
                list.add(new EndpointTask(protocol, name, configKey, p, hp.host, hp.port));
            } else {
                list.add(new EndpointTask(protocol, name, configKey, p, null, 0));
            }
        }
    }

    private ConnectivityItem probeEndpoint(EndpointTask task, int timeoutMs) {
        if (task.host == null || task.host.isBlank() || task.port <= 0) {
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(false)
                    .latencyMs(0)
                    .error("未配置有效的主机与端口")
                    .build();
        }

        long start = System.nanoTime();
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(task.host, task.port), Math.max(500, timeoutMs));
            long costMs = Math.max(1, (System.nanoTime() - start) / 1_000_000L);
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(true)
                    .latencyMs(costMs)
                    .error(null)
                    .build();
        } catch (SocketTimeoutException e) {
            long costMs = (System.nanoTime() - start) / 1_000_000L;
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(false)
                    .latencyMs(costMs)
                    .error("连接超时 (" + timeoutMs + "ms)，防火墙未放行或服务无响应")
                    .build();
        } catch (ConnectException e) {
            long costMs = (System.nanoTime() - start) / 1_000_000L;
            String msg = (e.getMessage() != null && e.getMessage().toLowerCase().contains("refused"))
                    ? "连接被拒绝 (Connection Refused: 服务未启动或端口未监听)"
                    : ("连接异常: " + e.getMessage());
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(false)
                    .latencyMs(costMs)
                    .error(msg)
                    .build();
        } catch (UnknownHostException e) {
            long costMs = (System.nanoTime() - start) / 1_000_000L;
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(false)
                    .latencyMs(costMs)
                    .error("无法解析的主机名/IP: " + task.host)
                    .build();
        } catch (Exception e) {
            long costMs = (System.nanoTime() - start) / 1_000_000L;
            return ConnectivityItem.builder()
                    .protocol(task.protocol)
                    .name(task.name)
                    .configKey(task.configKey)
                    .rawUrl(task.rawUrl)
                    .host(task.host)
                    .port(task.port)
                    .reachable(false)
                    .latencyMs(costMs)
                    .error(e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName())
                    .build();
        }
    }

    public static HostPort parseHostPort(String item, int defaultPort) {
        if (item == null || item.isBlank()) return null;
        String s = item.trim();

        int schemaIdx = s.indexOf("://");
        if (schemaIdx >= 0) {
            String scheme = s.substring(0, schemaIdx).toLowerCase();
            s = s.substring(schemaIdx + 3);
            if (defaultPort <= 0) {
                defaultPort = switch (scheme) {
                    case "http" -> 80;
                    case "https" -> 443;
                    case "tlqcn", "pulsar" -> 27294;
                    case "amqp" -> 5672;
                    case "mqtt", "tcp" -> 1883;
                    default -> 80;
                };
            }
        }

        int slashIdx = s.indexOf('/');
        if (slashIdx >= 0) {
            s = s.substring(0, slashIdx);
        }
        int qIdx = s.indexOf('?');
        if (qIdx >= 0) {
            s = s.substring(0, qIdx);
        }

        String host;
        int port = defaultPort;

        if (s.startsWith("[") && s.contains("]")) {
            int closeBracket = s.indexOf(']');
            host = s.substring(1, closeBracket);
            if (s.length() > closeBracket + 1 && s.charAt(closeBracket + 1) == ':') {
                try {
                    port = Integer.parseInt(s.substring(closeBracket + 2));
                } catch (Exception ignored) {}
            }
        } else {
            int colonIdx = s.lastIndexOf(':');
            if (colonIdx >= 0) {
                host = s.substring(0, colonIdx).trim();
                try {
                    port = Integer.parseInt(s.substring(colonIdx + 1).trim());
                } catch (Exception ignored) {}
            } else {
                host = s.trim();
            }
        }

        if (host.isEmpty()) return null;
        return new HostPort(host, port > 0 ? port : defaultPort);
    }

    public static class HostPort {
        public final String host;
        public final int port;

        public HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }
    }

    private static class EndpointTask {
        final String protocol;
        final String name;
        final String configKey;
        final String rawUrl;
        final String host;
        final int port;

        EndpointTask(String protocol, String name, String configKey, String rawUrl, String host, int port) {
            this.protocol = protocol;
            this.name = name;
            this.configKey = configKey;
            this.rawUrl = rawUrl;
            this.host = host;
            this.port = port;
        }
    }
}
