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
    private static final int MIN_TIMEOUT_MS = 300;
    private static final int MAX_TIMEOUT_MS = 10_000;

    private final TlqcnProperties tlqcnProperties;
    private final ExecutorService checkExecutor;

    @Autowired
    public ConnectivityService(TlqcnProperties tlqcnProperties) {
        this.tlqcnProperties = tlqcnProperties;
        this.checkExecutor = Executors.newFixedThreadPool(16, r -> {
            Thread t = new Thread(r, "connectivity-probe");
            t.setDaemon(true);
            return t;
        });
    }

    private static int clampTimeout(Integer timeoutMs) {
        if (timeoutMs == null || timeoutMs <= 0) {
            return DEFAULT_TIMEOUT_MS;
        }
        return Math.max(MIN_TIMEOUT_MS, Math.min(timeoutMs, MAX_TIMEOUT_MS));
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
        int safeTimeout = clampTimeout(timeoutMs);
        long startTime = System.currentTimeMillis();
        List<EndpointTask> tasks = collectConfiguredEndpoints();

        List<CompletableFuture<ConnectivityItem>> futures = new ArrayList<>();
        for (EndpointTask task : tasks) {
            futures.add(CompletableFuture.supplyAsync(() -> probeEndpoint(task, safeTimeout), checkExecutor));
        }

        List<ConnectivityItem> items = new ArrayList<>();
        int reachable = 0;
        int unreachable = 0;
        int notConfigured = 0;
        long overallDeadline = startTime + safeTimeout + 3000L;

        for (int i = 0; i < futures.size(); i++) {
            EndpointTask task = tasks.get(i);
            CompletableFuture<ConnectivityItem> future = futures.get(i);
            ConnectivityItem item;
            try {
                long remain = Math.max(100L, overallDeadline - System.currentTimeMillis());
                item = future.get(remain, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                future.cancel(true);
                log.warn("探测端点({})等待超时/异常: {}", task.rawUrl, e.getMessage());
                item = ConnectivityItem.builder()
                        .protocol(task.protocol)
                        .name(task.name)
                        .configKey(task.configKey)
                        .rawUrl(task.rawUrl)
                        .host(task.host)
                        .port(task.port)
                        .reachable(false)
                        .latencyMs(System.currentTimeMillis() - startTime)
                        .error("探测等待超时 (" + safeTimeout + "ms)")
                        .build();
            }
            items.add(item);
            if (item.getHost() == null || item.getHost().isBlank()) {
                notConfigured++;
            } else if (item.isReachable()) {
                reachable++;
            } else {
                unreachable++;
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
        int timeout = clampTimeout(timeoutMs);
        String raw = url;
        String targetHost = host;
        int targetPort = (port != null && port > 0 && port <= 65535) ? port : 0;

        if ((targetHost == null || targetHost.isBlank()) && url != null && !url.isBlank()) {
            HostPort hp = parseHostPort(url, 0);
            if (hp != null) {
                targetHost = hp.host;
                targetPort = hp.port;
            }
        } else if (targetHost != null && !targetHost.isBlank() && targetPort <= 0
                && (targetHost.contains(":") || targetHost.contains("://"))) {
            HostPort hp = parseHostPort(targetHost, 0);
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
        int effectiveTimeout = clampTimeout(timeoutMs);
        if (task.host == null || task.host.isBlank() || task.port <= 0 || task.port > 65535) {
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
            socket.connect(new InetSocketAddress(task.host, task.port), effectiveTimeout);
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
                    .error("连接超时 (" + effectiveTimeout + "ms)，防火墙未放行或服务无响应")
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

        int resolvedDefault = defaultPort;
        int schemaIdx = s.indexOf("://");
        if (schemaIdx >= 0) {
            String scheme = s.substring(0, schemaIdx).toLowerCase();
            s = s.substring(schemaIdx + 3);
            int schemePort = switch (scheme) {
                case "https" -> 443;
                case "http" -> 80;
                case "tlqcn", "pulsar" -> 27294;
                case "tlqcn+ssl", "pulsar+ssl" -> 6651;
                case "amqp" -> 5672;
                case "amqps" -> 5671;
                case "mqtt", "tcp" -> 1883;
                case "ssl", "mqtts" -> 8883;
                default -> -1;
            };
            if (resolvedDefault <= 0) {
                resolvedDefault = schemePort > 0 ? schemePort : 80;
            } else if ("https".equals(scheme) || "amqps".equals(scheme) || "tlqcn+ssl".equals(scheme)
                    || "pulsar+ssl".equals(scheme) || "mqtts".equals(scheme)) {
                resolvedDefault = schemePort;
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
        // 剥离 userinfo@ (如 amqp://user:pass@host:5672)
        int atIdx = s.lastIndexOf('@');
        if (atIdx >= 0) {
            s = s.substring(atIdx + 1);
        }

        String host;
        int port = resolvedDefault;

        if (s.startsWith("[") && s.contains("]")) {
            int closeBracket = s.indexOf(']');
            host = s.substring(1, closeBracket);
            if (s.length() > closeBracket + 1 && s.charAt(closeBracket + 1) == ':') {
                try {
                    port = Integer.parseInt(s.substring(closeBracket + 2).trim());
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
        if (port <= 0 || port > 65535) {
            port = resolvedDefault;
        }
        if (port <= 0 || port > 65535) {
            return null;
        }
        return new HostPort(host, port);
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
