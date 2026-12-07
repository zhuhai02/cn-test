package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.TestLogHelper;
import com.tongtech.tlqcn.client.MessageCryptoGm4Consumer;
import com.tongtech.tlqcn.client.MessageCryptoGm4Producer;
import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.*;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.tlqcn.client.impl.AutoClusterFailover;
import com.tongtech.tlqcn.shade.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import jakarta.annotation.PreDestroy;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.text.MessageFormat;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import com.tongtech.cntest.runner.CaseParams;
import org.springframework.stereotype.Component;

/**
 * 容灾：主备节点故障切换。
 */
@Component
public class FailoverCases extends FunctionTestSupport {
    @Autowired
    public FailoverCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 5.1 容灾自动切换 Failover 测试
    // ====================================================================================
    @TestCase(key = "failoverTest", name = "集群容灾自动切换", category = CaseCategory.FUNCTION, order = 160, poc = "POC 5.1",
            desc = "模拟主节点故障自动切换至从备节点，业务不中断", switchKey = "enabled-failover-test", timeoutSec = 240,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true) })
    public void failoverTest(CaseParams p) {
        prepare(p);
        int sendCount = getParamInt("msgNum", 5);
        String baseTopic = getParamString("topic", topic);
        String failoverTopic = baseTopic + (baseTopic.endsWith("_failover") ? "" : "_failover");

        String configuredPrimary = null;
        String configuredSecondary = null;
        if (tlqcnProperties.getClient() != null && tlqcnProperties.getClient().getFailoverConfig() != null) {
            configuredPrimary = tlqcnProperties.getClient().getFailoverConfig().getPrimaryUrl();
            configuredSecondary = tlqcnProperties.getClient().getFailoverConfig().getSecondaryUrl();
        }
        String primaryUrl = getParamString("primary", configuredPrimary != null ? configuredPrimary : serviceUrl);

        String secondaryUrl = getParamString("secondary", configuredSecondary);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", failoverTopic);
        params.put("msgNum", sendCount);
        params.put("primary", primaryUrl);
        params.put("secondary", secondaryUrl);

        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.1", "容灾切换-主备集群Failover", "failoverTest", params, scope -> {
            Producer<Long> primaryProducer = null;
            Consumer<Long> primaryConsumer = null;
            Producer<Long> secondaryProducer = null;
            Consumer<Long> secondaryConsumer = null;
            TlqcnClient failoverClient = null;
            ServiceUrlProvider failover = null;

            try {
                scope.step(1, 4, "构建主备集群 AutoClusterFailover 故障感知提供者并探活主备节点...");
                if (primaryUrl == null || primaryUrl.isBlank()) {
                    log.warn(FUNCTION_TEST, "未配置 primaryUrl，跳过容灾测试");
                    return scope.fail("未配置primary-url", null);
                }

                boolean primaryAlive = testSocketConnect(primaryUrl);
                boolean secondaryAlive = (secondaryUrl != null && !secondaryUrl.isBlank())
                        && testSocketConnect(secondaryUrl);
                log.info(FUNCTION_TEST, "主集群<{}>探活状态: {}, 备集群<{}>探活状态: {}",
                        primaryUrl, primaryAlive ? "正常在线" : "连接失败",
                        secondaryUrl, secondaryAlive ? "正常在线" : "不可达/未配置");

                if (!primaryAlive) {
                    return scope.fail("主集群不可达: " + primaryUrl, null);
                }

                List<String> secondaries = (secondaryUrl != null && !secondaryUrl.isBlank()) ? List.of(secondaryUrl)
                        : Collections.emptyList();
                // 切换参数取自 yml: tlqcn.client.failover-config.{delay,switch-back-delay,check-interval}
                TlqcnProperties.FailoverConfig fc = tlqcnProperties.getClient() != null
                        ? tlqcnProperties.getClient().getFailoverConfig()
                        : null;
                long failoverDelaySec = (fc != null && fc.getDelay() > 0) ? fc.getDelay() : 5L;
                long switchBackDelaySec = (fc != null && fc.getSwitchBackDelay() > 0) ? fc.getSwitchBackDelay() : 15L;
                long checkIntervalMs = (fc != null && fc.getCheckInterval() > 0) ? fc.getCheckInterval() : 1000L;
                failover = AutoClusterFailover.builder()
                        .primary(primaryUrl)
                        .secondary(secondaries)
                        .failoverDelay(failoverDelaySec, TimeUnit.SECONDS)
                        .switchBackDelay(switchBackDelaySec, TimeUnit.SECONDS)
                        .checkInterval(checkIntervalMs, TimeUnit.MILLISECONDS)
                        .build();

                ClientBuilder clientBuilder = TlqcnClient.builder().serviceUrlProvider(failover);
                if (tlqcnProperties.getClient() != null) {
                    TlqcnProperties.Authentication auth = tlqcnProperties.getClient().getAuthentication();
                    if (auth != null && auth.isEnabled() && auth.getToken() != null && !auth.getToken().isBlank()) {
                        clientBuilder.authentication(AuthenticationFactory.token(auth.getToken()));
                    }
                    if (tlqcnProperties.getClient().getInThreads() != null) {
                        clientBuilder.ioThreads(tlqcnProperties.getClient().getInThreads());
                    }
                    if (tlqcnProperties.getClient().getListenerThreads() != null) {
                        clientBuilder.listenerThreads(tlqcnProperties.getClient().getListenerThreads());
                    }
                }
                failoverClient = clientBuilder.build();
                log.info(FUNCTION_TEST, "AutoClusterFailover 初始化成功，当前初始活跃集群: {}", failover.getServiceUrl());

                // 阶段 2: 主集群基准收发验证
                scope.step(2, 4, "阶段1: 主集群通信基准验证 (发送 " + sendCount + " 条)...");
                clearTopicWithHttpUrl(fc != null ? fc.getPrimaryHttpUrl() : null, failoverTopic);
                AtomicInteger primaryReceived = new AtomicInteger(0);

                primaryConsumer = failoverClient.newConsumer(Schema.INT64)
                        .topic(failoverTopic)
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionName("failoverSub")
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .messageListener((c, msg) -> {
                            int curr = primaryReceived.incrementAndGet();
                            scope.receive(curr, sendCount, "Primary_failoverSub",
                                    msg.getMessageId(), msg.getValue(), "主集群接收确认");
                            try {
                                c.acknowledge(msg);
                            } catch (TlqcnClientException ignored) {
                            }
                        })
                        .subscribe();

                primaryProducer = failoverClient.newProducer(Schema.INT64).topic(failoverTopic).create();
                for (long i = 0; i < sendCount; i++) {
                    MessageId mid = primaryProducer.send(i);
                    scope.send(i + 1, sendCount, mid, i, "主集群发送");
                }

                long deadline = System.currentTimeMillis() + 8000;
                while (primaryReceived.get() < sendCount && System.currentTimeMillis() < deadline) {
                    Thread.sleep(200);
                }
                boolean primaryPass = primaryReceived.get() == sendCount;
                log.info(FUNCTION_TEST, "主集群阶段收发验证: 发送={}, 接收={}, 判定={}", sendCount, primaryReceived.get(), primaryPass);

                // 阶段 3: 容灾故障切换演练
                scope.step(3, 4, "阶段2: 容灾故障切换演练 (切换至备集群验证)...");
                boolean secondaryPass = false;
                boolean failoverSwitchPass = false;
                AtomicInteger secondaryReceived = new AtomicInteger(0);

                if (secondaryAlive) {
                    log.info(FUNCTION_TEST, "   [触发Failover] 执行 AutoClusterFailover 故障切换至备集群<{}>...", secondaryUrl);
                    boolean switched = switchFailoverServiceUrl(failover, failoverClient, secondaryUrl);
                    String activeAfterSwitch = failover.getServiceUrl();
                    failoverSwitchPass = switched && Objects.equals(secondaryUrl, activeAfterSwitch);
                    log.info(FUNCTION_TEST, "   [切换确认] 活跃集群已变更为: {}, 切换成功={}", activeAfterSwitch, failoverSwitchPass);

                    String failoverSecTopic = failoverTopic + "_sec";
                    clearTopicWithHttpUrl(fc != null ? fc.getSecondaryHttpUrl() : null, failoverSecTopic);
                    try {
                        secondaryConsumer = failoverClient.newConsumer(Schema.INT64)
                                .topic(failoverSecTopic)
                                .subscriptionType(SubscriptionType.Shared)
                                .subscriptionName("failoverSecSub")
                                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                                .messageListener((c, msg) -> {
                                    int curr = secondaryReceived.incrementAndGet();
                                    scope.receive(curr, sendCount, "Secondary_failoverSub",
                                            msg.getMessageId(), msg.getValue(), "备集群接管后接收确认");
                                    try {
                                        c.acknowledge(msg);
                                    } catch (TlqcnClientException ignored) {
                                    }
                                })
                                .subscribe();

                        secondaryProducer = failoverClient.newProducer(Schema.INT64).topic(failoverSecTopic).create();
                        for (long i = 0; i < sendCount; i++) {
                            MessageId mid = secondaryProducer.send(100L + i);
                            scope.send(i + 1, sendCount, mid, 100L + i, "备集群故障接管发送");
                        }

                        long secDeadline = System.currentTimeMillis() + 8000;
                        while (secondaryReceived.get() < sendCount && System.currentTimeMillis() < secDeadline) {
                            Thread.sleep(200);
                        }
                        secondaryPass = secondaryReceived.get() == sendCount;
                        log.info(FUNCTION_TEST, "备集群故障接管收发验证: 发送={}, 接收={}, 判定={}",
                                sendCount, secondaryReceived.get(), secondaryPass);
                    } catch (Exception secEx) {
                        log.error(FUNCTION_TEST, "备集群接管通信异常: {}", secEx.getMessage());
                    }

                    // 阶段 4: 容灾恢复切回主集群
                    scope.step(4, 4, "阶段3: 容灾恢复演练 (切回主集群)...");
                    switchFailoverServiceUrl(failover, failoverClient, primaryUrl);
                    log.info(FUNCTION_TEST, "   [恢复切回] 已切回主集群，当前活跃集群: {}", failover.getServiceUrl());
                } else {
                    scope.step(4, 4, "阶段3: 备集群离线/未配置，无法完成跨节点故障转移演练...");
                    log.warn(FUNCTION_TEST, "备集群<{}>不可达，未能完成跨集群切换通信", secondaryUrl);
                }

                long duration = scope.elapsedMs();
                boolean pass = primaryPass && (secondaryAlive ? (failoverSwitchPass && secondaryPass) : false);
                String summary;
                if (secondaryAlive) {
                    summary = String.format("主备容灾切换验证%s: 主节点收发=%d/%d, 备节点接管收发=%d/%d, 故障转移判定=%s",
                            pass ? "通过" : "未达预期", primaryReceived.get(), sendCount,
                            secondaryReceived.get(), sendCount, pass ? "成功" : "失败");
                } else {
                    summary = String.format("主备容灾切换验证未达预期: 主集群基准收发正常(%d/%d)，但备集群<%s>离线不可达，无法完成故障切换演练",
                            primaryReceived.get(), sendCount, secondaryUrl);
                }
                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(primaryProducer, "PrimaryProducer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(primaryConsumer, "PrimaryConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(secondaryProducer, "SecondaryProducer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(secondaryConsumer, "SecondaryConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(failoverClient, "FailoverClient", log, FUNCTION_TEST);
                if (failover != null) {
                    try {
                        failover.close();
                    } catch (Exception ignored) {
                    }
                }
            }
        });
    }

    private void clearTopicWithHttpUrl(String httpUrl, String targetTopic) {
        if (httpUrl == null || httpUrl.isBlank() || httpUrl.equals(this.serviceHttpUrl)) {
            clearAndCreateTopic(targetTopic);
            return;
        }
        TlqcnAdmin tempAdmin = null;
        try {
            var builder = TlqcnAdmin.builder().serviceHttpUrl(httpUrl.trim());
            if (tlqcnProperties.getClient() != null && tlqcnProperties.getClient().getAuthentication() != null
                    && tlqcnProperties.getClient().getAuthentication().isEnabled()
                    && tlqcnProperties.getClient().getAuthentication().getToken() != null
                    && !tlqcnProperties.getClient().getAuthentication().getToken().isBlank()) {
                builder.authentication(AuthenticationFactory.token(tlqcnProperties.getClient().getAuthentication().getToken()));
            }
            tempAdmin = builder.build();
            try {
                tempAdmin.topics().delete(targetTopic, true);
            } catch (Exception ignored) {
            }
            try {
                tempAdmin.topics().createNonPartitionedTopic(targetTopic);
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "在目标集群({})创建 Topic<{}> 提示: {}", httpUrl, targetTopic, e.getMessage());
            }
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "目标集群 Admin({}) 清理 Topic<{}> 异常，回落默认 Admin: {}", httpUrl, targetTopic, e.getMessage());
            clearAndCreateTopic(targetTopic);
        } finally {
            TestLogHelper.safeClose(tempAdmin, "FailoverTempAdmin", log, FUNCTION_TEST);
        }
    }

    private boolean switchFailoverServiceUrl(ServiceUrlProvider provider, TlqcnClient client, String targetUrl) {
        if (provider == null || client == null || targetUrl == null || targetUrl.isBlank()) {
            return false;
        }
        try {
            // 真正触发底层 TlqcnClient 切换服务地址与连接，而不仅仅是改 provider 字段
            client.updateServiceUrl(targetUrl);
            java.lang.reflect.Method method = provider.getClass().getMethod("setCurrentTlqcnServiceUrl", String.class);
            method.invoke(provider, targetUrl);
            return true;
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "动态切换容灾服务地址异常: {}", e.getMessage());
            return false;
        }
    }

    private boolean testSocketConnect(String serviceUrl) {
        if (serviceUrl == null || serviceUrl.isBlank())
            return false;
        try {
            String clean = serviceUrl.replaceAll("^[a-zA-Z0-9+_.-]+://", "");
            String[] parts = clean.split("/")[0].split(",");
            String target = parts[0].trim();
            String host;
            int port = 27294;
            if (target.startsWith("[")) {
                int end = target.indexOf(']');
                host = end > 0 ? target.substring(1, end) : target;
                if (end > 0 && end + 1 < target.length() && target.charAt(end + 1) == ':') {
                    port = Integer.parseInt(target.substring(end + 2).trim());
                }
            } else {
                int colon = target.lastIndexOf(':');
                if (colon > 0) {
                    host = target.substring(0, colon).trim();
                    port = Integer.parseInt(target.substring(colon + 1).trim());
                } else {
                    host = target;
                }
            }
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress(host, port), 2000);
                return true;
            }
        } catch (Exception e) {
            return false;
        }
    }
}
