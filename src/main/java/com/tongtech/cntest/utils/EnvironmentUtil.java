package com.tongtech.cntest.utils;

import com.tongtech.cntest.config.TlqcnProperties;

import java.net.InetAddress;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 采集测试环境信息（集群地址、各协议入口、主机与 JDK），随每次 Run 一并落盘并输出到报告。
 * 注意：不采集 token / password 等敏感信息。
 */
public final class EnvironmentUtil {

    private EnvironmentUtil() {
    }

    public static Map<String, String> capture(TlqcnProperties p) {
        Map<String, String> env = new LinkedHashMap<>();
        if (p != null) {
            if (p.getClient() != null) {
                put(env, "TLQ-CN service-url", p.getClient().getServiceUrl());
                put(env, "TLQ-CN service-http-url", p.getClient().getServiceHttpUrl());
                if (p.getClient().getAuthentication() != null) {
                    put(env, "鉴权", p.getClient().getAuthentication().isEnabled() ? "已启用(token)" : "未启用");
                }
                if (p.getClient().getFailoverConfig() != null) {
                    put(env, "容灾 primary-url", p.getClient().getFailoverConfig().getPrimaryUrl());
                    put(env, "容灾 secondary-url", p.getClient().getFailoverConfig().getSecondaryUrl());
                }
            }
            if (p.getRotTestConfig() != null) {
                put(env, "RocketMQ namesrv", p.getRotTestConfig().getUrl());
            }
            if (p.getAotTestConfig() != null) {
                put(env, "AMQP url", p.getAotTestConfig().getUrl());
                put(env, "AMQP vhost", p.getAotTestConfig().getVirtualHost());
            }
            if (p.getKotTestConfig() != null) {
                put(env, "Kafka bootstrap", p.getKotTestConfig().getUrl());
            }
            if (p.getMotTestConfig() != null) {
                put(env, "MQTT url", p.getMotTestConfig().getUrl());
            }
            if (p.getJmsTestConfig() != null) {
                put(env, "JMS broker", p.getJmsTestConfig().getBrokerServiceUrl());
                put(env, "JMS web", p.getJmsTestConfig().getWebServiceUrl());
            }
            if (p.getRunner() != null) {
                put(env, "看门狗默认时限", p.getRunner().getWatchdogTimeoutSec() + "s");
            }
        }
        put(env, "测试机主机名", safeHostName());
        put(env, "JDK", System.getProperty("java.version"));
        put(env, "操作系统", System.getProperty("os.name") + " " + System.getProperty("os.arch"));
        return env;
    }

    private static void put(Map<String, String> env, String key, String value) {
        if (value != null && !value.isBlank()) {
            env.put(key, value.trim());
        }
    }

    private static String safeHostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown";
        }
    }
}
