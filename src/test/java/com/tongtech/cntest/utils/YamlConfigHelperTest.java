package com.tongtech.cntest.utils;

import org.junit.jupiter.api.Test;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

public class YamlConfigHelperTest {

    @Test
    public void testUpdateYamlLines() {
        List<String> original = Arrays.asList(
                "server:",
                "  port: 8081",
                "tlqcn:",
                "  client:",
                "    # TLQ-CN 集群连接地址",
                "    service-url: tlqcn://10.10.22.133:6650",
                "    service-http-url: http://10.10.22.133:8080 # http端口",
                "    failover-config:",
                "      primary-url: tlqcn://old-primary:6650",
                "  function-test-config:",
                "    topic: \"persistent://public/default/testTopic7\"",
                "    msg-num: 500",
                "    enabled-sync-send-test: false",
                "  Rot-test-config:",
                "    url: 10.10.22.162:30779",
                "    topic: test1",
                "    msg-num: 20"
        );

        Map<String, String> updates = new HashMap<>();
        updates.put("tlqcn.client.service-url", "tlqcn://10.10.22.133:27294");
        updates.put("tlqcn.client.service-http-url", "http://10.10.22.133:22817");
        updates.put("tlqcn.client.failover-config.primary-url", "tlqcn://new-primary:6650");
        updates.put("tlqcn.function-test-config.topic", "persistent://public/default/newTopic");
        updates.put("tlqcn.function-test-config.msg-num", "100");
        updates.put("tlqcn.function-test-config.enabled-sync-send-test", "true");
        updates.put("tlqcn.rot-test-config.url", "192.168.1.1:9876");

        List<String> result = YamlConfigHelper.updateYamlLines(original, updates);

        assertTrue(result.contains("    service-url: tlqcn://10.10.22.133:27294"));
        assertTrue(result.contains("    service-http-url: http://10.10.22.133:22817 # http端口"));
        assertTrue(result.contains("      primary-url: tlqcn://new-primary:6650"));
        assertTrue(result.contains("    topic: \"persistent://public/default/newTopic\""));
        assertTrue(result.contains("    msg-num: 100"));
        assertTrue(result.contains("    enabled-sync-send-test: true"));
        assertTrue(result.contains("    url: 192.168.1.1:9876"));
    }

    @Test
    public void testYamlSafetyQuotingCommentedKeyAndHashValue() {
        List<String> original = Arrays.asList(
                "tlqcn:",
                "  aot-test-config:",
                "    password: \"old#pass\" # 保留注释",
                "  perf-param-configs:",
                "    # s2c-rt-threshold-ms: 15.0"
        );
        Map<String, String> updates = new HashMap<>();
        updates.put("tlqcn.aot-test-config.password", "new#pass\ninjected: true");
        updates.put("tlqcn.perf-param-configs.s2c-rt-threshold-ms", "12.5");

        List<String> result = YamlConfigHelper.updateYamlLines(original, updates);

        assertTrue(result.contains("    password: \"new#passinjected: true\" # 保留注释"),
                "必须剥离换行防止 YAML 注入并保留引号内 # 与行尾注释: " + result);
        assertTrue(result.contains("    s2c-rt-threshold-ms: 12.5"),
                "被注释的配置项更新后应自动取消注释: " + result);
    }
}

