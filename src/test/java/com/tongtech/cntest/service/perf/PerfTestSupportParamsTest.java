package com.tongtech.cntest.service.perf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.CaseParams;

/**
 * 压测用例参数覆盖链路：界面 overrideParams 经 preparePerf 写入字段后，
 * 用例体不得再调用 refreshParams()（会从 yml 重读并冲掉覆盖值）。
 */
class PerfTestSupportParamsTest {

    private static final class Support extends PerfTestSupport {
        Support(TlqcnProperties props) {
            super(null, null, null, props);
        }

        long time() {
            return testTimePerCase;
        }

        String topic() {
            return topic;
        }

        void reRefresh() {
            refreshParams();
        }
    }

    private static TlqcnProperties props() {
        TlqcnProperties p = new TlqcnProperties();
        TlqcnProperties.PerfParamConfig pc = new TlqcnProperties.PerfParamConfig();
        pc.setTopic("persistent://public/default/yml-topic");
        pc.setTestTimePerCase(600000);
        p.setPerfParamConfigs(pc);
        return p;
    }

    @Test
    void overrideWinsOverYmlAfterPrepare() {
        Support s = new Support(props());
        assertEquals(600000, s.time());

        Map<String, Object> m = new HashMap<>();
        m.put("testTimePerCase", 5000L);
        m.put("topic", "persistent://public/default/override-topic");
        s.preparePerf(new CaseParams(m));

        assertEquals(5000, s.time(), "覆盖后的 testTimePerCase 应为 5000");
        assertEquals("persistent://public/default/override-topic", s.topic());
    }

    @Test
    void refreshAfterPrepareWouldClobberOverride() {
        // 说明性用例：用例体若在 preparePerf 之后再调 refreshParams()，覆盖值会被 yml 值冲掉
        Support s = new Support(props());
        Map<String, Object> m = new HashMap<>();
        m.put("testTimePerCase", 5000L);
        s.preparePerf(new CaseParams(m));
        s.reRefresh();
        assertEquals(600000, s.time());
    }

    @Test
    void perfParamsExposeYmlValues() {
        Support s = new Support(props());
        Map<String, Object> d = s.perfParams();
        assertEquals(600000L, d.get("testTimePerCase"));
        assertEquals("persistent://public/default/yml-topic", d.get("topic"));
        Map<String, Object> s2c = s.perfS2cParams();
        assertTrue(s2c.containsKey("s2cRtThresholdMs"));
        assertFalse(s2c.containsKey("consumeAfterSend"));
    }

    @Test
    void caseClassesMustNotCallRefreshParams() throws Exception {
        // 用例类中只允许通过 preparePerf 间接 refresh，避免覆盖值被 yml 冲掉
        java.nio.file.Path dir = java.nio.file.Paths.get(
                "src", "main", "java", "com", "tongtech", "cntest", "service", "perf");
        try (java.util.stream.Stream<java.nio.file.Path> files = java.nio.file.Files.list(dir)) {
            for (java.nio.file.Path f : files.filter(x -> x.getFileName().toString().endsWith("Cases.java"))
                    .toArray(java.nio.file.Path[]::new)) {
                String src = java.nio.file.Files.readString(f);
                assertFalse(src.contains("refreshParams("), f.getFileName() + " 不应直接调用 refreshParams()");
            }
        }
    }
}
