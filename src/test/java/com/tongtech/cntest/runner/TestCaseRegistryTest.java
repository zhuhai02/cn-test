package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.LinkedHashMap;
import java.util.Map;

import static com.tongtech.cntest.runner.annotation.CaseCategory.*;
import static org.junit.jupiter.api.Assertions.*;

public class TestCaseRegistryTest {

    @Configuration
    static class TestBeans {
        @Bean
        public FakeCases fakeCases() {
            return new FakeCases();
        }
    }

    static class FakeCases {
        static final Map<String, Object> RECEIVED = new LinkedHashMap<>();

        @TestCase(key = "alphaTest", name = "甲用例", category = FUNCTION, poc = "POC 1.1", desc = "d",
                switchKey = "enabled-alpha-test", timeoutSec = 120,
                params = {
                        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
                        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
                        @Param(key = "delays", value = "3,6,9")
                },
                paramsProvider = "alphaExtras")
        public void alpha(CaseParams p) {
            RECEIVED.put("alpha", p.asMap());
        }

        public Map<String, Object> alphaExtras() {
            return Map.of("seekIndex", 5);
        }

        @TestCase(key = "betaTest", name = "乙用例", category = ROT, poc = "POC 2.1",
                switchKey = "enabled-sync-send-test",
                params = @Param(key = "tag", cfg = "tlqcn.rot-test-config.tag", fallback = "*"))
        public void beta() {
            RECEIVED.put("beta", Boolean.TRUE);
        }

        @TestCase(key = "gammaTest", name = "丙用例", category = PERF, poc = "POC 9.1")
        public void gamma() {
            throw new IllegalStateException("boom");
        }
    }

    private AnnotationConfigApplicationContext ctx;
    private TlqcnProperties props;
    private TestCaseRegistry registry;

    @BeforeEach
    public void setUp() {
        ctx = new AnnotationConfigApplicationContext();
        ctx.register(TlqcnProperties.class, TestBeans.class, TestCaseRegistry.class);
        ctx.refresh();
        props = ctx.getBean(TlqcnProperties.class);
        registry = ctx.getBean(TestCaseRegistry.class);

        props.setFunctionTestConfig(new TlqcnProperties.FunctionTestConfig());
        props.getFunctionTestConfig().setTopic("persistent://public/default/t");
        props.getFunctionTestConfig().setMsgNum(500);
        props.setRotTestConfig(new TlqcnProperties.RotTestConfig());
        FakeCases.RECEIVED.clear();
    }

    @AfterEach
    public void tearDown() {
        ctx.close();
    }

    @Test
    public void testScanAndResolveParams() {
        assertEquals(3, registry.size(), "应扫描到 3 个注解用例");
        TestCaseDescriptor alpha = registry.get("alphaTest");
        assertNotNull(alpha);
        assertEquals("甲用例", alpha.getMeta().getName());
        assertEquals("POC 1.1", alpha.getMeta().getPocSection());
        assertEquals(120, alpha.getTimeoutSec());
        assertEquals("tlqcn.function-test-config.enabled-alpha-test", alpha.getSwitchPath());

        Map<String, Object> params = alpha.resolveParams(props);
        assertEquals("persistent://public/default/t", params.get("topic"));
        assertEquals(500, params.get("msgNum"), "msgNum 来自配置");
        assertEquals("3,6,9", params.get("delays"), "字面量");
        assertEquals(5, params.get("seekIndex"), "paramsProvider 合并");
        assertEquals(java.util.List.of("topic", "msgNum", "delays", "seekIndex"), new java.util.ArrayList<>(params.keySet()),
                "参数顺序：声明顺序 + provider");

        // positive 规则：msg-num <= 0 视为未配置 → fallback
        props.getFunctionTestConfig().setMsgNum(0);
        assertEquals(10, alpha.resolveParams(props).get("msgNum"));

        TestCaseDescriptor beta = registry.get("betaTest");
        assertEquals("*", beta.resolveParams(props).get("tag"), "tag 为空时使用 fallback");
        props.getRotTestConfig().setTag("order");
        assertEquals("order", beta.resolveParams(props).get("tag"));
    }

    @Test
    public void testSwitchReadAndWrite() {
        // 未显式设置的字段默认 false
        assertFalse(registry.readEnabled("betaTest"));
        String path = registry.writeEnabled("betaTest", true);
        assertEquals("tlqcn.rot-test-config.enabled-sync-send-test", path);
        assertTrue(props.getRotTestConfig().isEnabledSyncSendTest(), "应写入配置对象对应字段");
        assertTrue(registry.readEnabled("betaTest"));

        registry.refreshAll();
        assertTrue(registry.get("betaTest").getMeta().isEnabled());
        assertFalse(registry.get("alphaTest").getMeta().isEnabled());

        // 无独立开关的用例始终可用
        assertTrue(registry.readEnabled("gammaTest"));
        assertNull(registry.get("gammaTest").getSwitchPath());
        assertThrows(IllegalStateException.class, () -> registry.writeEnabled("gammaTest", true));
    }

    @Test
    public void testInvokeWithParamsAndExceptionUnwrap() throws Throwable {
        Map<String, Object> p = registry.get("alphaTest").resolveParams(props);
        registry.get("alphaTest").invoke(p);
        @SuppressWarnings("unchecked")
        Map<String, Object> received = (Map<String, Object>) FakeCases.RECEIVED.get("alpha");
        assertEquals(500, received.get("msgNum"), "CaseParams 应收到解析后的参数");
        assertEquals(5, received.get("seekIndex"));

        registry.get("betaTest").invoke(Map.of());
        assertEquals(Boolean.TRUE, FakeCases.RECEIVED.get("beta"));

        IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> registry.get("gammaTest").invoke(Map.of()));
        assertEquals("boom", ex.getMessage(), "反射包装异常必须解包为原始异常");
    }

    @Test
    public void testCategoryModulePath() {
        assertEquals("tlqcn.function-test-config", CaseCategory.moduleConfigPath(FUNCTION));
        assertEquals("tlqcn.perf-param-configs", CaseCategory.moduleConfigPath(PERF));
        assertEquals("tlqcn.jms-test-config", CaseCategory.moduleConfigPath(JMS));
    }
}
