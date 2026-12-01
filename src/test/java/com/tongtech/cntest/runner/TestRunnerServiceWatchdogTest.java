package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.*;
import com.tongtech.cntest.utils.TestLogHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.context.support.GenericApplicationContext;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * 看门狗 / 判定落账 / 参数恢复 回归测试。
 * 用例通过一个最小 Spring 容器 + @TestCase 注解注册，验证调度器与注册表的真实链路（反射分发）。
 */
public class TestRunnerServiceWatchdogTest {

    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger("FUNCTION_TEST_LOGGER");
    private static final org.slf4j.Marker MARKER = org.slf4j.MarkerFactory.getMarker("FUNCTION_TEST");

    /** 最小用例容器：方法被调用时触发钩子（携带生效参数），钩子由各测试用例自行设置 */
    public static class FakeCases {
        volatile BiConsumer<String, CaseParams> hook = (k, p) -> { };

        @TestCase(key = "syncSendTest", name = "同步发送测试", category = "FUNCTION", poc = "POC 1.2",
                desc = "单测用", switchKey = "enabled-sync-send-test",
                params = {
                    @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
                    @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
                    @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
        public void syncSendTest(CaseParams p) {
            hook.accept("syncSendTest", p);
        }

        @TestCase(key = "gmTlsTest", name = "国密TLS", category = "FUNCTION", poc = "POC 6.3",
                desc = "单测用", switchKey = "enabled-gm-tls-test")
        public void gmTlsTest(CaseParams p) {
            hook.accept("gmTlsTest", p);
        }

        @TestCase(key = "failoverTest", name = "容灾切换", category = "FUNCTION", poc = "POC 7.1",
                desc = "单测用", switchKey = "enabled-failover-test", timeoutSec = 240)
        public void failoverTest() {
            hook.accept("failoverTest", null);
        }

        @TestCase(key = "messageTtlTest", name = "TTL", category = "FUNCTION", poc = "POC 3.1",
                desc = "单测用", switchKey = "enabled-message-ttl-test", timeoutSec = 120,
                params = { @Param(key = "ttlSec", cfg = "tlqcn.function-test-config.ttl-sec", fallback = "10") })
        public void messageTtlTest() {
            hook.accept("messageTtlTest", null);
        }

        @TestCase(key = "perfS2cTest", name = "S2C", category = "PERF", poc = "POC 9.3",
                desc = "单测用", switchKey = "enable-perf-s2c-test",
                params = { @Param(key = "testTimePerCase", value = "30000") })
        public void perfS2cTest() {
            hook.accept("perfS2cTest", null);
        }
    }

    private TestRunnerService testRunnerService;
    private FakeCases fakeCases;
    private GenericApplicationContext ctx;
    private TlqcnProperties tlqcnProperties;
    private TestResultRegistry testResultRegistry;

    @BeforeEach
    public void setUp() {
        tlqcnProperties = new TlqcnProperties();
        tlqcnProperties.getRunner().setWatchdogTimeoutSec(1); // 1 秒看门狗，方便单元测试快速验证
        TlqcnProperties.FunctionTestConfig fc = new TlqcnProperties.FunctionTestConfig();
        fc.setTopic("persistent://public/default/orig");
        fc.setMsgNum(6);
        tlqcnProperties.setFunctionTestConfig(fc);

        fakeCases = new FakeCases();
        ctx = new GenericApplicationContext();
        ctx.registerBean("fakeCases", FakeCases.class, () -> fakeCases);
        ctx.refresh();
        TestCaseRegistry registry = new TestCaseRegistry(ctx, tlqcnProperties);

        testResultRegistry = new TestResultRegistry();

        testRunnerService = new TestRunnerService(
                mock(RotTestService.class), mock(AotTestService.class),
                mock(KotTestService.class), mock(MotTestService.class), mock(JmsTestService.class),
                tlqcnProperties, registry, testResultRegistry
        );
        testRunnerService.init();
    }

    @AfterEach
    public void tearDown() {
        testRunnerService.stopCurrentTest();
        testRunnerService.destroy();
        ctx.close();
    }

    private void on(String caseKey, Consumer<CaseParams> r) {
        fakeCases.hook = (k, p) -> {
            if (caseKey.equals(k)) {
                r.accept(p);
            }
        };
    }

    @Test
    public void testWatchdogTimeoutFiresOnHangingCase() throws Exception {
        // 模拟 syncSendTest 挂起（例如模拟网络死锁休眠 5 秒，超过看门狗 1 秒时限）
        on("syncSendTest", p ->{
            try {
                Thread.sleep(5000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        });

        // 显式传 watchdogTimeoutSec=1（syncSendTest 默认估算时限高于 1s，必须以界面参数为准）
        Map<String, Object> override = new HashMap<>();
        override.put("watchdogTimeoutSec", "1");
        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", override);
        future.get(5, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result, "用例执行后应存在结果记录");
        assertEquals("FAILED", result.getStatus(), "看门狗超时用例应被判决为 FAILED");
        assertTrue(result.getErrorMessage() != null && result.getErrorMessage().contains("用例执行超时熔断"),
                "错误信息应明确指示看门狗超时熔断，实际为: " + result.getErrorMessage());
        assertTrue(result.getDurationMs() >= 900, "耗时应接近 1 秒看门狗阈值");
        assertNull(TestLogHelper.allPass(), "用例结束后判定上下文必须被解除");
    }

    @Test
    public void testNoVerdictIsTreatedAsFailed() throws Exception {
        // 用例正常返回但从未调用 logVerdict（桩用例 / 断言未执行）：不得记为通过
        on("syncSendTest", p ->{ });

        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap());
        future.get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result);
        assertEquals("FAILED", result.getStatus(), "无判定的用例必须按失败处理");
        assertTrue(result.getSummary().contains("未产出任何判定"), "摘要应说明未产出判定: " + result.getSummary());
    }

    @Test
    public void testVerdictFailInWorkerThreadIsRecordedAsFailed() throws Exception {
        // 回归用例：判定在工作线程写入，调度线程必须能读到（曾因 ThreadLocal 跨线程丢失而全部误记为 SUCCESS）
        on("syncSendTest", p ->TestLogHelper.logVerdict(LOG, MARKER, "POC-1.2", "同步发送", false,
                "同步发送验证未达预期: 发送成功=7/10, 消费接收=5/10", "丢失消息数=5"));

        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap());
        future.get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result);
        assertEquals("FAILED", result.getStatus(), "工作线程中的失败判定必须落账为 FAILED");
        assertTrue(result.getSummary().contains("发送成功=7/10"), result.getSummary());
        assertTrue(result.getSummary().contains("丢失消息数=5"), "关键数据应附加到摘要: " + result.getSummary());
    }

    @Test
    public void testVerdictPassIsRecordedAsSuccess() throws Exception {
        on("syncSendTest", p ->TestLogHelper.logVerdict(LOG, MARKER, "POC-1.2", "同步发送", true,
                "发送10/10 接收10/10", "耗时=120ms"));

        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap());
        future.get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result);
        assertEquals("SUCCESS", result.getStatus());
        assertTrue(result.getSummary().contains("发送10/10"));
    }

    @Test
    public void testMultipleVerdictsAggregateWithAnd() throws Exception {
        on("syncSendTest", p ->{
            TestLogHelper.logVerdict(LOG, MARKER, "A", "子判定1", true, "模式一通过", null);
            TestLogHelper.logVerdict(LOG, MARKER, "B", "子判定2", false, "模式二失败", "顺序错乱=3");
            TestLogHelper.logVerdict(LOG, MARKER, "C", "外层汇总", true, "外层误判通过", null);
        });

        testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap()).get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertEquals("FAILED", result.getStatus(), "多判定取 AND，任一失败即失败");
        assertTrue(result.getSummary().contains("含 1 条子判定未通过"), result.getSummary());
    }

    @Test
    public void testSkippedIsNotCountedAsSuccessOrFailure() throws Exception {
        on("gmTlsTest", p ->TestLogHelper.logSkipped(LOG, MARKER, "POC-6.3", "国密TLS", "桩用例: 需国密环境"));

        testRunnerService.runSingleCase("gmTlsTest", Collections.emptyMap()).get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("gmTlsTest");
        assertEquals(TestResultRegistry.STATUS_SKIPPED, result.getStatus());
        assertTrue(result.getSummary().contains("需国密环境"));
        assertTrue(testRunnerService.getFailedCaseKeys().isEmpty(), "SKIPPED 不应进入失败重跑列表");
    }

    @Test
    public void testOverrideParamsArePassedExplicitlyWithoutMutatingConfig() throws Exception {
        Map<String, Object> override = new HashMap<>();
        override.put("topic", "persistent://public/default/temp_topic");
        override.put("msgNum", "99");
        override.put("consumerNum", "   "); // 空白值应被忽略

        AtomicReference<CaseParams> seen = new AtomicReference<>();
        on("syncSendTest", seen::set);
        testRunnerService.runSingleCase("syncSendTest", override).get(3, TimeUnit.SECONDS);

        // 用例通过 CaseParams 拿到 合并后的生效参数：覆盖值生效、空白值回落默认
        assertEquals("persistent://public/default/temp_topic", seen.get().getString("topic", null));
        assertEquals(99, seen.get().getInt("msgNum", -1));
        assertEquals(0, seen.get().getInt("consumerNum", -1), "空白 consumerNum 不覆盖默认值 0");

        // 共享配置对象不再被临时参数污染
        TlqcnProperties.FunctionTestConfig fc = tlqcnProperties.getFunctionTestConfig();
        assertEquals("persistent://public/default/orig", fc.getTopic());
        assertEquals(6, fc.getMsgNum());

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertEquals("persistent://public/default/temp_topic", result.getExecutedParams().get("topic"));
    }

    @Test
    public void testUnregisteredCaseIsRejected() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> testRunnerService.runSingleCase("notExistsTest", Collections.emptyMap()));
        assertTrue(ex.getMessage().contains("notExistsTest"));
    }

    @Test
    public void testWatchdogUsesAnnotationTimeoutAndParamEstimate() {
        TestCaseMeta failover = testRunnerService.getCaseMeta("failoverTest");
        assertEquals(240_000L, testRunnerService.getWatchdogTimeoutMs("failoverTest", failover.getParams()),
                "固定等待型用例取注解 timeoutSec");

        TestCaseMeta ttl = testRunnerService.getCaseMeta("messageTtlTest");
        assertEquals(120_000L, testRunnerService.getWatchdogTimeoutMs("messageTtlTest", ttl.getParams()),
                "ttlSec=10 时估算 60+30=90 < 注解 120，取 120");
        assertEquals(390_000L,
                testRunnerService.getWatchdogTimeoutMs("messageTtlTest", Map.of("ttlSec", "110")),
                "ttlSec=110 时估算 60+330=390 > 注解 120，取估算值");

        TestCaseMeta perf = testRunnerService.getCaseMeta("perfS2cTest");
        assertEquals(90_000L, testRunnerService.getWatchdogTimeoutMs("perfS2cTest", perf.getParams()),
                "压测用例 = testTimePerCase + 60s 缓冲");
    }
}
