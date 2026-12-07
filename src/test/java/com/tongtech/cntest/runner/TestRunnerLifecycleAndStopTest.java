package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.perf.PerfMetricsSupport;
import com.tongtech.cntest.utils.CaseContext;
import com.tongtech.cntest.utils.TestLogHelper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.context.support.GenericApplicationContext;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class TestRunnerLifecycleAndStopTest {

    public static class BatchFakeCases {
        volatile CountDownLatch firstStarted = new CountDownLatch(1);
        final AtomicInteger secondExecuted = new AtomicInteger(0);

        @TestCase(key = "caseOne", name = "用例1", category = "FUNCTION", switchKey = "enabled-sync-send-test")
        public void caseOne() throws InterruptedException {
            firstStarted.countDown();
            Thread.sleep(5000);
        }

        @TestCase(key = "caseTwo", name = "用例2", category = "FUNCTION", switchKey = "enabled-async-send-test")
        public void caseTwo() {
            secondExecuted.incrementAndGet();
            TestLogHelper.logVerdict(LoggerFactory.getLogger("TEST"), null, "T", "用例2", true, "ok", "d=2");
        }
    }

    public static class DuplicateKeyCases {
        @TestCase(key = "dupKey", name = "A", category = "FUNCTION")
        public void a() { }

        @TestCase(key = "dupKey", name = "B", category = "FUNCTION")
        public void b() { }
    }

    private GenericApplicationContext ctx;
    private TestRunnerService runner;
    private TestResultRegistry registry;
    private BatchFakeCases cases;

    @BeforeEach
    void setUp() {
        TlqcnProperties props = new TlqcnProperties();
        props.setFunctionTestConfig(new TlqcnProperties.FunctionTestConfig());
        cases = new BatchFakeCases();
        ctx = new GenericApplicationContext();
        ctx.registerBean("batchFakeCases", BatchFakeCases.class, () -> cases);
        ctx.refresh();
        TestCaseRegistry caseRegistry = new TestCaseRegistry(ctx, props);
        registry = new TestResultRegistry();
        runner = new TestRunnerService(props, caseRegistry, registry);
        runner.init();
    }

    @AfterEach
    void tearDown() {
        runner.stopCurrentTest();
        runner.destroy();
        ctx.close();
        TestLogHelper.unbind();
    }

    @Test
    void stopBatchRunPreventsGhostCasesFinishesRunAndAllowsRestart() throws Exception {
        runner.runBatchCases(List.of("caseOne", "caseTwo"));
        assertTrue(cases.firstStarted.await(3, TimeUnit.SECONDS), "caseOne 应已开始执行");

        assertTrue(runner.stopCurrentTest(), "stopCurrentTest 应返回 true");
        assertFalse(runner.isBusy(), "停止后应立即恢复空闲");

        // 等待旧线程完全退出，确认 caseTwo 没有作为幽灵批次被继续执行
        Thread.sleep(300);
        assertEquals(0, cases.secondExecuted.get(), "停止批处理后，后续 caseTwo 不得继续执行");
        assertEquals(1, registry.getHistory().size(), "停止的单条用例不应产生重复的 FAILED 历史记录");
        assertEquals(TestRun.STATUS_STOPPED, registry.getRuns().get(0).getStatus(), "被停止的 TestRun 必须结束为 STOPPED");

        // 停止后立即发起新一轮执行，验证不会死锁
        CompletableFuture<Void> nextRun = runner.runSingleCase("caseTwo", Collections.emptyMap());
        nextRun.get(3, TimeUnit.SECONDS);
        assertFalse(runner.isBusy());
        TestResult r2 = registry.getResult("caseTwo");
        assertNotNull(r2);
        assertEquals("SUCCESS", r2.getStatus());
    }

    @Test
    void duplicateCaseKeyFailsFastDuringScan() {
        GenericApplicationContext dupCtx = new GenericApplicationContext();
        try {
            dupCtx.registerBean("dup", DuplicateKeyCases.class, DuplicateKeyCases::new);
            dupCtx.refresh();
            TestCaseRegistry dupRegistry = new TestCaseRegistry(dupCtx, new TlqcnProperties());
            IllegalStateException ex = assertThrows(IllegalStateException.class, dupRegistry::ensureScanned);
            assertTrue(ex.getMessage().contains("dupKey"));
        } finally {
            dupCtx.close();
        }
    }

    @Test
    void perfVerdictWritesContextOnlyOnceAndReservoirSamplesBeyondCapacity() {
        CaseContext bound = TestLogHelper.bind();
        PerfMetricsSupport perf = new PerfMetricsSupport() {
            void emit() {
                logPerfVerdict("P-1", "压测", true, "TPS=1000", "唯一明细=42");
            }
            void sampleMany() {
                for (int i = 1; i <= 25_000; i++) {
                    recordAllTimeS2c(i);
                }
            }
            List<Long> snap() {
                return snapshotAllTimeS2cSamples();
            }
        };
        try {
            // 调用受保护方法验证不重复写入 CaseContext
            var emitMethod = perf.getClass().getDeclaredMethod("emit");
            emitMethod.invoke(perf);
            assertEquals(1, bound.getVerdicts().size(), "logPerfVerdict 仅应向 CaseContext 写入一次");
            assertEquals("唯一明细=42", bound.detailText(), "关键数据不得重复拼接");

            var sampleMethod = perf.getClass().getDeclaredMethod("sampleMany");
            sampleMethod.invoke(perf);
            @SuppressWarnings("unchecked")
            List<Long> samples = (List<Long>) perf.getClass().getDeclaredMethod("snap").invoke(perf);
            assertEquals(20_000, samples.size());
            assertTrue(samples.stream().anyMatch(v -> v > 20_000L), "蓄水池采样必须覆盖前 20000 条之后的样本");
        } catch (Exception e) {
            fail(e);
        } finally {
            TestLogHelper.unbind(bound);
        }
    }
}
