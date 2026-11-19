package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.service.api.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class TestRunnerServiceWatchdogTest {

    private TestRunnerService testRunnerService;
    private FunctionTestService functionTestService;
    private RotTestService rotTestService;
    private AotTestService aotTestService;
    private KotTestService kotTestService;
    private MotTestService motTestService;
    private JmsTestService jmsTestService;
    private PerfTestService perfTestService;
    private TlqcnProperties tlqcnProperties;
    private TestResultRegistry testResultRegistry;

    @BeforeEach
    public void setUp() {
        functionTestService = mock(FunctionTestService.class);
        rotTestService = mock(RotTestService.class);
        aotTestService = mock(AotTestService.class);
        kotTestService = mock(KotTestService.class);
        motTestService = mock(MotTestService.class);
        jmsTestService = mock(JmsTestService.class);
        perfTestService = mock(PerfTestService.class);

        tlqcnProperties = new TlqcnProperties();
        tlqcnProperties.getRunner().setWatchdogTimeoutSec(1); // 1 秒看门狗，方便单元测试快速验证

        testResultRegistry = new TestResultRegistry();

        testRunnerService = new TestRunnerService(
                functionTestService, rotTestService, aotTestService, kotTestService,
                motTestService, jmsTestService, perfTestService, tlqcnProperties,
                testResultRegistry
        );
        testRunnerService.init();
    }

    @AfterEach
    public void tearDown() {
        testRunnerService.stopCurrentTest();
    }

    @Test
    public void testWatchdogTimeoutFiresOnHangingCase() throws Exception {
        // 模拟 syncSendTest 挂起（例如模拟网络死锁休眠 5 秒，超过看门狗 1 秒时限）
        doAnswer(invocation -> {
            Thread.sleep(5000);
            return null;
        }).when(functionTestService).syncSendTest();

        // 执行单用例
        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap());
        future.get(5, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result, "用例执行后应存在结果记录");
        assertEquals("FAILED", result.getStatus(), "看门狗超时用例应被判决为 FAILED");
        assertTrue(result.getErrorMessage() != null && result.getErrorMessage().contains("用例执行超时熔断"),
                "错误信息应明确指示看门狗超时熔断，实际为: " + result.getErrorMessage());
        assertTrue(result.getDurationMs() >= 900, "耗时应接近 1 秒看门狗阈值");
    }

    @Test
    public void testNormalCasePassesWithinWatchdogTime() throws Exception {
        // 正常用例瞬间返回
        doNothing().when(functionTestService).syncSendTest();

        CompletableFuture<Void> future = testRunnerService.runSingleCase("syncSendTest", Collections.emptyMap());
        future.get(3, TimeUnit.SECONDS);

        TestResult result = testResultRegistry.getResult("syncSendTest");
        assertNotNull(result);
        assertEquals("SUCCESS", result.getStatus(), "正常执行的用例应为 SUCCESS");
    }
}
