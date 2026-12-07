package com.tongtech.cntest.registry;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.report.TestReportService;
import com.tongtech.cntest.runner.TestRunnerService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

class RegistryPersistenceAndReportTest {

    @Test
    void restoreConvertsStaleRunningCaseAndRunToInterrupted(@TempDir Path tempDir) {
        TlqcnProperties props = new TlqcnProperties();
        props.getRunner().setResultDir(tempDir.toString());
        JsonResultPersistence persistence = new JsonResultPersistence(props);

        TestResultRegistry reg1 = new TestResultRegistry();
        reg1.setPersistence(persistence);
        TestRun run = reg1.startRun(TestRun.TRIGGER_MANUAL, List.of("syncSendTest"), Collections.emptyMap());
        reg1.startRunning("syncSendTest", Collections.emptyMap());
        // 模拟进程突然崩溃，未调用 recordSuccess / finishRun

        TestResultRegistry reg2 = new TestResultRegistry();
        reg2.setPersistence(persistence);
        reg2.init();

        TestResult recovered = reg2.getResult("syncSendTest");
        assertNotNull(recovered, "重启恢复后应保留被中断的用例结果");
        assertEquals(TestResultRegistry.STATUS_FAILED, recovered.getStatus());
        assertTrue(recovered.getSummary().contains("中断"));

        TestRun recoveredRun = reg2.getRun(run.getRunId());
        assertNotNull(recoveredRun);
        assertEquals(TestRun.STATUS_STOPPED, recoveredRun.getStatus());
        assertEquals(1, recoveredRun.getFailedCount());
    }

    @Test
    void reportBuildViewDoesNotWipeOldRunCountsAfterHistoryEvictionAndReturnsNullForUnknownRunId() {
        TestResultRegistry registry = new TestResultRegistry();
        registry.setMaxHistorySize(2);
        TestRun oldRun = registry.startRun(TestRun.TRIGGER_BATCH, List.of("caseA"), Collections.emptyMap());
        registry.startRunning("caseA", Collections.emptyMap());
        registry.recordSuccess("caseA", 10, "ok", Collections.emptyMap());
        registry.finishRun(TestRun.STATUS_FINISHED);
        assertEquals(1, oldRun.getSuccessCount());

        // 写入更多记录把 oldRun 的历史明细淘汰出 maxHistorySize=2
        TestRun r2 = registry.startRun(TestRun.TRIGGER_MANUAL, List.of("caseB"), Collections.emptyMap());
        registry.recordSuccess("caseB", 10, "ok", Collections.emptyMap());
        registry.finishRun(TestRun.STATUS_FINISHED);
        TestRun r3 = registry.startRun(TestRun.TRIGGER_MANUAL, List.of("caseC"), Collections.emptyMap());
        registry.recordSuccess("caseC", 10, "ok", Collections.emptyMap());
        registry.finishRun(TestRun.STATUS_FINISHED);

        TestReportService reportService = new TestReportService(registry, mock(TestRunnerService.class));
        TestReportService.RunView oldView = reportService.buildView(oldRun.getRunId());
        assertNotNull(oldView);
        assertEquals(1, oldView.run.getSuccessCount(), "老批次明细被淘汰后，导出报告不得把其历史通过数清零");
        assertEquals(1, oldRun.getSuccessCount(), "原始共享 TestRun 不得被修改");

        assertNull(reportService.buildView("non-existent-run-id"), "显式指定不存在的 runId 应返回 null");
    }
}
