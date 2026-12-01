package com.tongtech.cntest.report;

import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.TestRunnerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class TestReportServiceTest {

    private TestResultRegistry registry;
    private TestReportService service;

    @BeforeEach
    public void setUp() {
        registry = new TestResultRegistry();
        TestRunnerService runner = mock(TestRunnerService.class);
        when(runner.getCaseMeta("syncSendTest")).thenReturn(TestCaseMeta.builder()
                .caseKey("syncSendTest").name("同步发送测试").category("FUNCTION").pocSection("POC 1.2").build());
        when(runner.getCaseMeta("gmTlsTest")).thenReturn(TestCaseMeta.builder()
                .caseKey("gmTlsTest").name("国密TLS").category("FUNCTION").pocSection("POC 6.3").build());
        when(runner.getCaseMeta("delayMessageTest")).thenReturn(TestCaseMeta.builder()
                .caseKey("delayMessageTest").name("延迟消息").category("FUNCTION").pocSection("POC 3.1").build());
        service = new TestReportService(registry, runner);
    }

    @Test
    public void testRunLifecycleAndReport() {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("TLQ-CN service-url", "tlqcn://10.0.0.1:6650");
        List<String> keys = List.of("syncSendTest", "gmTlsTest", "delayMessageTest");
        TestRun run = registry.startRun(TestRun.TRIGGER_BATCH, keys, env);
        assertEquals(TestRun.STATUS_RUNNING, run.getStatus());

        registry.startRunning("syncSendTest", Collections.singletonMap("msgNum", 10));
        registry.recordSuccess("syncSendTest", 120, "发送10/10 接收10/10", Collections.singletonMap("msgNum", 10));
        registry.startRunning("gmTlsTest", Collections.emptyMap());
        registry.recordSkipped("gmTlsTest", 1, "桩用例: 需国密环境", Map.of("serviceUrl", "tlqcn://x"));
        registry.finishRun(TestRun.STATUS_STOPPED); // 第三个用例未执行到

        assertEquals(TestRun.STATUS_STOPPED, run.getStatus());
        assertEquals(1, run.getSuccessCount());
        assertEquals(0, run.getFailedCount());
        assertEquals(1, run.getSkippedCount());
        assertEquals(1, run.getNotRunCount());
        assertEquals(run.getRunId(), registry.getResult("syncSendTest").getRunId());

        TestReportService.RunView view = service.buildView(run.getRunId());
        assertEquals(3, view.results.size());
        assertEquals("NOT_RUN", view.results.get(2).getStatus(), "未执行到的用例应以 NOT_RUN 体现在报告中");

        String md = service.toMarkdown(view);
        assertTrue(md.contains(run.getRunId()));
        assertTrue(md.contains("tlqcn://10.0.0.1:6650"), "报告应包含环境信息");
        assertTrue(md.contains("BATCH（批量）"));
        assertTrue(md.contains("通过 1 / 失败 0 / 跳过 1 / 未执行 1"));
        assertTrue(md.contains("**SKIPPED**"));
        assertTrue(md.contains("桩用例: 需国密环境"));
        assertTrue(md.contains("serviceUrl=tlqcn://x"), "非通过用例应附执行参数");
        assertTrue(md.contains("NOT_RUN"));

        String html = service.toHtml(view);
        assertTrue(html.contains("<!DOCTYPE html>"));
        assertTrue(html.contains("class=\"SKIPPED\""));
        assertTrue(html.contains("&lt;") || !html.contains("<syncSendTest>"), "HTML 需转义用例内容");
    }

    @Test
    public void testSyntheticViewWhenNoRuns() {
        registry.recordFailure("delayMessageTest", 5, "发送失败", Collections.emptyMap());
        TestReportService.RunView view = service.buildView(null);
        assertTrue(view.synthetic);
        assertEquals(1, view.run.getFailedCount());
        assertTrue(service.toMarkdown(view).contains("发送失败"));
    }

    @Test
    public void testMarkdownEscapesPipeAndNewline() {
        registry.startRun(TestRun.TRIGGER_MANUAL, List.of("syncSendTest"), null);
        registry.recordFailure("syncSendTest", 3, "第一行 | 含管道\n第二行", null);
        registry.finishRun(TestRun.STATUS_FINISHED);
        String md = service.toMarkdown(service.buildView(null));
        assertTrue(md.contains("第一行 \\| 含管道"), "管道符必须转义");
        assertFalse(md.contains("| 第一行 | 含管道\n"), "换行不得破坏表格");
    }
}
