package com.tongtech.cntest.controller;

import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestCaseRunRequest;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.report.TestReportService;
import com.tongtech.cntest.runner.TestRunnerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * 测试用例执行与结果查询控制器
 */
@Slf4j
@RestController
@RequestMapping("/api/test")
public class TestExecutionController {

    private final TestRunnerService testRunnerService;
    private final TestResultRegistry testResultRegistry;
    private final TestReportService reportService;

    @Autowired
    public TestExecutionController(TestRunnerService testRunnerService,
                                   TestResultRegistry testResultRegistry,
                                   TestReportService reportService) {
        this.testRunnerService = testRunnerService;
        this.testResultRegistry = testResultRegistry;
        this.reportService = reportService;
    }

    /**
     * 获取所有注册的用例列表
     */
    @GetMapping("/cases")
    public ResponseEntity<List<TestCaseMeta>> getCases() {
        return ResponseEntity.ok(testRunnerService.getAllCases());
    }

    /**
     * 获取当前所有用例的执行结果
     */
    @GetMapping("/results")
    public ResponseEntity<Map<String, TestResult>> getResults() {
        return ResponseEntity.ok(testResultRegistry.getAllResults());
    }

    /**
     * 获取当前的调度执行状态
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("isBusy", testRunnerService.isBusy());
        status.put("currentRunningCaseKey", testRunnerService.getCurrentRunningCaseKey());
        status.put("currentRun", testResultRegistry.getCurrentRun());
        return ResponseEntity.ok(status);
    }

    /**
     * 获取历史运行批次（新在前）
     */
    @GetMapping("/runs")
    public ResponseEntity<List<TestRun>> getRuns() {
        return ResponseEntity.ok(testResultRegistry.getRuns());
    }

    /**
     * 获取历史执行记录（新在前）
     */
    @GetMapping("/history")
    public ResponseEntity<List<TestResult>> getHistory(
            @RequestParam(value = "limit", defaultValue = "200") int limit) {
        List<TestResult> history = testResultRegistry.getHistory();
        return ResponseEntity.ok(history.subList(0, Math.min(Math.max(limit, 0), history.size())));
    }

    /**
     * 导出测试报告（format=md|html；runId 为空取最近一次运行）
     */
    @GetMapping("/report")
    public ResponseEntity<byte[]> exportReport(
            @RequestParam(value = "runId", required = false) String runId,
            @RequestParam(value = "format", defaultValue = "md") String format) {
        TestReportService.RunView view = reportService.buildView(runId);
        if (view == null) {
            return ResponseEntity.notFound().build();
        }
        String id = view.run.getRunId();
        boolean html = "html".equalsIgnoreCase(format);
        String content = html ? reportService.toHtml(view) : reportService.toMarkdown(view);
        String fileName = "tlqcn-report-" + id + (html ? ".html" : ".md");
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + fileName + "\"")
                .header(HttpHeaders.CONTENT_TYPE, (html ? "text/html" : "text/markdown") + "; charset=utf-8")
                .body(content.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * 触发执行单个用例（支持临时覆盖参数）
     */
    @PostMapping("/run/{caseKey}")
    public ResponseEntity<Map<String, Object>> runSingleCase(
            @PathVariable("caseKey") String caseKey,
            @RequestBody(required = false) TestCaseRunRequest request) {

        if (testRunnerService.getCaseMeta(caseKey) == null) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "未找到用例: " + caseKey));
        }

        Map<String, Object> overrideParams = (request != null) ? request.getOverrideParams() : Collections.emptyMap();
        java.util.concurrent.CompletableFuture<Void> future = testRunnerService.runSingleCase(caseKey, overrideParams);
        ResponseEntity<Map<String, Object>> rejected = checkImmediateRejection(future);
        if (rejected != null) {
            return rejected;
        }

        Map<String, Object> resp = new HashMap<>();
        resp.put("message", "用例已启动执行");
        resp.put("caseKey", caseKey);
        return ResponseEntity.ok(resp);
    }

    /**
     * 批量执行选中的用例（支持纯列表或携带参数重载的对象）
     */
    @PostMapping("/run-batch")
    public ResponseEntity<Map<String, Object>> runBatchCases(@RequestBody(required = false) Object body) {
        List<String> caseKeys = new ArrayList<>();
        Map<String, Map<String, Object>> caseOverrides = null;

        if (body instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof String s && !s.isBlank()) {
                    caseKeys.add(s);
                }
            }
        } else if (body instanceof Map<?, ?> map) {
            Object keysObj = map.get("caseKeys");
            if (keysObj instanceof List<?> list) {
                for (Object item : list) {
                    if (item instanceof String s && !s.isBlank()) {
                        caseKeys.add(s);
                    }
                }
            }
            Object overridesObj = map.get("caseOverrides");
            if (overridesObj instanceof Map<?, ?> rawOverrides) {
                caseOverrides = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : rawOverrides.entrySet()) {
                    if (entry.getKey() instanceof String k && entry.getValue() instanceof Map<?, ?> paramMap) {
                        Map<String, Object> cleanParams = new LinkedHashMap<>();
                        for (Map.Entry<?, ?> pe : paramMap.entrySet()) {
                            if (pe.getKey() instanceof String pk) {
                                cleanParams.put(pk, pe.getValue());
                            }
                        }
                        caseOverrides.put(k, cleanParams);
                    }
                }
            }
        }

        if (caseKeys.isEmpty()) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "用例列表不能为空"));
        }

        java.util.concurrent.CompletableFuture<Void> future = testRunnerService.runBatchCases(caseKeys, caseOverrides);
        ResponseEntity<Map<String, Object>> rejected = checkImmediateRejection(future);
        if (rejected != null) {
            return rejected;
        }
        return ResponseEntity.ok(Collections.singletonMap("message", "已批量启动 " + caseKeys.size() + " 个用例"));
    }

    /**
     * 一键执行所有开启的用例
     */
    @PostMapping("/run-all")
    public ResponseEntity<Map<String, Object>> runAllEnabledCases() {
        java.util.concurrent.CompletableFuture<Void> future = testRunnerService.runAllEnabledCases();
        ResponseEntity<Map<String, Object>> rejected = checkImmediateRejection(future);
        if (rejected != null) {
            return rejected;
        }
        return ResponseEntity.ok(Collections.singletonMap("message", "已启动所有开启的用例"));
    }

    /**
     * 一键重跑当前所有失败用例（沿用原覆盖参数并标记为 RERUN_FAILED）
     */
    @PostMapping("/run-failed")
    public ResponseEntity<Map<String, Object>> runFailedCases() {
        List<String> failedKeys = testRunnerService.getFailedCaseKeys();
        if (failedKeys.isEmpty()) {
            return ResponseEntity.ok(Collections.singletonMap("message", "当前暂无失败用例，无需重跑"));
        }
        java.util.concurrent.CompletableFuture<Void> future = testRunnerService.runFailedCases();
        ResponseEntity<Map<String, Object>> rejected = checkImmediateRejection(future);
        if (rejected != null) {
            return rejected;
        }
        Map<String, Object> resp = new HashMap<>();
        resp.put("message", "已启动重跑 " + failedKeys.size() + " 个失败用例");
        resp.put("caseKeys", failedKeys);
        return ResponseEntity.ok(resp);
    }

    /**
     * 终止当前正在运行的测试
     */
    @PostMapping("/stop")
    public ResponseEntity<Map<String, Object>> stopTest() {
        boolean stopped = testRunnerService.stopCurrentTest();
        Map<String, Object> resp = new HashMap<>();
        resp.put("stopped", stopped);
        resp.put("message", stopped ? "已成功发送终止信号" : "当前无正在运行的测试任务");
        return ResponseEntity.ok(resp);
    }

    /**
     * 清空结果看板与历史
     */
    @PostMapping("/clear")
    public ResponseEntity<Map<String, Object>> clearResults() {
        if (testRunnerService.isBusy()) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "测试执行中禁止清空结果看板，请先停止或等待完成"));
        }
        testResultRegistry.clearResults();
        return ResponseEntity.ok(Collections.singletonMap("message", "结果看板已清空"));
    }

    private ResponseEntity<Map<String, Object>> checkImmediateRejection(java.util.concurrent.CompletableFuture<Void> future) {
        if (future != null && future.isCompletedExceptionally()) {
            try {
                future.getNow(null);
            } catch (java.util.concurrent.CompletionException ex) {
                Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                String msg = cause.getMessage() != null ? cause.getMessage() : "启动测试失败";
                return ResponseEntity.badRequest().body(Collections.singletonMap("message", msg));
            } catch (Exception ex) {
                return ResponseEntity.badRequest().body(Collections.singletonMap("message",
                        ex.getMessage() != null ? ex.getMessage() : "启动测试失败"));
            }
        }
        return null;
    }
}

