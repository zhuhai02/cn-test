package com.tongtech.cntest.report;

import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.TestRunnerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 测试报告生成：按 Run 聚合结果 + 环境快照，输出 Markdown / HTML
 */
@Slf4j
@Service
public class TestReportService {

    private static final Map<String, String> CATEGORY_NAME = Map.of(
            "FUNCTION", "原生功能", "ROT", "RocketMQ 协议", "AOT", "AMQP 协议",
            "KOT", "Kafka 协议", "MOT", "MQTT 协议", "JMS", "JMS 规范", "PERF", "性能压测");

    private final TestResultRegistry registry;
    private final TestRunnerService runnerService;

    @Autowired
    public TestReportService(TestResultRegistry registry, TestRunnerService runnerService) {
        this.registry = registry;
        this.runnerService = runnerService;
    }

    /**
     * 报告视图：一次 Run 及其用例结果（按计划顺序）
     */
    public static class RunView {
        public TestRun run;
        public List<TestResult> results = new ArrayList<>();
        public boolean synthetic; // 无 Run 记录时，由当前看板结果合成
    }

    /**
     * 构建报告视图。runId 为空时取最近一次 Run（无 Run 时用当前看板合成）；显式指定不存在的 runId 时返回 null。
     * 报告渲染只读副本，绝不修改共享的 TestRun 对象（避免并发撕裂或历史明细淘汰后把老批次计数清零）。
     */
    public RunView buildView(String runId) {
        RunView view = new RunView();
        TestRun run = null;
        if (runId != null && !runId.isBlank()) {
            run = registry.getRun(runId);
            if (run == null) {
                return null;
            }
        } else {
            List<TestRun> runs = registry.getRuns();
            if (!runs.isEmpty()) {
                run = runs.get(0);
            }
        }
        if (run != null) {
            TestRun snapshotRun = TestRun.builder()
                    .runId(run.getRunId())
                    .trigger(run.getTrigger())
                    .startTime(run.getStartTime())
                    .endTime(run.getEndTime())
                    .status(run.getStatus())
                    .caseKeys(run.getCaseKeys() != null ? new ArrayList<>(run.getCaseKeys()) : new ArrayList<>())
                    .environment(run.getEnvironment() != null ? new LinkedHashMap<>(run.getEnvironment()) : new LinkedHashMap<>())
                    .successCount(run.getSuccessCount())
                    .failedCount(run.getFailedCount())
                    .skippedCount(run.getSkippedCount())
                    .notRunCount(run.getNotRunCount())
                    .build();
            view.run = snapshotRun;
            Map<String, TestResult> ofRun = registry.latestResultsOfRun(run.getRunId());
            for (String key : snapshotRun.getCaseKeys()) {
                TestResult r = ofRun.get(key);
                if (r == null) {
                    r = TestResult.builder().caseKey(key).status("NOT_RUN")
                            .summary("本次运行未执行到该用例（或明细已因历史上限淘汰）").build();
                }
                view.results.add(r);
            }
            // 仅当有明细或仍在运行时重算副本计数，避免历史明细被淘汰后把已结束批次的历史统计覆写为 0
            if (!ofRun.isEmpty() || TestRun.STATUS_RUNNING.equals(snapshotRun.getStatus())) {
                snapshotRun.recount(ofRun);
            }
            return view;
        }
        view.synthetic = true;
        view.run = TestRun.builder()
                .runId("current")
                .trigger("CURRENT_BOARD")
                .startTime("-").endTime("-").status(TestRun.STATUS_FINISHED)
                .environment(new LinkedHashMap<>())
                .build();
        List<String> keys = new ArrayList<>();
        for (Map.Entry<String, TestResult> e : registry.getAllResults().entrySet()) {
            keys.add(e.getKey());
            view.results.add(e.getValue());
        }
        view.run.setCaseKeys(keys);
        view.run.recount(registry.getAllResults());
        return view;
    }

    public String toMarkdown(RunView view) {
        TestRun run = view.run;
        StringBuilder sb = new StringBuilder();
        sb.append("# TLQ-CN 测试报告\n\n");
        sb.append("| 项目 | 值 |\n| :--- | :--- |\n");
        row(sb, "运行编号", run.getRunId());
        row(sb, "触发方式", triggerName(run.getTrigger()));
        row(sb, "开始时间", nz(run.getStartTime()));
        row(sb, "结束时间", nz(run.getEndTime()));
        row(sb, "运行状态", run.getStatus());
        row(sb, "结果统计", String.format("通过 %d / 失败 %d / 跳过 %d / 未执行 %d（合计 %d）",
                run.getSuccessCount(), run.getFailedCount(), run.getSkippedCount(), run.getNotRunCount(),
                run.getCaseKeys().size()));
        row(sb, "报告生成时间", java.time.LocalDateTime.now().toString().replace('T', ' '));

        if (!run.getEnvironment().isEmpty()) {
            sb.append("\n## 测试环境\n\n| 项 | 值 |\n| :--- | :--- |\n");
            for (Map.Entry<String, String> e : run.getEnvironment().entrySet()) {
                row(sb, e.getKey(), e.getValue());
            }
        }

        sb.append("\n## 结果总览\n\n");
        String currentCategory = null;
        for (TestResult r : view.results) {
            TestCaseMeta meta = runnerService.getCaseMeta(r.getCaseKey());
            String category = meta != null ? meta.getCategory() : "-";
            if (!category.equals(currentCategory)) {
                currentCategory = category;
                sb.append(String.format("\n### %s\n\n", CATEGORY_NAME.getOrDefault(category, category)));
                sb.append("| # | 用例 | POC | 状态 | 耗时(ms) | 结论摘要 |\n| :--- | :--- | :--- | :--- | ---: | :--- |\n");
            }
            String summary = oneLine(r.getSummary(), 160);
            sb.append(String.format("| %s | %s | %s | **%s** | %s | %s |\n",
                    r.getCaseKey(), meta != null ? nz(meta.getName()) : "-", meta != null ? nz(meta.getPocSection()) : "-",
                    statusName(r.getStatus()), r.getDurationMs() != null ? r.getDurationMs() : "-",
                    escapeCell(summary)));
        }

        sb.append("\n## 失败 / 跳过用例详情\n\n");
        boolean any = false;
        for (TestResult r : view.results) {
            if (TestResultRegistry.STATUS_SUCCESS.equals(r.getStatus())) {
                continue;
            }
            any = true;
            TestCaseMeta meta = runnerService.getCaseMeta(r.getCaseKey());
            sb.append(String.format("### %s — %s\n\n", r.getCaseKey(), meta != null ? meta.getName() : "-"));
            if (meta != null && meta.getDescription() != null) {
                sb.append("> ").append(meta.getDescription()).append("\n\n");
            }
            sb.append("- 状态: **").append(statusName(r.getStatus())).append("**\n");
            sb.append("- 耗时: ").append(r.getDurationMs() != null ? r.getDurationMs() + " ms" : "-").append("\n");
            sb.append("- 开始/结束: ").append(nz(r.getStartTime())).append(" ~ ").append(nz(r.getEndTime())).append("\n");
            sb.append("- 结论: ").append(nz(oneLine(r.getSummary(), 2000))).append("\n");
            if (r.getErrorMessage() != null && !r.getErrorMessage().isBlank()
                    && !r.getErrorMessage().equals(r.getSummary())) {
                sb.append("- 错误信息: ").append(oneLine(r.getErrorMessage(), 2000)).append("\n");
            }
            if (r.getExecutedParams() != null && !r.getExecutedParams().isEmpty()) {
                sb.append("- 执行参数: ");
                StringBuilder p = new StringBuilder();
                r.getExecutedParams().forEach((k, v) -> p.append(k).append('=').append(v).append(", "));
                if (p.length() > 2) {
                    p.setLength(p.length() - 2);
                }
                sb.append(p).append("\n");
            }
            sb.append("\n");
        }
        if (!any) {
            sb.append("_无失败或跳过的用例。_\n");
        }
        sb.append("\n---\n_报告由 cn-test 自动生成；SKIPPED 表示桩用例或环境不满足，不计入通过。_\n");
        return sb.toString();
    }

    public String toHtml(RunView view) {
        TestRun run = view.run;
        StringBuilder sb = new StringBuilder();
        sb.append("<!DOCTYPE html><html lang=\"zh\"><head><meta charset=\"utf-8\"><title>TLQ-CN 测试报告 ")
          .append(esc(run.getRunId())).append("</title><style>")
          .append("body{font-family:-apple-system,Segoe UI,Helvetica,Arial,'Microsoft YaHei',sans-serif;margin:32px;color:#222}")
          .append("h1{font-size:22px}h2{font-size:18px;margin-top:28px;border-bottom:1px solid #eee;padding-bottom:6px}")
          .append("h3{font-size:15px;margin-top:18px}table{border-collapse:collapse;width:100%;font-size:13px;margin:8px 0}")
          .append("th,td{border:1px solid #ddd;padding:6px 8px;text-align:left;vertical-align:top}th{background:#f6f8fa}")
          .append(".SUCCESS{color:#1a7f37;font-weight:600}.FAILED{color:#cf222e;font-weight:600}")
          .append(".SKIPPED{color:#9a6700;font-weight:600}.NOT_RUN,.RUNNING{color:#666;font-weight:600}")
          .append(".meta td:first-child{width:160px;color:#666}code{background:#f6f8fa;padding:1px 4px;border-radius:3px}")
          .append("</style></head><body>");
        sb.append("<h1>TLQ-CN 测试报告</h1>");
        sb.append("<table class=\"meta\">");
        hrow(sb, "运行编号", run.getRunId());
        hrow(sb, "触发方式", triggerName(run.getTrigger()));
        hrow(sb, "开始时间", nz(run.getStartTime()));
        hrow(sb, "结束时间", nz(run.getEndTime()));
        hrow(sb, "运行状态", run.getStatus());
        hrow(sb, "结果统计", String.format("通过 %d / 失败 %d / 跳过 %d / 未执行 %d（合计 %d）",
                run.getSuccessCount(), run.getFailedCount(), run.getSkippedCount(), run.getNotRunCount(),
                run.getCaseKeys().size()));
        sb.append("</table>");

        if (!run.getEnvironment().isEmpty()) {
            sb.append("<h2>测试环境</h2><table class=\"meta\">");
            for (Map.Entry<String, String> e : run.getEnvironment().entrySet()) {
                hrow(sb, e.getKey(), e.getValue());
            }
            sb.append("</table>");
        }

        sb.append("<h2>结果总览</h2>");
        String currentCategory = null;
        boolean tableOpen = false;
        for (TestResult r : view.results) {
            TestCaseMeta meta = runnerService.getCaseMeta(r.getCaseKey());
            String category = meta != null ? meta.getCategory() : "-";
            if (!category.equals(currentCategory)) {
                if (tableOpen) {
                    sb.append("</table>");
                }
                currentCategory = category;
                sb.append("<h3>").append(esc(CATEGORY_NAME.getOrDefault(category, category))).append("</h3>");
                sb.append("<table><tr><th>用例</th><th>名称</th><th>POC</th><th>状态</th><th>耗时(ms)</th><th>结论摘要</th></tr>");
                tableOpen = true;
            }
            sb.append("<tr><td><code>").append(esc(r.getCaseKey())).append("</code></td><td>")
              .append(esc(meta != null ? nz(meta.getName()) : "-")).append("</td><td>")
              .append(esc(meta != null ? nz(meta.getPocSection()) : "-")).append("</td><td class=\"")
              .append(esc(statusName(r.getStatus()))).append("\">").append(esc(statusName(r.getStatus()))).append("</td><td>")
              .append(r.getDurationMs() != null ? r.getDurationMs() : "-").append("</td><td>")
              .append(esc(oneLine(r.getSummary(), 200))).append("</td></tr>");
        }
        if (tableOpen) {
            sb.append("</table>");
        }

        sb.append("<h2>失败 / 跳过用例详情</h2>");
        boolean any = false;
        for (TestResult r : view.results) {
            if (TestResultRegistry.STATUS_SUCCESS.equals(r.getStatus())) {
                continue;
            }
            any = true;
            TestCaseMeta meta = runnerService.getCaseMeta(r.getCaseKey());
            sb.append("<h3>").append(esc(r.getCaseKey())).append(" — ").append(esc(meta != null ? meta.getName() : "-"))
              .append(" <span class=\"").append(esc(statusName(r.getStatus()))).append("\">")
              .append(esc(statusName(r.getStatus()))).append("</span></h3>");
            sb.append("<p>").append(esc(oneLine(r.getSummary(), 2000))).append("</p>");
            if (r.getErrorMessage() != null && !r.getErrorMessage().isBlank()
                    && !r.getErrorMessage().equals(r.getSummary())) {
                sb.append("<p><b>错误信息:</b> ").append(esc(oneLine(r.getErrorMessage(), 2000))).append("</p>");
            }
            if (r.getExecutedParams() != null && !r.getExecutedParams().isEmpty()) {
                StringBuilder p = new StringBuilder();
                r.getExecutedParams().forEach((k, v) -> p.append(esc(k)).append('=').append(esc(String.valueOf(v))).append(", "));
                if (p.length() > 2) {
                    p.setLength(p.length() - 2);
                }
                sb.append("<p><b>执行参数:</b> ").append(p).append("</p>");
            }
        }
        if (!any) {
            sb.append("<p><i>无失败或跳过的用例。</i></p>");
        }
        sb.append("<hr><small>报告由 cn-test 自动生成；SKIPPED 表示桩用例或环境不满足，不计入通过。</small>");
        sb.append("</body></html>");
        return sb.toString();
    }

    private static void row(StringBuilder sb, String k, String v) {
        sb.append("| ").append(escapeCell(k)).append(" | ").append(escapeCell(nz(v))).append(" |\n");
    }

    private static void hrow(StringBuilder sb, String k, String v) {
        sb.append("<tr><td>").append(esc(k)).append("</td><td>").append(esc(nz(v))).append("</td></tr>");
    }

    private static String escapeCell(String s) {
        return s == null ? "-" : s.replace("|", "\\|").replace("\n", " ");
    }

    private static String oneLine(String s, int max) {
        if (s == null) {
            return "-";
        }
        String t = s.replace("\r", "").replace("\n", " ⏎ ");
        return t.length() > max ? t.substring(0, max) + "…(" + t.length() + " 字)" : t;
    }

    private static String esc(String s) {
        if (s == null) {
            return "";
        }
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }

    private static String nz(String s) {
        return s == null || s.isBlank() ? "-" : s;
    }

    private static String statusName(String status) {
        if (status == null) {
            return "UNKNOWN";
        }
        return switch (status) {
            case "SUCCESS" -> "SUCCESS";
            case "FAILED" -> "FAILED";
            case "SKIPPED" -> "SKIPPED";
            case "RUNNING" -> "RUNNING";
            case "NOT_RUN" -> "NOT_RUN";
            default -> status;
        };
    }

    private static String triggerName(String trigger) {
        if (trigger == null) {
            return "-";
        }
        return switch (trigger) {
            case TestRun.TRIGGER_STARTUP -> "STARTUP（启动自跑）";
            case TestRun.TRIGGER_MANUAL -> "MANUAL（单用例）";
            case TestRun.TRIGGER_BATCH -> "BATCH（批量）";
            case TestRun.TRIGGER_RUN_ALL -> "RUN_ALL（全部开启用例）";
            case TestRun.TRIGGER_RERUN_FAILED -> "RERUN_FAILED（失败重跑）";
            default -> trigger;
        };
    }
}
