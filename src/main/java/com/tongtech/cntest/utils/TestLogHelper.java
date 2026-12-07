package com.tongtech.cntest.utils;

import org.slf4j.Logger;
import org.slf4j.Marker;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 测试用例统一规范日志与判定输出辅助工具
 * 提供标准化用例横幅、执行阶段、采样打点、断言判定与结果摘要记录
 */
public class TestLogHelper {

    /**
     * 当前绑定用例判定上下文（调度器单飞模型，全局同时只有一个用例在执行）
     */
    private static final AtomicReference<CaseContext> BOUND_CONTEXT = new AtomicReference<>();

    /**
     * 未绑定上下文时的兜底（如非调度器触发的旧路径），仅用于兼容 getAndClear* 读取
     */
    private static final ThreadLocal<CaseContext> FALLBACK_CONTEXT = ThreadLocal.withInitial(CaseContext::new);

    private static final String BANNER_LINE = "================================================================================";
    private static final String SECTION_LINE = "--------------------------------------------------------------------------------";

    /**
     * 为即将执行的用例绑定一个新的判定上下文
     */
    public static CaseContext bind() {
        CaseContext ctx = new CaseContext();
        BOUND_CONTEXT.set(ctx);
        FALLBACK_CONTEXT.remove();
        return ctx;
    }

    /**
     * 解除当前绑定的判定上下文（无论成功失败都必须调用）
     */
    public static void unbind() {
        BOUND_CONTEXT.set(null);
        FALLBACK_CONTEXT.remove();
    }

    /**
     * 仅当当前绑定的正是 ctx 时才解除，避免旧用例的收尾逻辑误解绑新用例的上下文
     */
    public static void unbind(CaseContext ctx) {
        BOUND_CONTEXT.compareAndSet(ctx, null);
        FALLBACK_CONTEXT.remove();
    }

    /**
     * 当前生效的上下文：优先绑定上下文，否则当前线程兜底上下文
     */
    private static CaseContext current() {
        CaseContext ctx = BOUND_CONTEXT.get();
        return ctx != null ? ctx : FALLBACK_CONTEXT.get();
    }

    /** 当前绑定的判定上下文（可能为 null）；供模板校验判定是否仍属于发起它的用例 */
    public static CaseContext boundContext() {
        return BOUND_CONTEXT.get();
    }

    /** 判定上下文是否仍是当前绑定的那个（被看门狗熔断后调度器会绑定下一个用例，旧用例迟到的判定不应写入新上下文） */
    public static boolean isCurrentContext(CaseContext ctx) {
        return ctx != null && BOUND_CONTEXT.get() == ctx;
    }

    /**
     * 当前上下文聚合判定（全部 AND）；无判定返回 null
     */
    public static Boolean allPass() {
        return current().allPass();
    }

    /**
     * 当前上下文聚合摘要
     */
    public static String summary() {
        return current().summaryText();
    }

    /**
     * 当前上下文聚合明细
     */
    public static String detail() {
        return current().detailText();
    }

    /**
     * 标记当前用例为跳过（桩用例、环境不满足等），优先级高于判定
     */
    public static void recordSkipped(String reason) {
        current().markSkipped(reason);
    }

    /**
     * 记录当前用例的最终业务摘要结论，供调度框架与UI获取
     */
    public static void recordSummary(String summary) {
        CaseContext ctx = current();
        if (summary == null) {
            return;
        }
        ctx.add(true, summary, null);
    }

    /**
     * 记录当前用例判定结论（pass/fail）
     */
    public static void recordPass(boolean pass) {
        current().add(pass, pass ? "通过" : "未通过", null);
    }

    /**
     * 获取并清除当前线程兜底上下文的判定结论（兼容旧调用方；绑定上下文时返回聚合值但不清除）
     */
    public static Boolean getAndClearPass() {
        CaseContext ctx = BOUND_CONTEXT.get();
        if (ctx != null) {
            return ctx.allPass();
        }
        Boolean p = FALLBACK_CONTEXT.get().allPass();
        FALLBACK_CONTEXT.remove();
        return p;
    }

    /**
     * 获取并清除当前线程兜底上下文的摘要结论（兼容旧调用方；绑定上下文时返回聚合值但不清除）
     */
    public static String getAndClearSummary() {
        CaseContext ctx = BOUND_CONTEXT.get();
        if (ctx != null) {
            return ctx.summaryText();
        }
        String s = FALLBACK_CONTEXT.get().summaryText();
        FALLBACK_CONTEXT.remove();
        return s;
    }

    /**
     * 输出用例开始横幅
     */
    public static void logCaseStart(Logger log, Marker marker, String caseCode, String caseName, String methodName,
            Map<String, Object> params) {
        log.info(marker, BANNER_LINE);
        log.info(marker, "【用例开始】[{}] {} ({})", caseCode, caseName, methodName);
        log.info(marker, SECTION_LINE);
        if (params != null && !params.isEmpty()) {
            StringBuilder sb = new StringBuilder();
            params.forEach((k, v) -> sb.append(k).append("=").append(v).append(", "));
            if (sb.length() > 2)
                sb.setLength(sb.length() - 2);
            log.info(marker, "[用例配置] {}", sb);
        }
    }

    /**
     * 输出执行步骤说明
     */
    public static void logStep(Logger log, Marker marker, int stepIndex, int totalSteps, String stepDesc) {
        log.info(marker, "-> [步骤 {}/{}] {}", stepIndex, totalSteps, stepDesc);
    }

    /**
     * 判断当前条目是否应该输出取证日志：
     * 小于等于 20 条全量打印；大于 20 条时仅输出首 3 条、末 3 条及阶段性里程碑(25%)，避免日志刷屏
     */
    public static boolean shouldSample(long current, long total) {
        if (total <= 20) {
            return true;
        }
        if (current <= 3 || current > total - 3) {
            return true;
        }
        long step = Math.max(1, total / 4);
        return current % step == 0;
    }

    /**
     * 对消息报文安全截断，防止超长内容或大字节数组单行日志暴涨
     */
    public static String truncatePayload(Object content) {
        if (content == null) {
            return "null";
        }
        String s = content.toString();
        if (s.length() > 80) {
            return s.substring(0, 60) + "...(" + s.length() + "B)";
        }
        return s;
    }

    /**
     * 智能采样打点：高频循环阶段性报告，小批量全打，大批量抽样
     */
    public static void logProgress(Logger log, Marker marker, String action, long current, long total, String detail) {
        if (shouldSample(current, total)) {
            double percent = total > 0 ? (double) current * 100.0 / total : 0;
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [{}] 进度: {}/{} ({}){}", action, current, total,
                    String.format("%.1f%%", percent), detailStr);
        }
    }

    /**
     * 生产端消息发送取证日志：显式打印序号、MessageId、消息内容及扩展属性
     */
    public static void logSend(Logger log, Marker marker, long current, long total, Object msgId, Object content,
            String detail) {
        if (shouldSample(current, total)) {
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [发送取证] 第 {}/{} 条 | msgId<{}> | 内容<{}>{}", current, total, msgId, truncatePayload(content), detailStr);
        }
    }

    /**
     * 消费端消息接收取证日志：显式打印接收端消费者标识、序号、MessageId、消息内容及扩展信息
     */
    public static void logReceive(Logger log, Marker marker, long current, long total, String consumerName,
            Object msgId, Object content, String detail) {
        if (shouldSample(current, total)) {
            String cName = (consumerName != null && !consumerName.isBlank()) ? "消费者<" + consumerName + "> " : "";
            String totalStr = total > 0 ? String.valueOf(total) : "?";
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [消费取证] {}收到第 {}/{} 条 | msgId<{}> | 内容<{}>{}", cName, current, totalStr, msgId,
                    truncatePayload(content), detailStr);
        }
    }

    /**
     * 输出用例断言判定结论（记录至当前判定上下文并打印日志）
     */
    public static void logVerdict(Logger log, Marker marker, String caseCode, String caseName, boolean pass,
            String summary, String detail) {
        current().add(pass, summary != null ? summary : (pass ? "通过" : "未通过"), detail);
        logVerdictOnly(log, marker, caseCode, caseName, pass, summary, detail);
    }

    /**
     * 仅当 owner 仍为当前绑定上下文（或 owner==null 时走兼容兜底）才记录判定，避免被看门狗熔断的旧线程污染下一用例。
     * @return true 表示已成功写入并输出；false 表示上下文已切换，已忽略
     */
    public static boolean logVerdictIfOwner(CaseContext owner, Logger log, Marker marker, String caseCode,
            String caseName, boolean pass, String summary, String detail) {
        if (owner != null) {
            if (BOUND_CONTEXT.get() != owner) {
                return false;
            }
            owner.add(pass, summary != null ? summary : (pass ? "通过" : "未通过"), detail);
        } else {
            current().add(pass, summary != null ? summary : (pass ? "通过" : "未通过"), detail);
        }
        logVerdictOnly(log, marker, caseCode, caseName, pass, summary, detail);
        return true;
    }

    /**
     * 仅输出用例断言判定日志，不重复写入 CaseContext（适用于需同步写入多份日志文件的场景，如压测生产/消费日志）
     */
    public static void logVerdictOnly(Logger log, Marker marker, String caseCode, String caseName, boolean pass,
            String summary, String detail) {
        log.info(marker, SECTION_LINE);
        if (pass) {
            log.info(marker, "[用例判定] 【通过 PASS】");
            log.info(marker, "  -> 判定结论: {}", summary);
            if (detail != null && !detail.isBlank()) {
                log.info(marker, "  -> 关键数据: {}", detail);
            }
        } else {
            log.error(marker, "[用例判定] 【失败 FAIL】");
            log.error(marker, "  -> 失败原因: {}", summary);
            if (detail != null && !detail.isBlank()) {
                log.error(marker, "  -> 异常数据: {}", detail);
            }
        }
    }

    /**
     * 输出用例跳过结论（桩用例 / 环境不满足），不记为通过
     */
    public static void logSkipped(Logger log, Marker marker, String caseCode, String caseName, String reason) {
        recordSkipped(reason);
        log.warn(marker, SECTION_LINE);
        log.warn(marker, "[用例判定] 【跳过 SKIPPED】 [{}] {}", caseCode, caseName);
        log.warn(marker, "  -> 跳过原因: {}", reason);
    }

    /**
     * 仅当 owner 仍为当前绑定上下文（或 owner==null）才记录跳过结论
     */
    public static boolean logSkippedIfOwner(CaseContext owner, Logger log, Marker marker, String caseCode,
            String caseName, String reason) {
        if (owner != null) {
            if (BOUND_CONTEXT.get() != owner) {
                return false;
            }
            owner.markSkipped(reason);
        } else {
            recordSkipped(reason);
        }
        log.warn(marker, SECTION_LINE);
        log.warn(marker, "[用例判定] 【跳过 SKIPPED】 [{}] {}", caseCode, caseName);
        log.warn(marker, "  -> 跳过原因: {}", reason);
        return true;
    }

    /**
     * 输出用例结束横幅
     */
    public static void logCaseEnd(Logger log, Marker marker, String caseCode, String caseName, boolean pass,
            long durationMs) {
        log.info(marker, "【用例结束】[{}] {} | 状态: {} | 耗时: {}ms",
                caseCode, caseName, pass ? "通过 (PASS)" : "失败 (FAIL)", durationMs);
        log.info(marker, BANNER_LINE);
    }

    /**
     * 输出跳过用例的结束横幅
     */
    public static void logCaseEndSkipped(Logger log, Marker marker, String caseCode, String caseName, long durationMs) {
        log.info(marker, "【用例结束】[{}] {} | 状态: 跳过 (SKIPPED) | 耗时: {}ms",
                caseCode, caseName, durationMs);
        log.info(marker, BANNER_LINE);
    }

    /**
     * 安全关闭资源
     */
    public static void safeClose(AutoCloseable closeable, String resourceName, Logger log, Marker marker) {
        if (closeable != null) {
            try {
                closeable.close();
                log.info(marker, "资源关闭成功: {}", resourceName);
            } catch (Exception e) {
                log.warn(marker, "资源关闭异常: {} - {}", resourceName, e.getMessage());
            }
        }
    }
}
