package com.tongtech.cntest.utils;

import org.slf4j.Logger;
import org.slf4j.Marker;

import java.util.Map;

/**
 * 测试用例统一规范日志与判定输出辅助工具
 * 提供标准化用例横幅、执行阶段、采样打点、断言判定与结果摘要记录
 */
public class TestLogHelper {

    private static final ThreadLocal<String> CURRENT_SUMMARY = new ThreadLocal<>();
    private static final ThreadLocal<Boolean> CURRENT_PASS = new ThreadLocal<>();

    private static final String BANNER_LINE = "================================================================================";
    private static final String SECTION_LINE = "--------------------------------------------------------------------------------";

    /**
     * 记录当前用例的最终业务摘要结论，供调度框架与UI获取
     */
    public static void recordSummary(String summary) {
        CURRENT_SUMMARY.set(summary);
    }

    /**
     * 记录当前用例判定结论（pass/fail）
     */
    public static void recordPass(boolean pass) {
        CURRENT_PASS.set(pass);
    }

    /**
     * 获取并清除当前用例的判定结论（pass/fail）
     */
    public static Boolean getAndClearPass() {
        Boolean p = CURRENT_PASS.get();
        CURRENT_PASS.remove();
        return p;
    }

    /**
     * 获取并清除当前用例的摘要结论
     */
    public static String getAndClearSummary() {
        String s = CURRENT_SUMMARY.get();
        CURRENT_SUMMARY.remove();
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
     * 智能采样打点：高频循环避免刷屏，小批量全打，大批量抽样+定时报告
     */
    public static void logProgress(Logger log, Marker marker, String action, long current, long total, String detail) {
        if (total <= 200 || current <= 20 || current > total - 10 || (total > 0 && current % (total / 10) == 0)) {
            double percent = total > 0 ? (double) current * 100.0 / total : 0;
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [{}] 进度: {}/{} ({}){}", action, current, total,
                    String.format("%.1f%%", percent), detailStr);
        }
    }

    /**
     * 生产端消息发送取证日志：显式打印每条消息的序号、MessageId、消息内容及扩展属性
     * 小于等于 200 条全量打印，超大批量采样打印首尾与关键阶梯，确保测试取证信息充实完整
     */
    public static void logSend(Logger log, Marker marker, long current, long total, Object msgId, Object content,
            String detail) {
        if (total <= 200 || current <= 20 || current > total - 10 || (total > 0 && current % (total / 10) == 0)) {
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [发送取证] 第 {}/{} 条 | msgId<{}> | 内容<{}>{}", current, total, msgId, content, detailStr);
        }
    }

    /**
     * 消费端消息接收取证日志：显式打印接收端消费者标识、序号、MessageId、消息内容及扩展信息
     */
    public static void logReceive(Logger log, Marker marker, long current, long total, String consumerName,
            Object msgId, Object content, String detail) {
        if (total <= 200 || current <= 20 || current > total - 10 || (total > 0 && current % (total / 10) == 0)) {
            String cName = (consumerName != null && !consumerName.isBlank()) ? "消费者<" + consumerName + "> " : "";
            String totalStr = total > 0 ? String.valueOf(total) : "?";
            String detailStr = (detail != null && !detail.isBlank()) ? " | " + detail : "";
            log.info(marker, "   [消费取证] {}收到第 {}/{} 条 | msgId<{}> | 内容<{}>{}", cName, current, totalStr, msgId,
                    content, detailStr);
        }
    }

    /**
     * 输出用例断言判定结论
     */
    public static void logVerdict(Logger log, Marker marker, String caseCode, String caseName, boolean pass,
            String summary, String detail) {
        recordSummary(summary);
        recordPass(pass);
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
     * 输出用例结束横幅
     */
    public static void logCaseEnd(Logger log, Marker marker, String caseCode, String caseName, boolean pass,
            long durationMs) {
        log.info(marker, "【用例结束】[{}] {} | 状态: {} | 耗时: {}ms",
                caseCode, caseName, pass ? "通过 (PASS)" : "失败 (FAIL)", durationMs);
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
