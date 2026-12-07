package com.tongtech.cntest.utils;

import org.slf4j.Logger;
import org.slf4j.Marker;

import java.util.Map;

/**
 * 用例执行模板：统一处理"开始横幅 → 用例体 → 判定 → 结束横幅 → 异常兜底"。
 * <p>
 * 用例体只关心业务步骤与判定，不再各自手写 logCaseStart / try-catch / logVerdict / logCaseEnd：
 * <pre>
 *     CaseTemplate.run(log, PROTOCOL_TEST, "ROT-1", "RocketMQ协议-同步发送", "syncSendTest", p.asMap(), scope -> {
 *         scope.step(1, 2, "发送 ...");
 *         ...
 *         return scope.verdict(pass, summary, detail);
 *     });
 * </pre>
 * 用例体抛出的任何异常都会被模板记为 FAIL（summary 为"执行异常: ..."），并保证输出结束横幅。
 * </p>
 */
public final class CaseTemplate {

    private CaseTemplate() {
    }

    /** 用例体：返回本次判定；抛出异常视为执行失败 */
    @FunctionalInterface
    public interface Body {
        Verdict run(Scope scope) throws Exception;
    }

    /** 一次用例执行的判定结果；skippedReason 非空表示跳过（桩用例 / 环境不满足），不记为通过 */
    public record Verdict(boolean pass, String summary, String detail, String skippedReason) {
        public static Verdict of(boolean pass, String summary, String detail) {
            return new Verdict(pass, summary, detail, null);
        }

        public static Verdict pass(String summary, String detail) {
            return new Verdict(true, summary, detail, null);
        }

        public static Verdict fail(String summary, String detail) {
            return new Verdict(false, summary, detail, null);
        }

        public static Verdict skip(String reason) {
            return new Verdict(false, reason, null, reason);
        }

        public boolean skipped() {
            return skippedReason != null;
        }
    }

    /** 用例体内部可用的日志与构造工具 */
    public static final class Scope {
        private final Logger log;
        private final Marker marker;
        private final String caseCode;
        private final String caseName;
        private final long startMs;

        private Scope(Logger log, Marker marker, String caseCode, String caseName, long startMs) {
            this.log = log;
            this.marker = marker;
            this.caseCode = caseCode;
            this.caseName = caseName;
            this.startMs = startMs;
        }

        public Logger log() {
            return log;
        }

        public Marker marker() {
            return marker;
        }

        public String caseCode() {
            return caseCode;
        }

        public String caseName() {
            return caseName;
        }

        /** 用例已运行毫秒数 */
        public long elapsedMs() {
            return System.currentTimeMillis() - startMs;
        }

        public void step(int index, int total, String desc) {
            TestLogHelper.logStep(log, marker, index, total, desc);
        }

        public void send(long current, long total, Object msgId, Object content, String detail) {
            TestLogHelper.logSend(log, marker, current, total, msgId, content, detail);
        }

        public void receive(long current, long total, String consumerName, Object msgId, Object content, String detail) {
            TestLogHelper.logReceive(log, marker, current, total, consumerName, msgId, content, detail);
        }

        public void progress(String action, long current, long total, String detail) {
            TestLogHelper.logProgress(log, marker, action, current, total, detail);
        }

        public Verdict verdict(boolean pass, String summary, String detail) {
            return new Verdict(pass, summary, detail, null);
        }

        public Verdict pass(String summary, String detail) {
            return new Verdict(true, summary, detail, null);
        }

        public Verdict fail(String summary, String detail) {
            return new Verdict(false, summary, detail, null);
        }

        /** 跳过（桩用例 / 环境不满足）：不记为通过，报告状态为 SKIPPED */
        public Verdict skip(String reason) {
            return new Verdict(false, reason, null, reason);
        }
    }

    /**
     * 执行一个用例。
     *
     * @param methodName 用例方法名（仅用于日志）
     * @param params     本次生效参数（用于开始横幅）
     */
    public static void run(Logger log, Marker marker, String caseCode, String caseName, String methodName,
            Map<String, Object> params, Body body) {
        long start = System.currentTimeMillis();
        // 记录发起本用例时绑定的判定上下文：若用例被看门狗熔断，调度器会绑定下一个用例的上下文，
        // 此时本用例迟到的判定/异常不能写入新上下文（否则会把下一个用例误判为失败）
        CaseContext owner = TestLogHelper.boundContext();
        TestLogHelper.logCaseStart(log, marker, caseCode, caseName, methodName, params);
        Scope scope = new Scope(log, marker, caseCode, caseName, start);
        Verdict verdict;
        try {
            verdict = body.run(scope);
            if (verdict == null) {
                verdict = Verdict.fail("用例体未返回判定（疑似逻辑缺陷）", null);
            }
        } catch (Throwable e) {
            log.error(marker, "{} 用例执行异常", caseName, e);
            verdict = Verdict.fail("执行异常: " + e, null);
        }
        long duration = System.currentTimeMillis() - start;
        if (verdict.skipped()) {
            if (!TestLogHelper.logSkippedIfOwner(owner, log, marker, caseCode, caseName, verdict.skippedReason())) {
                log.warn(marker, "{} 已结束（可能被看门狗熔断），忽略迟到的跳过判定: {}", caseName, verdict.skippedReason());
                return;
            }
            TestLogHelper.logCaseEndSkipped(log, marker, caseCode, caseName, duration);
            return;
        }
        if (!TestLogHelper.logVerdictIfOwner(owner, log, marker, caseCode, caseName, verdict.pass(), verdict.summary(),
                verdict.detail())) {
            log.warn(marker, "{} 已结束（可能被看门狗熔断），忽略迟到的判定: {} | {}", caseName,
                    verdict.pass() ? "PASS" : "FAIL", verdict.summary());
            return;
        }
        TestLogHelper.logCaseEnd(log, marker, caseCode, caseName, verdict.pass(), duration);
    }
}
