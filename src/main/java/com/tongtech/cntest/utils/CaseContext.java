package com.tongtech.cntest.utils;

import java.util.ArrayList;
import java.util.List;

/**
 * 单个用例执行期间的判定上下文。
 * <p>
 * 由调度器在用例开始前 {@link TestLogHelper#bind()} 绑定、结束后 {@link TestLogHelper#unbind()} 解除，
 * 用例内部所有 {@link TestLogHelper#logVerdict} 调用都会写入当前上下文。
 * 调度器为单飞模型（同一时刻只执行一个用例），因此上下文以静态引用方式持有即可，不再依赖 ThreadLocal，
 * 避免用例工作线程与调度线程不一致导致判定结果丢失。
 * </p>
 * <p>聚合规则：多个判定取 AND；摘要取最后一条，并附带失败条数；若显式标记 SKIPPED 则优先按跳过处理。</p>
 */
public class CaseContext {

    public static class Verdict {
        public final boolean pass;
        public final String summary;
        public final String detail;

        Verdict(boolean pass, String summary, String detail) {
            this.pass = pass;
            this.summary = summary;
            this.detail = detail;
        }
    }

    private final List<Verdict> verdicts = new ArrayList<>();
    private boolean skipped;
    private String skipReason;

    synchronized void add(boolean pass, String summary, String detail) {
        verdicts.add(new Verdict(pass, summary, detail));
    }

    synchronized void markSkipped(String reason) {
        this.skipped = true;
        this.skipReason = reason;
    }

    public synchronized boolean isSkipped() {
        return skipped;
    }

    public synchronized String getSkipReason() {
        return skipReason;
    }

    public synchronized List<Verdict> getVerdicts() {
        return new ArrayList<>(verdicts);
    }

    public synchronized int getFailCount() {
        return (int) verdicts.stream().filter(v -> !v.pass).count();
    }

    /**
     * @return 全部判定取 AND；无任何判定返回 null
     */
    public synchronized Boolean allPass() {
        if (verdicts.isEmpty()) {
            return null;
        }
        return verdicts.stream().allMatch(v -> v.pass);
    }

    /**
     * 最终摘要：最后一条判定摘要；存在失败判定且最后一条为通过时，追加失败条数提示
     */
    public synchronized String summaryText() {
        if (verdicts.isEmpty()) {
            return skipped ? "用例已跳过: " + (skipReason != null ? skipReason : "") : null;
        }
        Verdict last = verdicts.get(verdicts.size() - 1);
        int fail = getFailCount();
        if (fail > 0 && last.pass) {
            return last.summary + " (含 " + fail + " 条子判定未通过)";
        }
        return last.summary;
    }

    /**
     * 关键数据：拼接所有带 detail 的判定明细
     */
    public synchronized String detailText() {
        StringBuilder sb = new StringBuilder();
        for (Verdict v : verdicts) {
            if (v.detail != null && !v.detail.isBlank()) {
                if (sb.length() > 0) {
                    sb.append("; ");
                }
                sb.append(v.detail);
            }
        }
        return sb.length() > 0 ? sb.toString() : null;
    }
}
