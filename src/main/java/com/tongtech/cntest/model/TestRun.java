package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 一次调度（Run）：单用例 / 批量 / 启动自跑 / 失败重跑 均对应一个 Run，
 * 带运行编号、触发方式与环境快照，是报告导出的基本单位。
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TestRun {

    public static final String TRIGGER_STARTUP = "STARTUP";
    public static final String TRIGGER_MANUAL = "MANUAL";
    public static final String TRIGGER_BATCH = "BATCH";
    public static final String TRIGGER_RUN_ALL = "RUN_ALL";
    public static final String TRIGGER_RERUN_FAILED = "RERUN_FAILED";

    public static final String STATUS_RUNNING = "RUNNING";
    public static final String STATUS_FINISHED = "FINISHED";
    public static final String STATUS_STOPPED = "STOPPED";

    /** 运行编号，格式 yyyyMMdd-HHmmss-序号 */
    private String runId;

    /** 触发方式 */
    private String trigger;

    private String startTime;
    private String endTime;

    /** RUNNING / FINISHED / STOPPED */
    private String status;

    /** 计划执行的用例 Key（按顺序） */
    @Builder.Default
    private List<String> caseKeys = new ArrayList<>();

    @Builder.Default
    private int successCount = 0;
    @Builder.Default
    private int failedCount = 0;
    @Builder.Default
    private int skippedCount = 0;
    @Builder.Default
    private int notRunCount = 0;

    /** 环境快照：集群地址、各协议地址、主机、JDK 等 */
    @Builder.Default
    private Map<String, String> environment = new LinkedHashMap<>();

    public void recount(Map<String, TestResult> latestOfRun) {
        successCount = 0;
        failedCount = 0;
        skippedCount = 0;
        notRunCount = 0;
        for (String key : caseKeys) {
            TestResult r = latestOfRun.get(key);
            if (r == null || "RUNNING".equals(r.getStatus())) {
                notRunCount++;
            } else if ("SUCCESS".equals(r.getStatus())) {
                successCount++;
            } else if ("SKIPPED".equals(r.getStatus())) {
                skippedCount++;
            } else {
                failedCount++;
            }
        }
    }
}
