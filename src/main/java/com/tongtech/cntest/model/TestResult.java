package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * 测试用例单次执行结果
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TestResult {

    /**
     * 所属运行编号（Run），便于按批次导出报告
     */
    private String runId;

    /**
     * 用例标识键
     */
    private String caseKey;

    /**
     * 执行状态：RUNNING / SUCCESS / FAILED / SKIPPED
     */
    private String status;

    /**
     * 开始时间（格式化字符串）
     */
    private String startTime;

    /**
     * 结束时间（格式化字符串）
     */
    private String endTime;

    /**
     * 执行耗时（毫秒）
     */
    private Long durationMs;

    /**
     * 本次执行使用的参数快照
     */
    private Map<String, Object> executedParams;

    /**
     * 执行结论或摘要（如 发送成功 500 条）
     */
    private String summary;

    /**
     * 异常或失败详情（若有）
     */
    private String errorMessage;
}

