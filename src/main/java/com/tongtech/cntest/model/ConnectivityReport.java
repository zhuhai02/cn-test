package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

/**
 * 多协议网络端口连通性完整探测报告
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConnectivityReport {

    /**
     * 探测端点总数
     */
    private int total;

    /**
     * 连通正常数量
     */
    private int reachable;

    /**
     * 不可达/异常数量
     */
    private int unreachable;

    /**
     * 未配置数量
     */
    private int notConfigured;

    /**
     * 整体并行探测耗时（毫秒）
     */
    private long checkDurationMs;

    /**
     * 探测执行时间（格式化）
     */
    private String checkTime;

    /**
     * 各端点详细探测结果列表
     */
    private List<ConnectivityItem> items;
}
