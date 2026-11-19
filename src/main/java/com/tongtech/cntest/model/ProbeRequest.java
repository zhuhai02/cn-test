package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 自定义端点连通性单点探测请求
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProbeRequest {

    /**
     * 目标主机 IP 或域名
     */
    private String host;

    /**
     * 目标端口
     */
    private Integer port;

    /**
     * 原始 URL 格式（如 tlqcn://10.10.22.133:27294 或 10.10.22.133:9876）
     */
    private String url;

    /**
     * 超时时间（毫秒，默认 2000ms）
     */
    private Integer timeoutMs;
}
