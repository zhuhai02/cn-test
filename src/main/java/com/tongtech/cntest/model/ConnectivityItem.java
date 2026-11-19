package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 单个网络端口连通性探测结果
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConnectivityItem {

    /**
     * 所属协议类型（TLQ-CN, RocketMQ, AMQP, Kafka, MQTT, JMS 等）
     */
    private String protocol;

    /**
     * 服务端点描述名称（如 TLQ-CN 原生集群接入点、RocketMQ NameServer 等）
     */
    private String name;

    /**
     * 对应配置项键名（如 tlqcn.client.service-url）
     */
    private String configKey;

    /**
     * 原始配置地址字符串（可能带协议头如 tlqcn://, http://, tcp://）
     */
    private String rawUrl;

    /**
     * 解析后的目标 IP 或域名
     */
    private String host;

    /**
     * 解析后的端口号
     */
    private int port;

    /**
     * 是否连通成功（TCP Socket 握手成功）
     */
    private boolean reachable;

    /**
     * 连接探测耗时（毫秒）
     */
    private long latencyMs;

    /**
     * 异常或失败诊断说明（如连接超时、连接被拒绝等）
     */
    private String error;
}
