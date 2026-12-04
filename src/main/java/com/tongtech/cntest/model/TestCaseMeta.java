package com.tongtech.cntest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.Map;

/**
 * 测试用例元数据定义
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TestCaseMeta {

    /**
     * 用例唯一标识键（如 syncSendTest）
     */
    private String caseKey;

    /**
     * 用例显示名称（如 同步发送消息测试）
     */
    private String name;

    /**
     * 分类（FUNCTION: 原生功能, ROT: RocketMQ, AOT: AMQP, KOT: Kafka, MOT: MQTT, JMS: JMS规范, PERF: 性能）
     */
    private String category;

    /**
     * POC 规范对应章节/编号（如 1.2、3.4 等）
     */
    private String pocSection;

    /**
     * 展示顺序（同分类内升序，见 @TestCase.order）
     */
    private int order;

    /**
     * 用例简要说明
     */
    private String description;

    /**
     * 是否在 application.yml 中默认开启
     */
    private boolean enabled;

    /**
     * 专属可调参数定义（键值对）
     */
    private Map<String, Object> params;
}

