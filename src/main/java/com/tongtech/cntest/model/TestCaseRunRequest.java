package com.tongtech.cntest.model;

import lombok.Data;

import java.util.Map;

/**
 * 用例执行请求体
 */
@Data
public class TestCaseRunRequest {

    /**
     * 临时覆盖的执行参数（例如 topic, msgNum, consumerNum 等）
     */
    private Map<String, Object> overrideParams;
}

