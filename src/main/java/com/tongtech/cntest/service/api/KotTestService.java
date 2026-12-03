package com.tongtech.cntest.service.api;

import com.tongtech.cntest.runner.CaseParams;

/**
 * Kafka 协议用例集。每个方法对应一个 @TestCase，参数统一通过 {@link CaseParams} 显式传入。
 */
public interface KotTestService {

    void syncSendTest(CaseParams p);

    void simpleConsumerTest(CaseParams p);
}
