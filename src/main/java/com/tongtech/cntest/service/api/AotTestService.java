package com.tongtech.cntest.service.api;

import com.tongtech.cntest.runner.CaseParams;

/**
 * AMQP 协议用例集。每个方法对应一个 @TestCase，参数统一通过 {@link CaseParams} 显式传入。
 */
public interface AotTestService {

    void defaultExchangeTest(CaseParams p);

    void directExchangeTest(CaseParams p);

    void fanoutExchangeTest(CaseParams p);

    void topicExchangeTest(CaseParams p);
}
