package com.tongtech.cntest.service.api;

import com.tongtech.cntest.runner.CaseParams;

/**
 * JMS 规范用例集。每个方法对应一个 @TestCase，参数统一通过 {@link CaseParams} 显式传入。
 */
public interface JmsTestService {

    void jms1P2PTest(CaseParams p);

    void jms1PubSubTest(CaseParams p);

    void jms2P2PTest(CaseParams p);

    void jms2PubSubTest(CaseParams p);
}
