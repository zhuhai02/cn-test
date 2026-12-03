package com.tongtech.cntest.service.api;

import com.tongtech.cntest.runner.CaseParams;

/**
 * RocketMQ 协议用例集。每个方法对应一个 @TestCase，参数统一通过 {@link CaseParams} 显式传入。
 */
public interface RotTestService {

    void syncSendTest(CaseParams p);

    void asyncSendTest(CaseParams p);

    void onewaySendTest(CaseParams p);

    void consumerPullTest(CaseParams p);

    void consumerPushTest(CaseParams p);
}
