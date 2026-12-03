package com.tongtech.cntest.service.api;

import com.tongtech.cntest.runner.CaseParams;

/**
 * MQTT 协议用例集。每个方法对应一个 @TestCase，参数统一通过 {@link CaseParams} 显式传入。
 */
public interface MotTestService {

    void simpleTest(CaseParams p);
}
