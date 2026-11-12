package com.tongtech.cntest.service.api;

public interface MotTestService {
    void startTest();

    void simpleTest();

    /**
     * 刷新运行时动态配置参数
     */
    default void refreshParams() {}
}
