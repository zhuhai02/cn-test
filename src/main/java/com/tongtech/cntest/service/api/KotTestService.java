package com.tongtech.cntest.service.api;

public interface KotTestService {
    void startTest();

    void syncSendTest();

    void simpleConsumerTest();

    /**
     * 刷新运行时动态配置参数
     */
    default void refreshParams() {}
}
