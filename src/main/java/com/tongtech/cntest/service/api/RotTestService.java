package com.tongtech.cntest.service.api;

public interface RotTestService {
    void startTest();

    void syncSendTest();

    void asyncSendTest();

    void onewaySendTest();

    void consumerPullTest();

    void consumerPushTest();

    /**
     * 刷新运行时动态配置参数
     */
    default void refreshParams() {}
}
