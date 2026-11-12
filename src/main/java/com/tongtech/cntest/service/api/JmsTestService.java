package com.tongtech.cntest.service.api;

public interface JmsTestService {
    void startTest();

    void jms1P2PTest();

    void jms1PubSubTest();

    void jms2P2PTest();

    void jms2PubSubTest();

    /**
     * 刷新运行时动态配置参数
     */
    default void refreshParams() {}
}
