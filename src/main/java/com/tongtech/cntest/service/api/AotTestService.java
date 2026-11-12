package com.tongtech.cntest.service.api;

public interface AotTestService {
    void startTest();

    void defaultExchangeTest();

    /**
     * 向下兼容历史拼写方法
     */
    default void defaulExchangeTest() {
        defaultExchangeTest();
    }

    void directExchangeTest();

    void fanoutExchangeTest();

    void topicExchangeTest();

    /**
     * 刷新运行时动态配置参数
     */
    default void refreshParams() {}
}
