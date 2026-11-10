package com.tongtech.cntest.service.api;

public interface RotTestService {
    void startTest();

    void syncSendTest();

    void asyncSendTest();

    void onewaySendTest();

    void consumerPullTest();

    void consumerPushTest();
}
