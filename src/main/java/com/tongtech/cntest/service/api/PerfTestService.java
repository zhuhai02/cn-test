package com.tongtech.cntest.service.api;

public interface PerfTestService {

    void startTest();

    /**
     * 刷新运行时配置参数
     */
    void refreshParams();

    /**
     * 同步性能测试
     * 
     * @param producerNum          生产者数量
     * @param consumerNum          消费者数量
     * @param topicPartitionNum    主题分区数量
     * @param msgSize              消息大小
     * @param perProducerThreadNum 每个生产者线程数量
     * @param consumeAfterSend     是否先发送再消费
     */
    void syncPerfTest(int producerNum, int consumerNum, int topicPartitionNum,
            int msgSize, int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck);

    /**
     * 异步性能测试
     * 
     * @param producerNum          生产者数量
     * @param consumerNum          消费者数量
     * @param topicPartitionNum    主题分区数量
     * @param msgSize              消息大小
     * @param perProducerThreadNum 每个生产者线程数量
     * @param consumeAfterSend     是否先发送再消费
     */
    void asyncPerfTest(int producerNum, int consumerNum, int topicPartitionNum,
            int msgSize, int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck);

    /**
     * 端到端生产到消费时延测试（标题序号 9.3）
     *
     * @param producerNum          生产者数量
     * @param consumerNum          消费者数量
     * @param topicPartitionNum    主题分区数量
     * @param msgSize              消息大小
     * @param perProducerThreadNum 每个生产者线程数量
     * @param consumeAfterSend     是否先发送再消费
     * @param syncAck              是否同步ACK
     */
    void s2cPerfTest(int producerNum, int consumerNum, int topicPartitionNum,
            int msgSize, int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck);

    /**
     * 端到端生产到消费时延测试（标题序号 9.3，支持动态配置达标阈值）
     *
     * @param producerNum          生产者数量
     * @param consumerNum          消费者数量
     * @param topicPartitionNum    主题分区数量
     * @param msgSize              消息大小
     * @param perProducerThreadNum 每个生产者线程数量
     * @param consumeAfterSend     是否先发送再消费
     * @param syncAck              是否同步ACK
     * @param s2cRtThresholdMs     端到端时延达标判定阈值（毫秒，默认 15.0ms）
     */
    void s2cPerfTest(int producerNum, int consumerNum, int topicPartitionNum,
            int msgSize, int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck,
            double s2cRtThresholdMs);

    /**
     * 事务消息性能测试（标题序号 9.5）
     * 
     * @param producerNum          生产者数量
     * @param consumerNum          消费者数量
     * @param topicPartitionNum    主题分区数量
     * @param msgSize              消息大小
     * @param perProducerThreadNum 每个生产者线程数量
     * @param consumeAfterSend     是否先发送再消费
     * @param syncAck              是否同步ACK
     */
    void txPerfTest(int producerNum, int consumerNum, int topicPartitionNum,
            int msgSize, int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck);

}
