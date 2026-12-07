package com.tongtech.cntest.service.perf;

import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.AuthenticationFactory;
import com.tongtech.tlqcn.client.api.ClientBuilder;
import com.tongtech.tlqcn.client.api.Consumer;
import com.tongtech.tlqcn.client.api.Producer;
import com.tongtech.tlqcn.client.api.Schema;
import com.tongtech.tlqcn.client.api.SubscriptionType;
import com.tongtech.tlqcn.client.api.TlqcnClient;
import com.tongtech.tlqcn.client.api.TlqcnClientException;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.utils.PaddingDecimalFormat;
import com.tongtech.cntest.utils.TestLogHelper;

import jakarta.annotation.PreDestroy;

import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.springframework.stereotype.Component;

import org.springframework.beans.factory.annotation.Autowired;

/**
 * 事务消息性能压测（POC 9.5）。
 */
@Component
public class PerfTxCases extends PerfTestSupport {
    @Autowired
    public PerfTxCases(TlqcnClient tlqcnClient, @Autowired(required = false) TlqcnAdmin tlqcnAdmin,
                               ExecutorService perfTestExecutorService, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, perfTestExecutorService, tlqcnProperties);
    }

    @TestCase(key = "perfTxTest", name = "事务消息性能压测", category = "PERF", poc = "POC 9.5",
            desc = "事务消息两阶段提交吞吐量与 Avg/P99 提交时延压测", switchKey = "enable-perf-tx-test",
            paramsProvider = "perfParams")
    public void perfTxTest(CaseParams p) {
        preparePerf(p);
        PerfArgs a = perfArgs(p);
        txPerfTest(a.producerNum, a.consumerNum, a.topicPartitionNum, a.msgSize, a.perProducerThreadNum,
                a.consumeAfterSend, a.syncAck);
    }

    /**
     * 9.5 事务消息性能测试
     */
    private void txPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                           int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck) {
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        int actualConsumerNum = Math.max(0, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", consumeAfterSend);
        params.put("syncAck", syncAck);

        // 同时输出至生产与消费两份专属日志文件
        runPerfCase("POC-9.5", "性能基准压测-事务消息性能", "txPerfTest", params, () -> {

            resetMetrics();
            clearAndCreatePartitionedTopic(topic, topicPartitionNum);

            List<TlqcnClient> activeTxClients = new CopyOnWriteArrayList<>();
            List<Producer<byte[]>> activeProducers = new CopyOnWriteArrayList<>();
            List<Consumer<byte[]>> activeConsumers = new CopyOnWriteArrayList<>();
            List<Future<?>> workerFutures = new CopyOnWriteArrayList<>();
            int totalProducerWorkers = actualProducerNum * threadsPerProducer;
            CountDownLatch producerLatch = new CountDownLatch(totalProducerWorkers);

            long produceStartTime = testStartTime;
            long produceEndTime = testStartTime;
            long consumeStartTime = testStartTime;
            long consumeEndTime = testStartTime;

            try {
            logPerfStep(1, 3, "初始化 " + actualProducerNum + " 个事务生产者实例(" + totalProducerWorkers + " 工作线程)...");

            for (int p = 0; p < actualProducerNum; p++) {
                TlqcnClient txClient;
                try {
                    txClient = buildClient(this.serviceUrl, true);
                    activeTxClients.add(txClient);
                } catch (Exception e) {
                    markClientFailure("创建事务客户端异常 (" + (p + 1) + "/" + actualProducerNum + "): " + e.getMessage(), e);
                    break;
                }

                Producer<byte[]> producer;
                try {
                    producer = txClient.newProducer(Schema.BYTES)
                            .topic(topic)
                            .sendTimeout(30, TimeUnit.SECONDS)
                            .batchingMaxPublishDelay(batchingMaxPublishDelay, TimeUnit.MILLISECONDS)
                            .batchingMaxMessages(batchingMaxMessages)
                            .batchingMaxBytes(5 * 1024 * 1024)
                            .blockIfQueueFull(true)
                            .create();
                    activeProducers.add(producer);
                } catch (Exception e) {
                    markClientFailure("创建事务 Producer 异常 (" + (p + 1) + "/" + actualProducerNum + "): " + e.getMessage(), e);
                    break;
                }
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("事务生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                if (consumeAfterSend) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    for (int p = 0; p < activeProducers.size(); p++) {
                        final TlqcnClient currentTxClient = activeTxClients.get(p);
                        final Producer<byte[]> currentProducer = activeProducers.get(p);
                        for (int t = 0; t < threadsPerProducer; t++) {
                            workerFutures.add(perfTestExecutorService.submit(
                                    () -> runTxWorker(currentTxClient, currentProducer, payloadSize, producerLatch)));
                        }
                    }
                    long producePhaseTime = actualConsumerNum > 0 ? (testTime / 2) : testTime;
                    logPerfStep(2, 3, "先生产后消费模式: 计划先生产 " + (producePhaseTime / 1000) + " 秒...");
                    sleepWithCancelCheck(producePhaseTime, () -> isClientFailed.get() || isProduceStop.get());
                    boolean cancelled = Thread.currentThread().isInterrupted();
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();

                    awaitAndCancelWorkers(workerFutures, producerLatch, 5);
                    if (Thread.currentThread().isInterrupted()) {
                        cancelled = true;
                    }
                    closeProducers(activeProducers);
                    closeTxClients(activeTxClients);

                    if (!cancelled && !isClientFailed.get() && actualConsumerNum > 0) {
                        long intervalWait = Math.min(caseInterval > 0 ? caseInterval : 2000, 2000);
                        sleepWithCancelCheck(intervalWait, isClientFailed::get);

                        if (!Thread.currentThread().isInterrupted() && !isClientFailed.get()) {
                            long consumePhaseTime = testTime / 2;
                            logPerfStep(2, 3, "先生产后消费模式: 启动 " + actualConsumerNum + " 个消费者拉取消息 (计划时长 " + (consumePhaseTime / 1000) + " 秒)...");
                            consumeStartTime = System.currentTimeMillis();
                            activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                            if (activeConsumers.size() < actualConsumerNum) {
                                markClientFailure("先生产后消费模式消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                            }
                            if (!Thread.currentThread().isInterrupted() && !isClientFailed.get()) {
                                sleepWithCancelCheck(consumePhaseTime, () -> isClientFailed.get() || isConsumeStop.get());
                            }
                            isConsumeStop.set(true);
                            consumeEndTime = System.currentTimeMillis();
                            closeConsumers(activeConsumers);
                        }
                    }
                } else {
                    // 并发模式: 先启动消费者，再统一启动事务生产者与计时起点
                    if (actualConsumerNum > 0) {
                        activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                        if (activeConsumers.size() < actualConsumerNum) {
                            markClientFailure("并发消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                        }
                    }

                    if (!isClientFailed.get()) {
                        startMetricsReporter();
                        produceStartTime = System.currentTimeMillis();
                        consumeStartTime = produceStartTime;
                        for (int p = 0; p < activeProducers.size(); p++) {
                            final TlqcnClient currentTxClient = activeTxClients.get(p);
                            final Producer<byte[]> currentProducer = activeProducers.get(p);
                            for (int t = 0; t < threadsPerProducer; t++) {
                                workerFutures.add(perfTestExecutorService.submit(
                                        () -> runTxWorker(currentTxClient, currentProducer, payloadSize, producerLatch)));
                            }
                        }
                        logPerfStep(2, 3, "并发事务生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒)...");
                        sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                    }
                    isProduceStop.set(true);
                    produceEndTime = System.currentTimeMillis();
                    isConsumeStop.set(true);
                    consumeEndTime = System.currentTimeMillis();

                    awaitAndCancelWorkers(workerFutures, workerFutures.isEmpty() ? null : producerLatch, 5);
                    closeProducers(activeProducers);
                    closeTxClients(activeTxClients);
                    closeConsumers(activeConsumers);
                }
            }
            } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            awaitAndCancelWorkers(workerFutures, null, 0);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总性能指标...");
            closeProducers(activeProducers);
            closeTxClients(activeTxClients);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
            }

            long totalProduced = produceNum.get();
            long totalConsumed = consumerNumCount.get();
            long sendFails = sendFailCount.get();

            double produceDurationSec = Math.max(0.001, (produceEndTime - produceStartTime) / 1000.0);
            double produceTps = totalProduced / produceDurationSec;
            double produceThroughputMB = (totalProduced * (long) payloadSize) / (1024.0 * 1024.0) / produceDurationSec;

            double consumeDurationSec = Math.max(0.001, (consumeEndTime - consumeStartTime) / 1000.0);
            double consumeTps = totalConsumed / consumeDurationSec;
            double consumeThroughputMB = (totalConsumed * (long) payloadSize) / (1024.0 * 1024.0) / consumeDurationSec;

            boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0);
            if (actualConsumerNum > 0) {
            pass = pass && (totalConsumed > 0);
            }

            String summary;
            if (isClientFailed.get()) {
            summary = String.format("性能压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
            } else {
            summary = String.format("事务消息性能压测完成: 总提交=%d条, 发送失败=%d条, 总消费=%d条, 生产均值TPS=%.1f msg/s, 生产吞吐量=%.2f MB/s",
                    totalProduced, sendFails, totalConsumed, produceTps, produceThroughputMB);
            if (actualConsumerNum > 0) {
                summary += String.format(", 消费均值TPS=%.1f msg/s, 消费吞吐量=%.2f MB/s", consumeTps, consumeThroughputMB);
            }
            }
            String detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d",
                produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                payloadSize, topicPartitionNum);

            return CaseTemplate.Verdict.of(pass, summary, detail);
        });
    }

    private void runTxWorker(TlqcnClient txClient, Producer<byte[]> producer, int msgSize, CountDownLatch latch) {
        try {
            byte[] payload = new byte[msgSize];
            while (!isProduceStop.get() && !isClientFailed.get() && !Thread.currentThread().isInterrupted()) {
                long startNs = System.nanoTime();
                Transaction txn = null;
                try {
                    txn = txClient.newTransaction()
                            .withTransactionTimeout(30, TimeUnit.SECONDS)
                            .build().get(15, TimeUnit.SECONDS);
                    producer.newMessage(txn).value(payload).send();
                    txn.commit().get(15, TimeUnit.SECONDS);

                    long costNs = System.nanoTime() - startNs;
                    recordLatency(costNs);
                    messagesSent.increment();
                    bytesSent.add(msgSize);
                    produceNum.incrementAndGet();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    if (isProduceStop.get() || Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    sendFailCount.incrementAndGet();
                    producerLog.error(PERF_PRODUCER_TEST, "事务消息生产提交异常: {}", e.getMessage(), e);
                    if (txn != null) {
                        try {
                            txn.abort().get(10, TimeUnit.SECONDS);
                        } catch (Exception abortEx) {
                            producerLog.warn(PERF_PRODUCER_TEST, "事务回滚异常: {}", abortEx.getMessage());
                        }
                    }
                    if (isFatalClientException(e)) {
                        markClientFailure("事务客户端连接已关闭", e);
                        break;
                    }
                    try {
                        Thread.sleep(10);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        } finally {
            latch.countDown();
        }
    }
}
