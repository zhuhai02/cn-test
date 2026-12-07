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
 * 端到端 S2C 时延压测（POC 9.3）。
 */
@Component
public class PerfS2cCases extends PerfTestSupport {
    @Autowired
    public PerfS2cCases(TlqcnClient tlqcnClient, @Autowired(required = false) TlqcnAdmin tlqcnAdmin,
                               ExecutorService perfTestExecutorService, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, perfTestExecutorService, tlqcnProperties);
    }

    @TestCase(key = "perfS2cTest", name = "端到端生产到消费时延压测", category = "PERF", poc = "POC 9.3",
            desc = "端到端生产到消费 S2C 传输时延压测，实时统计 Avg/P99 RT 验证 <15ms 达标值",
            switchKey = "enable-perf-s2c-test", paramsProvider = "perfS2cParams")
    public void perfS2cTest(CaseParams p) {
        preparePerf(p);
        PerfArgs a = perfArgs(p);
        s2cPerfTest(a.producerNum, a.consumerNum, a.topicPartitionNum, a.msgSize, a.perProducerThreadNum,
                a.consumeAfterSend, a.syncAck, s2cThreshold(p));
    }

    private void s2cPerfTest(int producerNum, int consumerNum, int topicPartitionNum, int msgSize,
                            int perProducerThreadNum, boolean consumeAfterSend, boolean syncAck, double s2cRtThresholdMs) {
        double effectiveThreshold = s2cRtThresholdMs > 0 ? s2cRtThresholdMs : (this.s2cRtThresholdMs > 0 ? this.s2cRtThresholdMs : 0.0);
        boolean validateLatency = effectiveThreshold > 0;
        this.currentS2cThresholdMs = effectiveThreshold;
        long testStartTime = System.currentTimeMillis();
        long testTime = this.testTimePerCase > 0 ? this.testTimePerCase : 10000;
        int actualProducerNum = Math.max(1, producerNum);
        int threadsPerProducer = Math.max(1, perProducerThreadNum);
        // S2C 端到端时延压测必须至少启动 1 个消费者实例以实现实时接收与时延解析
        int actualConsumerNum = Math.max(1, consumerNum);
        int payloadSize = Math.max(1, msgSize);

        // 端到端时延压测核心检验生产到消费实时传输链路耗时，强制采用并发生产消费模式
        if (consumeAfterSend) {
            producerLog.warn(PERF_PRODUCER_TEST, "S2C 端到端时延压测要求生产与消费并发实时运行，自动调整 consumeAfterSend=false");
            consumerLog.warn(PERF_CONSUMER_TEST, "S2C 端到端时延压测要求生产与消费并发实时运行，自动调整 consumeAfterSend=false");
            consumeAfterSend = false;
        }

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", topic);
        params.put("producerNum", actualProducerNum);
        params.put("consumerNum", actualConsumerNum);
        params.put("topicPartitionNum", topicPartitionNum);
        params.put("msgSize", payloadSize);
        params.put("perProducerThreadNum", threadsPerProducer);
        params.put("testTimePerCase", testTime);
        params.put("consumeAfterSend", false);
        params.put("syncAck", syncAck);
        if (validateLatency) {
            params.put("s2cRtThresholdMs", effectiveThreshold);
            params.put("rtTarget", "<" + effectiveThreshold + "ms");
        } else {
            params.put("s2cRtThresholdMs", "未配置(不校验)");
            params.put("rtTarget", "仅度量(不校验)");
        }

        // 同时输出至生产与消费两份专属日志文件
        runPerfCase("POC-9.3", "性能基准压测-端到端生产到消费时延", "s2cPerfTest", params, () -> {

            resetMetrics();
            clearAndCreatePartitionedTopic(topic, topicPartitionNum);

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
            logPerfStep(1, 3, "初始化 " + actualProducerNum + " 个生产者实例(" + totalProducerWorkers + " 工作线程)与 "
                    + actualConsumerNum + " 个实时消费者实例...");

            for (int p = 0; p < actualProducerNum; p++) {
                Producer<byte[]> producer = createProducer();
                if (producer == null) {
                    markClientFailure("创建同步 Producer 失败 (" + (p + 1) + "/" + actualProducerNum + ")", null);
                    break;
                }
                activeProducers.add(producer);
            }

            if (isClientFailed.get() || activeProducers.size() < actualProducerNum) {
                markClientFailure("生产者初始化未全部就绪 (成功: " + activeProducers.size() + "/" + actualProducerNum + ")", null);
            } else {
                // 先启动实时消费者并订阅就绪，再启动生产者发送与计时起点，避免冷启动堆积污染 S2C 时延
                activeConsumers.addAll(startConsumers(actualConsumerNum, syncAck));
                if (activeConsumers.size() < actualConsumerNum) {
                    markClientFailure("消费者客户端创建失败 (期望: " + actualConsumerNum + ", 实际成功: " + activeConsumers.size() + ")", null);
                }

                if (!isClientFailed.get()) {
                    startMetricsReporter();
                    produceStartTime = System.currentTimeMillis();
                    consumeStartTime = produceStartTime;
                    for (Producer<byte[]> producer : activeProducers) {
                        for (int t = 0; t < threadsPerProducer; t++) {
                            workerFutures.add(perfTestExecutorService.submit(() -> runSyncWorker(producer, payloadSize, producerLatch)));
                        }
                    }
                    logPerfStep(2, 3, "并发生产与消费运行中 (计划时长 " + (testTime / 1000) + " 秒，实时采集端到端 S2C 时延)...");
                    sleepWithCancelCheck(testTime, () -> isClientFailed.get() || isProduceStop.get() || isConsumeStop.get());
                }
                isProduceStop.set(true);
                produceEndTime = System.currentTimeMillis();
                isConsumeStop.set(true);
                consumeEndTime = System.currentTimeMillis();

                awaitAndCancelWorkers(workerFutures, workerFutures.isEmpty() ? null : producerLatch, 5);
                closeProducers(activeProducers);
                closeConsumers(activeConsumers);
            }
            } finally {
            isProduceStop.set(true);
            isConsumeStop.set(true);
            awaitAndCancelWorkers(workerFutures, null, 0);
            logPerfStep(3, 3, "停止发送与消费，等待资源回收并汇总端到端时延指标...");
            closeProducers(activeProducers);
            closeConsumers(activeConsumers);
            stopMetricsReporter();
            this.currentS2cThresholdMs = this.s2cRtThresholdMs;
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

            double finalS2cAvgMs = 0.0;
            double finalS2cP99Ms = 0.0;
            long totalS2c = globalS2cCount.sum();
            if (totalS2c > 0) {
                finalS2cAvgMs = (double) globalS2cTotalNs.sum() / totalS2c / 1_000_000.0;
            }
            List<Long> allS2cList = snapshotAllTimeS2cSamples();
            if (!allS2cList.isEmpty()) {
                Collections.sort(allS2cList);
                int p99Idx = (int) Math.min(allS2cList.size() - 1, Math.ceil(allS2cList.size() * 0.99) - 1);
                finalS2cP99Ms = allS2cList.get(Math.max(0, p99Idx)) / 1_000_000.0;
            }

            boolean hasS2cSamples = totalS2c > 0 && !allS2cList.isEmpty();
            boolean rtCompliant = !validateLatency
                    || (hasS2cSamples && (finalS2cP99Ms < effectiveThreshold) && (finalS2cAvgMs < effectiveThreshold));
            boolean pass = !isClientFailed.get() && (totalProduced > 0) && (sendFails == 0) && (totalConsumed > 0) && rtCompliant;

            String summary;
            if (isClientFailed.get()) {
            summary = String.format("端到端时延压测因客户端异常提前终止: 总生产=%d条, 发送失败=%d条, 总消费=%d条",
                    totalProduced, sendFails, totalConsumed);
            } else if (validateLatency) {
            summary = String.format("端到端时延压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 端到端Avg RT=%.2f ms, 端到端P99 RT=%.2f ms, 对标POC 9.3(<%.1fms)判定=%s, 生产均值TPS=%.1f msg/s, 消费均值TPS=%.1f msg/s",
                    totalProduced, sendFails, totalConsumed, finalS2cAvgMs, finalS2cP99Ms, effectiveThreshold, rtCompliant ? "PASS(达标)" : "FAIL(超标)",
                    produceTps, consumeTps);
            } else {
            summary = String.format("端到端时延压测完成: 总生产=%d条, 发送失败=%d条, 总消费=%d条, 端到端Avg RT=%.2f ms, 端到端P99 RT=%.2f ms (未配置阈值，不作时延判定), 生产均值TPS=%.1f msg/s, 消费均值TPS=%.1f msg/s",
                    totalProduced, sendFails, totalConsumed, finalS2cAvgMs, finalS2cP99Ms,
                    produceTps, consumeTps);
            }
            String detail;
            if (validateLatency) {
            detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d, 判定标准: 端到端 Avg/P99 RT < %.1fms",
                    produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                    payloadSize, topicPartitionNum, effectiveThreshold);
            } else {
            detail = String.format("实测生产时长=%.1fs, 实测消费时长=%.1fs, 生产者=%d(线程/实例=%d), 消费者=%d, 单包大小=%dB, 分区数=%d, 判定标准: 未配置阈值(仅采集度量，不作判定)",
                    produceDurationSec, consumeDurationSec, actualProducerNum, threadsPerProducer, actualConsumerNum,
                    payloadSize, topicPartitionNum);
            }

            return CaseTemplate.Verdict.of(pass, summary, detail);
        });
    }
}
