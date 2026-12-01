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
import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.springframework.stereotype.Component;

/**
 * 压测指标层：全局计数器、限流采样、窗口重置，以及同时写入生产/消费专属日志的横幅与判定辅助。
 * 指标为进程级静态（同一时刻只运行一个压测用例），用例开始时通过 {@link #resetMetrics()} 清零。
 */
public abstract class PerfMetricsSupport {
    protected static final Logger log = LoggerFactory.getLogger(PerfMetricsSupport.class);
    protected static final Logger producerLog = LoggerFactory.getLogger("PERF_PRODUCER_TEST_LOGGER");
    protected static final Logger consumerLog = LoggerFactory.getLogger("PERF_CONSUMER_TEST_LOGGER");
    protected static final Marker PERF_PRODUCER_TEST = MarkerFactory.getMarker("PERF_PRODUCER_TEST");
    protected static final Marker PERF_CONSUMER_TEST = MarkerFactory.getMarker("PERF_CONSUMER_TEST");

    protected static final LongAdder messagesSent = new LongAdder();
    protected static final LongAdder bytesSent = new LongAdder();
    protected static final LongAdder messagesReceived = new LongAdder();
    protected static final LongAdder bytesReceived = new LongAdder();

    // O(1) 无锁限流采样队列与配额计数器 (单窗口上限 10000 样本)
    protected static final ConcurrentLinkedQueue<Long> latencySamples = new ConcurrentLinkedQueue<>();
    protected static final AtomicLong sampleCount = new AtomicLong(0);

    // 端到端 (S2C: Send-to-Consume) 采样队列与配额计数器 (对标 POC 9.3，单窗口上限 10000 样本)
    protected static final ConcurrentLinkedQueue<Long> s2cLatencySamples = new ConcurrentLinkedQueue<>();
    protected static final AtomicLong s2cSampleCount = new AtomicLong(0);

    // 全局累积端到端指标统计（用于整场用例达标裁决）
    protected final LongAdder globalS2cTotalNs = new LongAdder();
    protected final LongAdder globalS2cCount = new LongAdder();
    protected static final ConcurrentLinkedQueue<Long> allTimeS2cSamples = new ConcurrentLinkedQueue<>();
    protected static final AtomicLong allTimeS2cSampleCount = new AtomicLong(0);

    static final DecimalFormat THROUGHPUTFORMAT = new PaddingDecimalFormat("0.0", 8);

    // 生产与消费独立控制信号，消除先发后收与并发模式下的竞态干扰
    protected final AtomicBoolean isProduceStop = new AtomicBoolean(false);
    protected final AtomicBoolean isConsumeStop = new AtomicBoolean(false);
    protected final AtomicBoolean isTesting = new AtomicBoolean(false);
    protected final AtomicBoolean isClientFailed = new AtomicBoolean(false);
    protected volatile Future<?> metricsReporterFuture = null;

    protected final AtomicLong produceNum = new AtomicLong(0);
    protected final AtomicLong consumerNumCount = new AtomicLong(0);
    protected final AtomicLong sendFailCount = new AtomicLong(0);

    /**
     * O(1) 无锁限流采样：避免高吞吐下 ConcurrentLinkedQueue.size() O(N) 遍历引发性能雪崩
     */
    protected static void recordLatency(long costNs) {
        if (sampleCount.get() < 10000 && sampleCount.incrementAndGet() <= 10000) {
            latencySamples.offer(costNs);
        }
    }

    /**
     * O(1) 端到端传输时延无锁限流采样 (窗口级)
     */
    protected static void recordS2cLatency(long costNs) {
        if (s2cSampleCount.get() < 10000 && s2cSampleCount.incrementAndGet() <= 10000) {
            s2cLatencySamples.offer(costNs);
        }
    }

    /**
     * 全局端到端传输时延限流采样 (整场用例 P99 裁决级，上限 20000 样本)
     */
    protected static void recordAllTimeS2c(long costNs) {
        if (allTimeS2cSampleCount.get() < 20000 && allTimeS2cSampleCount.incrementAndGet() <= 20000) {
            allTimeS2cSamples.offer(costNs);
        }
    }

    /**
     * 重置所有性能指标与状态标志
     */
    protected void resetMetrics() {
        produceNum.set(0);
        consumerNumCount.set(0);
        sendFailCount.set(0);
        messagesSent.reset();
        bytesSent.reset();
        messagesReceived.reset();
        bytesReceived.reset();
        latencySamples.clear();
        sampleCount.set(0);
        s2cLatencySamples.clear();
        s2cSampleCount.set(0);
        globalS2cTotalNs.reset();
        globalS2cCount.reset();
        allTimeS2cSamples.clear();
        allTimeS2cSampleCount.set(0);
        isProduceStop.set(false);
        isConsumeStop.set(false);
        isClientFailed.set(false);
    }

    /**
     * 将用例开始横幅与配置信息同时记录至生产与消费专属日志文件
     */
    protected void logPerfCaseStart(String caseCode, String caseName, String methodName, Map<String, Object> params) {
        TestLogHelper.logCaseStart(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, methodName, params);
        TestLogHelper.logCaseStart(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, methodName, params);
    }

    /**
     * 将执行步骤说明同时记录至生产与消费专属日志文件
     */
    protected void logPerfStep(int stepIndex, int totalSteps, String stepDesc) {
        TestLogHelper.logStep(producerLog, PERF_PRODUCER_TEST, stepIndex, totalSteps, stepDesc);
        TestLogHelper.logStep(consumerLog, PERF_CONSUMER_TEST, stepIndex, totalSteps, stepDesc);
    }

    /**
     * 将用例判定结果同时记录至生产与消费专属日志文件
     */
    protected void logPerfVerdict(String caseCode, String caseName, boolean pass, String summary, String detail) {
        TestLogHelper.logVerdict(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, summary, detail);
        TestLogHelper.logVerdict(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, summary, detail);
    }

    /**
     * 将用例结束横幅同时记录至生产与消费专属日志文件
     */
    protected void logPerfCaseEnd(String caseCode, String caseName, boolean pass, long durationMs) {
        TestLogHelper.logCaseEnd(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, durationMs);
        TestLogHelper.logCaseEnd(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, durationMs);
    }

}
