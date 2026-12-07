package com.tongtech.cntest.service.perf;

import com.tongtech.cntest.utils.CaseContext;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.PaddingDecimalFormat;
import com.tongtech.cntest.utils.TestLogHelper;

import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

/**
 * 压测指标层：实例级计数器、O(1) 无锁蓄水池采样（消除冷启动截断偏差）、窗口重置，
 * 以及同时写入生产/消费专属日志的横幅与判定辅助。
 */
public abstract class PerfMetricsSupport {
    protected static final Logger log = LoggerFactory.getLogger(PerfMetricsSupport.class);
    protected static final Logger producerLog = LoggerFactory.getLogger("PERF_PRODUCER_TEST_LOGGER");
    protected static final Logger consumerLog = LoggerFactory.getLogger("PERF_CONSUMER_TEST_LOGGER");
    protected static final Marker PERF_PRODUCER_TEST = MarkerFactory.getMarker("PERF_PRODUCER_TEST");
    protected static final Marker PERF_CONSUMER_TEST = MarkerFactory.getMarker("PERF_CONSUMER_TEST");

    static final int WINDOW_RESERVOIR_SIZE = 10_000;
    static final int ALL_TIME_S2C_RESERVOIR_SIZE = 20_000;

    protected final LongAdder messagesSent = new LongAdder();
    protected final LongAdder bytesSent = new LongAdder();
    protected final LongAdder messagesReceived = new LongAdder();
    protected final LongAdder bytesReceived = new LongAdder();

    // O(1) 无锁蓄水池采样 (窗口级，上限 10000 样本，覆盖整个窗口而非仅前 10000 条)
    private final AtomicLongArray latencyReservoir = new AtomicLongArray(WINDOW_RESERVOIR_SIZE);
    protected final AtomicLong sampleCount = new AtomicLong(0);

    // 端到端 (S2C: Send-to-Consume) 窗口级蓄水池采样 (对标 POC 9.3)
    private final AtomicLongArray s2cLatencyReservoir = new AtomicLongArray(WINDOW_RESERVOIR_SIZE);
    protected final AtomicLong s2cSampleCount = new AtomicLong(0);

    // 全局累积端到端指标统计（整场用例无偏蓄水池 P99 裁决）
    protected final LongAdder globalS2cTotalNs = new LongAdder();
    protected final LongAdder globalS2cCount = new LongAdder();
    private final AtomicLongArray allTimeS2cReservoir = new AtomicLongArray(ALL_TIME_S2C_RESERVOIR_SIZE);
    protected final AtomicLong allTimeS2cSampleCount = new AtomicLong(0);

    private static final ThreadLocal<DecimalFormat> THROUGHPUT_FORMAT =
            ThreadLocal.withInitial(() -> new PaddingDecimalFormat("0.0", 8));

    // 生产与消费独立控制信号，消除先发后收与并发模式下的竞态干扰
    protected final AtomicBoolean isProduceStop = new AtomicBoolean(false);
    protected final AtomicBoolean isConsumeStop = new AtomicBoolean(false);
    protected final AtomicBoolean isTesting = new AtomicBoolean(false);
    protected final AtomicBoolean isClientFailed = new AtomicBoolean(false);
    protected volatile Future<?> metricsReporterFuture = null;

    protected final AtomicLong produceNum = new AtomicLong(0);
    protected final AtomicLong consumerNumCount = new AtomicLong(0);
    protected final AtomicLong sendFailCount = new AtomicLong(0);

    protected static String formatThroughput(double value) {
        return THROUGHPUT_FORMAT.get().format(value);
    }

    /** Vitter Algorithm R 无锁蓄水池采样：O(1) 零分配，覆盖整场/整窗口无冷启动偏差 */
    private static void reservoirSample(AtomicLongArray reservoir, AtomicLong counter, int capacity, long value) {
        long seen = counter.incrementAndGet();
        if (seen <= capacity) {
            reservoir.set((int) (seen - 1), value);
        } else {
            long slot = ThreadLocalRandom.current().nextLong(seen);
            if (slot < capacity) {
                reservoir.set((int) slot, value);
            }
        }
    }

    private static List<Long> drainReservoir(AtomicLongArray reservoir, AtomicLong counter, int capacity, boolean resetCounter) {
        long seen = resetCounter ? counter.getAndSet(0) : counter.get();
        int count = (int) Math.min(capacity, Math.max(0L, seen));
        List<Long> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(reservoir.get(i));
        }
        return list;
    }

    /**
     * O(1) 无锁发送时延蓄水池采样 (窗口级)
     */
    protected void recordLatency(long costNs) {
        reservoirSample(latencyReservoir, sampleCount, WINDOW_RESERVOIR_SIZE, costNs);
    }

    /**
     * O(1) 端到端传输时延蓄水池采样 (窗口级)
     */
    protected void recordS2cLatency(long costNs) {
        reservoirSample(s2cLatencyReservoir, s2cSampleCount, WINDOW_RESERVOIR_SIZE, costNs);
    }

    /**
     * 全局端到端传输时延蓄水池采样 (整场用例 P99 裁决级，上限 20000 样本，全程均匀采样)
     */
    protected void recordAllTimeS2c(long costNs) {
        reservoirSample(allTimeS2cReservoir, allTimeS2cSampleCount, ALL_TIME_S2C_RESERVOIR_SIZE, costNs);
    }

    protected List<Long> drainWindowLatencySamples() {
        return drainReservoir(latencyReservoir, sampleCount, WINDOW_RESERVOIR_SIZE, true);
    }

    protected List<Long> drainWindowS2cSamples() {
        return drainReservoir(s2cLatencyReservoir, s2cSampleCount, WINDOW_RESERVOIR_SIZE, true);
    }

    protected List<Long> snapshotAllTimeS2cSamples() {
        return drainReservoir(allTimeS2cReservoir, allTimeS2cSampleCount, ALL_TIME_S2C_RESERVOIR_SIZE, false);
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
        sampleCount.set(0);
        s2cSampleCount.set(0);
        globalS2cTotalNs.reset();
        globalS2cCount.reset();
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
     * 将用例判定结果同时记录至生产与消费专属日志文件（仅向 CaseContext 写入一次，避免摘要/关键数据重复拼接）
     */
    protected void logPerfVerdict(String caseCode, String caseName, boolean pass, String summary, String detail) {
        TestLogHelper.logVerdict(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, summary, detail);
        TestLogHelper.logVerdictOnly(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, summary, detail);
    }

    /**
     * 将用例结束横幅同时记录至生产与消费专属日志文件
     */
    protected void logPerfCaseEnd(String caseCode, String caseName, boolean pass, long durationMs) {
        TestLogHelper.logCaseEnd(producerLog, PERF_PRODUCER_TEST, caseCode, caseName, pass, durationMs);
        TestLogHelper.logCaseEnd(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName, pass, durationMs);
    }

    /** 性能用例体：返回本次判定；抛出异常视为执行失败 */
    @FunctionalInterface
    protected interface PerfBody {
        CaseTemplate.Verdict run() throws Exception;
    }

    /**
     * 性能用例模板：与 {@link CaseTemplate} 相同的"开始横幅 → 用例体 → 判定 → 结束横幅 → 异常兜底"语义，
     * 但横幅与判定同时写入生产/消费两份专属日志。用例体内部继续使用 {@link #logPerfStep} 记录步骤。
     */
    protected void runPerfCase(String caseCode, String caseName, String methodName, Map<String, Object> params,
            PerfBody body) {
        long start = System.currentTimeMillis();
        // 与 CaseTemplate 相同的迟到判定守卫：用例被看门狗熔断后，迟到的判定不能写入下一个用例的上下文
        CaseContext owner = TestLogHelper.boundContext();
        logPerfCaseStart(caseCode, caseName, methodName, params);
        CaseTemplate.Verdict verdict;
        try {
            verdict = body.run();
            if (verdict == null) {
                verdict = CaseTemplate.Verdict.fail("用例体未返回判定（疑似逻辑缺陷）", null);
            }
        } catch (Throwable e) {
            producerLog.error(PERF_PRODUCER_TEST, "{} 用例执行异常", caseName, e);
            consumerLog.error(PERF_CONSUMER_TEST, "{} 用例执行异常", caseName, e);
            verdict = CaseTemplate.Verdict.fail("执行异常: " + e, null);
        }
        long duration = System.currentTimeMillis() - start;
        if (!TestLogHelper.logVerdictIfOwner(owner, producerLog, PERF_PRODUCER_TEST, caseCode, caseName,
                verdict.pass(), verdict.summary(), verdict.detail())) {
            producerLog.warn(PERF_PRODUCER_TEST, "{} 已结束（可能被看门狗熔断），忽略迟到的判定: {} | {}", caseName,
                    verdict.pass() ? "PASS" : "FAIL", verdict.summary());
            consumerLog.warn(PERF_CONSUMER_TEST, "{} 已结束（可能被看门狗熔断），忽略迟到的判定: {} | {}", caseName,
                    verdict.pass() ? "PASS" : "FAIL", verdict.summary());
            return;
        }
        TestLogHelper.logVerdictOnly(consumerLog, PERF_CONSUMER_TEST, caseCode, caseName,
                verdict.pass(), verdict.summary(), verdict.detail());
        logPerfCaseEnd(caseCode, caseName, verdict.pass(), duration);
    }

}
