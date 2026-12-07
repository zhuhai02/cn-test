package com.tongtech.cntest.registry;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 线程安全的测试执行状态与结果注册表
 * <p>
 * 每次调度（单用例/批量/自跑/重跑）对应一个 {@link TestRun}，用例结果携带 runId；
 * 任一状态变化都会触发 {@link ResultPersistence}（若存在）落盘，重启后可恢复。
 * </p>
 */
@Slf4j
@Component
public class TestResultRegistry {

    public static final String STATUS_RUNNING = "RUNNING";
    public static final String STATUS_SUCCESS = "SUCCESS";
    public static final String STATUS_FAILED = "FAILED";
    public static final String STATUS_SKIPPED = "SKIPPED";

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter RUN_ID_FORMAT = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    private static final int MAX_RUNS = 200;

    private final Map<String, TestResult> latestResults = new ConcurrentHashMap<>();
    private final List<TestResult> history = new CopyOnWriteArrayList<>();
    private final List<TestRun> runs = new CopyOnWriteArrayList<>();
    private final Map<String, TestRun> runIndex = new ConcurrentHashMap<>();
    private final AtomicInteger runSequence = new AtomicInteger();

    private volatile TestRun currentRun;
    private volatile int maxHistorySize = 200;

    /** 可选的落盘实现（单测直接 new 时为空） */
    private ResultPersistence persistence;

    @Autowired(required = false)
    public void setPersistence(ResultPersistence persistence) {
        this.persistence = persistence;
    }

    @Autowired(required = false)
    public void setTlqcnProperties(TlqcnProperties tlqcnProperties) {
        if (tlqcnProperties != null && tlqcnProperties.getRunner() != null) {
            setMaxHistorySize(tlqcnProperties.getRunner().getMaxHistorySize());
        }
    }

    public void setMaxHistorySize(int maxHistorySize) {
        if (maxHistorySize > 0) {
            this.maxHistorySize = maxHistorySize;
        }
    }

    // ------------------------------------------------------------------ Run 生命周期

    /**
     * 开始一次调度
     */
    public synchronized TestRun startRun(String trigger, List<String> caseKeys, Map<String, String> environment) {
        TestRun run = TestRun.builder()
                .runId(generateRunId())
                .trigger(trigger)
                .startTime(LocalDateTime.now().format(FORMATTER))
                .status(TestRun.STATUS_RUNNING)
                .caseKeys(caseKeys != null ? new ArrayList<>(caseKeys) : new ArrayList<>())
                .environment(environment != null ? new LinkedHashMap<>(environment) : new LinkedHashMap<>())
                .build();
        runs.add(0, run);
        runIndex.put(run.getRunId(), run);
        while (runs.size() > MAX_RUNS) {
            TestRun removed = runs.remove(runs.size() - 1);
            runIndex.remove(removed.getRunId());
        }
        currentRun = run;
        persist();
        return run;
    }

    /**
     * 结束当前调度并统计
     */
    public synchronized void finishRun(String status) {
        TestRun run = currentRun;
        if (run == null) {
            return;
        }
        run.setEndTime(LocalDateTime.now().format(FORMATTER));
        run.setStatus(status != null ? status : TestRun.STATUS_FINISHED);
        run.recount(latestResultsOfRun(run.getRunId()));
        currentRun = null;
        persist();
    }

    public TestRun getCurrentRun() {
        return currentRun;
    }

    public TestRun getRun(String runId) {
        return runIndex.get(runId);
    }

    public List<TestRun> getRuns() {
        return Collections.unmodifiableList(runs);
    }

    /**
     * 指定 Run 内各用例的最终结果（取该 Run 内每个用例最后一次记录）
     */
    public Map<String, TestResult> latestResultsOfRun(String runId) {
        Map<String, TestResult> result = new LinkedHashMap<>();
        for (TestResult r : history) {
            if (runId != null && runId.equals(r.getRunId())) {
                result.putIfAbsent(r.getCaseKey(), r); // history 为新在前，首条即最终
            }
        }
        return result;
    }

    // ------------------------------------------------------------------ 用例结果

    /**
     * 标记用例开始运行
     */
    public synchronized void startRunning(String caseKey, Map<String, Object> params) {
        TestResult result = TestResult.builder()
                .runId(currentRun != null ? currentRun.getRunId() : null)
                .caseKey(caseKey)
                .status(STATUS_RUNNING)
                .startTime(LocalDateTime.now().format(FORMATTER))
                .executedParams(params != null ? new HashMap<>(params) : Collections.emptyMap())
                .summary("用例正在执行中...")
                .build();
        latestResults.put(caseKey, result);
        persist();
    }

    /**
     * 记录用例执行成功
     */
    public synchronized void recordSuccess(String caseKey, long durationMs, String summary, Map<String, Object> params) {
        TestResult result = buildFinished(caseKey, STATUS_SUCCESS, durationMs, summary, null, params);
        latestResults.put(caseKey, result);
        addToHistory(result);
        persist();
    }

    /**
     * 记录用例执行失败
     */
    public synchronized void recordFailure(String caseKey, long durationMs, String errorMessage, Map<String, Object> params) {
        String summary = (errorMessage != null && !errorMessage.isBlank()) ? errorMessage : "执行异常失败";
        TestResult result = buildFinished(caseKey, STATUS_FAILED, durationMs, summary, errorMessage, params);
        latestResults.put(caseKey, result);
        addToHistory(result);
        persist();
    }

    /**
     * 记录用例被跳过（桩用例、环境不满足等），不计入通过也不计入失败
     */
    public synchronized void recordSkipped(String caseKey, long durationMs, String reason, Map<String, Object> params) {
        String summary = reason != null && !reason.isBlank() ? reason : "用例已跳过";
        TestResult result = buildFinished(caseKey, STATUS_SKIPPED, durationMs, summary, null, params);
        latestResults.put(caseKey, result);
        addToHistory(result);
        persist();
    }

    private TestResult buildFinished(String caseKey, String status, long durationMs, String summary,
            String errorMessage, Map<String, Object> params) {
        TestResult prev = latestResults.get(caseKey);
        boolean prevRunning = prev != null && STATUS_RUNNING.equals(prev.getStatus());
        String now = LocalDateTime.now().format(FORMATTER);
        String startTime = (prevRunning && prev.getStartTime() != null) ? prev.getStartTime() : now;
        String runId = prevRunning ? prev.getRunId() : (currentRun != null ? currentRun.getRunId() : null);
        return TestResult.builder()
                .runId(runId)
                .caseKey(caseKey)
                .status(status)
                .startTime(startTime)
                .endTime(now)
                .durationMs(durationMs)
                .executedParams(params != null ? new HashMap<>(params)
                        : (prevRunning && prev.getExecutedParams() != null ? prev.getExecutedParams() : Collections.emptyMap()))
                .summary(summary)
                .errorMessage(errorMessage)
                .build();
    }

    /**
     * 获取单个用例的最新状态
     */
    public TestResult getResult(String caseKey) {
        return latestResults.get(caseKey);
    }

    /**
     * 获取所有用例的最新执行状态映射
     */
    public Map<String, TestResult> getAllResults() {
        return Collections.unmodifiableMap(latestResults);
    }

    /**
     * 获取历史执行记录（新在前）
     */
    public List<TestResult> getHistory() {
        return Collections.unmodifiableList(history);
    }

    /**
     * 清空所有结果记录
     */
    public synchronized void clearResults() {
        latestResults.clear();
        history.clear();
        runs.clear();
        runIndex.clear();
        currentRun = null;
        persist();
    }

    // ------------------------------------------------------------------ 恢复与落盘

    /**
     * 从持久化快照恢复（兼容双参调用）
     */
    public synchronized void restore(List<TestRun> savedRuns, List<TestResult> savedHistory) {
        restore(savedRuns, savedHistory, null);
    }

    /**
     * 从持久化快照恢复（应用启动时调用，含重启中断的 RUNNING 记录恢复）
     */
    public synchronized void restore(List<TestRun> savedRuns, List<TestResult> savedHistory,
            Map<String, TestResult> savedLatestResults) {
        boolean mutated = false;
        if (savedRuns != null) {
            for (TestRun r : savedRuns) {
                runs.add(r);
                runIndex.put(r.getRunId(), r);
            }
        }
        if (savedHistory != null) {
            for (TestResult r : savedHistory) {
                history.add(r);
            }
            for (int i = history.size() - 1; i >= 0; i--) { // 旧到新，后者覆盖
                TestResult r = history.get(i);
                latestResults.put(r.getCaseKey(), r);
            }
        }
        if (savedLatestResults != null) {
            for (Map.Entry<String, TestResult> e : savedLatestResults.entrySet()) {
                TestResult r = e.getValue();
                if (r != null && STATUS_RUNNING.equals(r.getStatus())) {
                    latestResults.put(e.getKey(), r);
                }
            }
        }
        // 重启时仍在 RUNNING 的记录视为中断，落账为 FAILED 并补入历史
        String now = LocalDateTime.now().format(FORMATTER);
        for (TestResult r : latestResults.values()) {
            if (STATUS_RUNNING.equals(r.getStatus())) {
                r.setStatus(STATUS_FAILED);
                r.setEndTime(now);
                r.setSummary("应用重启，用例执行被中断");
                r.setErrorMessage("应用重启，用例执行被中断");
                addToHistory(r);
                mutated = true;
            }
        }
        for (TestRun run : runs) {
            if (TestRun.STATUS_RUNNING.equals(run.getStatus())) {
                run.setStatus(TestRun.STATUS_STOPPED);
                run.setEndTime(now);
                run.recount(latestResultsOfRun(run.getRunId()));
                mutated = true;
            }
        }
        if (mutated) {
            persist();
        }
    }

    private String generateRunId() {
        return LocalDateTime.now().format(RUN_ID_FORMAT) + "-" + String.format("%03d", runSequence.incrementAndGet() % 1000);
    }

    private synchronized void addToHistory(TestResult result) {
        history.add(0, result);
        while (history.size() > maxHistorySize) {
            history.remove(history.size() - 1);
        }
    }

    private synchronized void persist() {
        if (persistence != null) {
            try {
                ResultPersistence.Snapshot snapshot = new ResultPersistence.Snapshot();
                snapshot.savedAt = LocalDateTime.now().format(FORMATTER);
                snapshot.runs = new ArrayList<>(runs);
                snapshot.latestResults = new LinkedHashMap<>(latestResults);
                snapshot.history = new ArrayList<>(history);
                persistence.save(snapshot);
            } catch (Exception e) {
                log.warn("[结果落盘] 持久化失败（不影响内存结果）: {}", e.getMessage());
            }
        }
    }

    /**
     * 应用启动：恢复上次落盘的结果
     */
    @PostConstruct
    public synchronized void init() {
        if (persistence != null) {
            try {
                ResultPersistence.Snapshot snapshot = persistence.load();
                if (snapshot != null) {
                    restore(snapshot.runs, snapshot.history, snapshot.latestResults);
                }
            } catch (Exception e) {
                log.warn("[结果落盘] 启动恢复失败: {}", e.getMessage());
            }
        }
    }
}
