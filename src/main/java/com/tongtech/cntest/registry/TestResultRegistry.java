package com.tongtech.cntest.registry;

import com.tongtech.cntest.model.TestResult;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 线程安全的测试执行状态与结果注册表
 */
@Component
public class TestResultRegistry {

    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final Map<String, TestResult> latestResults = new ConcurrentHashMap<>();
    private final List<TestResult> history = new CopyOnWriteArrayList<>();
    private static final int MAX_HISTORY_SIZE = 200;

    /**
     * 标记用例开始运行
     */
    public void startRunning(String caseKey, Map<String, Object> params) {
        TestResult result = TestResult.builder()
                .caseKey(caseKey)
                .status("RUNNING")
                .startTime(LocalDateTime.now().format(FORMATTER))
                .executedParams(params != null ? new HashMap<>(params) : Collections.emptyMap())
                .summary("用例正在执行中...")
                .build();
        latestResults.put(caseKey, result);
    }

    /**
     * 记录用例执行成功
     */
    public void recordSuccess(String caseKey, long durationMs, String summary, Map<String, Object> params) {
        TestResult prev = latestResults.get(caseKey);
        String startTime = (prev != null && prev.getStartTime() != null) ? prev.getStartTime() : LocalDateTime.now().format(FORMATTER);
        TestResult result = TestResult.builder()
                .caseKey(caseKey)
                .status("SUCCESS")
                .startTime(startTime)
                .endTime(LocalDateTime.now().format(FORMATTER))
                .durationMs(durationMs)
                .executedParams(params != null ? new HashMap<>(params) : (prev != null ? prev.getExecutedParams() : Collections.emptyMap()))
                .summary(summary != null ? summary : "执行成功")
                .errorMessage(null)
                .build();

        latestResults.put(caseKey, result);
        addToHistory(result);
    }

    /**
     * 记录用例执行失败
     */
    public void recordFailure(String caseKey, long durationMs, String errorMessage, Map<String, Object> params) {
        TestResult prev = latestResults.get(caseKey);
        String startTime = (prev != null && prev.getStartTime() != null) ? prev.getStartTime() : LocalDateTime.now().format(FORMATTER);
        String summary = (errorMessage != null && !errorMessage.isBlank()) ? errorMessage : "执行异常失败";
        TestResult result = TestResult.builder()
                .caseKey(caseKey)
                .status("FAILED")
                .startTime(startTime)
                .endTime(LocalDateTime.now().format(FORMATTER))
                .durationMs(durationMs)
                .executedParams(params != null ? new HashMap<>(params) : (prev != null ? prev.getExecutedParams() : Collections.emptyMap()))
                .summary(summary)
                .errorMessage(errorMessage)
                .build();

        latestResults.put(caseKey, result);
        addToHistory(result);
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
     * 获取历史执行记录
     */
    public List<TestResult> getHistory() {
        return Collections.unmodifiableList(history);
    }

    /**
     * 清空所有结果记录
     */
    public void clearResults() {
        latestResults.clear();
        history.clear();
    }

    private void addToHistory(TestResult result) {
        history.add(0, result);
        if (history.size() > MAX_HISTORY_SIZE) {
            history.remove(history.size() - 1);
        }
    }
}

