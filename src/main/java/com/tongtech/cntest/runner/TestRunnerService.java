package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.utils.CaseContext;
import com.tongtech.cntest.utils.EnvironmentUtil;
import com.tongtech.cntest.utils.TestLogHelper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 统一测试用例调度执行服务。
 * <p>
 * 用例元数据统一来源于 {@link TestCaseRegistry}（@TestCase 注解扫描）；本类只负责调度、看门狗与结果落账。
 * 所有用例（含各协议用例）统一通过 {@link CaseParams} 显式接收"默认参数 + 界面临时参数"合并后的生效值，
 * 不再修改共享的 TlqcnProperties，因此无需执行后恢复。
 * </p>
 */
@Slf4j
@Service
public class TestRunnerService {

    private final TlqcnProperties tlqcnProperties;
    private final TestCaseRegistry caseRegistry;
    private final TestResultRegistry testResultRegistry;

    /** caseKey → 元数据（与注册表中同一对象引用，开关/参数由注册表刷新） */
    private final Map<String, TestCaseMeta> registeredCases = new LinkedHashMap<>();
    private ExecutorService executorService = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "test-runner-dispatcher");
        t.setDaemon(true);
        return t;
    });
    /**
     * 单个用例执行工作线程池，配合看门狗超时监控与隔离熔断
     */
    private ExecutorService caseWorkerExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "test-case-worker");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean isRunning = new AtomicBoolean(false);
    private volatile Future<?> currentTask = null;
    private volatile String currentRunningCaseKey = null;
    /** 用户主动停止标记：用于把中断产生的异常统一落账为"用户手动终止执行" */
    private volatile boolean stopRequested = false;
    /** 当前调度句柄：每个批次/单用例独占实例，确保停止与收尾原子隔离 */
    private volatile RunHandle currentRunToken = null;
    /** 调度状态机锁：保护 start/stop/finish/destroy 间的线程池与状态切换 */
    private final Object runLock = new Object();

    private static final class RunHandle {
        final AtomicBoolean cancelled = new AtomicBoolean(false);
    }

    @Autowired
    public TestRunnerService(TlqcnProperties tlqcnProperties,
            TestCaseRegistry caseRegistry,
            TestResultRegistry testResultRegistry) {
        this.tlqcnProperties = tlqcnProperties;
        this.caseRegistry = caseRegistry;
        this.testResultRegistry = testResultRegistry;
    }

    @PostConstruct
    public void init() {
        if (caseRegistry.size() == 0) {
            throw new IllegalStateException("[TestRunner] 注解用例注册表为空：未扫描到任何 @TestCase 方法，请检查 Spring 容器与注解配置");
        }
        for (TestCaseDescriptor d : caseRegistry.getAll().values()) {
            registeredCases.put(d.getCaseKey(), d.getMeta());
        }
        caseRegistry.refreshAll();
        log.info("[TestRunner] 已从注解注册表加载 {} 个用例", registeredCases.size());
    }

    /**
     * 写入用例开关；返回 yml 持久化键，null 表示该用例无独立开关
     */
    public String setCaseSwitch(String caseKey, boolean enabled) {
        return caseRegistry.writeEnabled(caseKey, enabled);
    }

    /**
     * 获取所有注册的用例元数据列表
     */
    public List<TestCaseMeta> getAllCases() {
        // 动态根据最新的 TlqcnProperties 刷新开关状态
        refreshCaseEnabledStatus();
        return new ArrayList<>(registeredCases.values());
    }

    /**
     * 获取当前是否正在执行测试
     */
    public boolean isBusy() {
        return isRunning.get();
    }

    /**
     * 获取当前正在执行的用例Key
     */
    public String getCurrentRunningCaseKey() {
        return currentRunningCaseKey;
    }

    /**
     * 获取指定用例的元数据
     */
    public TestCaseMeta getCaseMeta(String caseKey) {
        return registeredCases.get(caseKey);
    }

    /**
     * 异步执行单个测试用例
     */
    public CompletableFuture<Void> runSingleCase(String caseKey, Map<String, Object> overrideParams) {
        if (!registeredCases.containsKey(caseKey)) {
            throw new IllegalArgumentException("未找到用例: " + caseKey);
        }

        CompletableFuture<Void> future = new CompletableFuture<>();
        final RunHandle runHandle;
        synchronized (runLock) {
            if (!isRunning.compareAndSet(false, true)) {
                future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
                return future;
            }
            currentRunningCaseKey = caseKey;
            stopRequested = false;
            runHandle = new RunHandle();
            currentRunToken = runHandle;
            testResultRegistry.startRun(TestRun.TRIGGER_MANUAL, Collections.singletonList(caseKey),
                    EnvironmentUtil.capture(tlqcnProperties));
            try {
                currentTask = executorService.submit(() -> {
                    Throwable error = null;
                    try {
                        executeInternal(caseKey, overrideParams, runHandle);
                    } catch (Throwable t) {
                        error = t;
                    } finally {
                        finishRun(runHandle);
                        if (error != null) {
                            future.completeExceptionally(error);
                        } else {
                            future.complete(null);
                        }
                    }
                });
            } catch (Throwable submitEx) {
                runHandle.cancelled.set(true);
                testResultRegistry.finishRun(TestRun.STATUS_STOPPED);
                currentRunningCaseKey = null;
                currentTask = null;
                currentRunToken = null;
                isRunning.set(false);
                future.completeExceptionally(submitEx);
            }
        }

        return future;
    }

    /**
     * 批量执行一组用例
     */
    public CompletableFuture<Void> runBatchCases(List<String> caseKeys) {
        return runBatchCases(caseKeys, null, TestRun.TRIGGER_BATCH);
    }

    /**
     * 批量执行一组用例（支持个性化参数覆盖）
     */
    public CompletableFuture<Void> runBatchCases(List<String> caseKeys,
            Map<String, Map<String, Object>> caseOverrides) {
        return runBatchCases(caseKeys, caseOverrides, TestRun.TRIGGER_BATCH);
    }

    /**
     * 批量执行一组用例（支持个性化参数覆盖与触发方式标记）
     */
    public CompletableFuture<Void> runBatchCases(List<String> caseKeys,
            Map<String, Map<String, Object>> caseOverrides, String trigger) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        Set<String> validKeySet = new LinkedHashSet<>();
        if (caseKeys != null) {
            for (String k : caseKeys) {
                if (k != null && registeredCases.containsKey(k)) {
                    validKeySet.add(k);
                }
            }
        }
        List<String> validKeys = new ArrayList<>(validKeySet);
        if (validKeys.isEmpty()) {
            future.completeExceptionally(new IllegalArgumentException("用例列表为空或全部未注册"));
            return future;
        }
        final RunHandle runHandle;
        synchronized (runLock) {
            if (!isRunning.compareAndSet(false, true)) {
                future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
                return future;
            }
            stopRequested = false;
            runHandle = new RunHandle();
            currentRunToken = runHandle;
            testResultRegistry.startRun(trigger != null ? trigger : TestRun.TRIGGER_BATCH, validKeys,
                    EnvironmentUtil.capture(tlqcnProperties));
            try {
                currentTask = executorService.submit(() -> {
                    Throwable error = null;
                    try {
                        for (String caseKey : validKeys) {
                            if (runHandle.cancelled.get() || Thread.currentThread().isInterrupted()) {
                                break;
                            }
                            currentRunningCaseKey = caseKey;
                            Map<String, Object> override = (caseOverrides != null) ? caseOverrides.get(caseKey) : null;
                            executeInternal(caseKey, override, runHandle);
                        }
                    } catch (Throwable t) {
                        error = t;
                    } finally {
                        finishRun(runHandle);
                        if (error != null) {
                            future.completeExceptionally(error);
                        } else {
                            future.complete(null);
                        }
                    }
                });
            } catch (Throwable submitEx) {
                runHandle.cancelled.set(true);
                testResultRegistry.finishRun(TestRun.STATUS_STOPPED);
                currentRunningCaseKey = null;
                currentTask = null;
                currentRunToken = null;
                isRunning.set(false);
                future.completeExceptionally(submitEx);
            }
        }

        return future;
    }

    /**
     * 一次调度收尾：仅当本次调度仍是当前调度时才清理状态，避免被 stop 后新启动的调度被旧线程误清理
     */
    private void finishRun(RunHandle runHandle) {
        synchronized (runLock) {
            if (currentRunToken == runHandle) {
                testResultRegistry.finishRun(runHandle.cancelled.get() || stopRequested
                        ? TestRun.STATUS_STOPPED : TestRun.STATUS_FINISHED);
                currentRunningCaseKey = null;
                currentTask = null;
                currentRunToken = null;
                isRunning.set(false);
            }
        }
    }

    /**
     * 执行所有已开启（enabled=true）的用例
     */
    public CompletableFuture<Void> runAllEnabledCases() {
        List<String> enabledKeys = new ArrayList<>();
        refreshCaseEnabledStatus();
        for (TestCaseMeta meta : registeredCases.values()) {
            if (meta.isEnabled()) {
                enabledKeys.add(meta.getCaseKey());
            }
        }
        return runBatchCases(enabledKeys, null, TestRun.TRIGGER_RUN_ALL);
    }

    /**
     * 获取当前执行结果为 FAILED 的用例 Key 列表
     */
    public List<String> getFailedCaseKeys() {
        List<String> failedKeys = new ArrayList<>();
        Map<String, TestResult> results = testResultRegistry.getAllResults();
        for (Map.Entry<String, TestResult> entry : results.entrySet()) {
            if (TestResultRegistry.STATUS_FAILED.equalsIgnoreCase(entry.getValue().getStatus())) {
                failedKeys.add(entry.getKey());
            }
        }
        return failedKeys;
    }

    /**
     * 获取失败用例最近一次执行时使用的临时参数（仅保留非默认、由用户下发的部分）
     */
    public Map<String, Map<String, Object>> getFailedCaseOverrides() {
        Map<String, Map<String, Object>> overrides = new LinkedHashMap<>();
        for (String key : getFailedCaseKeys()) {
            TestCaseMeta meta = registeredCases.get(key);
            TestResult result = testResultRegistry.getResult(key);
            Map<String, Object> executed = result != null ? result.getExecutedParams() : null;
            if (meta == null || executed == null) {
                continue;
            }
            Map<String, Object> defaults = meta.getParams() != null ? meta.getParams() : Collections.emptyMap();
            Map<String, Object> diff = new LinkedHashMap<>();
            for (Map.Entry<String, Object> e : executed.entrySet()) {
                Object dv = defaults.get(e.getKey());
                if (dv == null || !String.valueOf(dv).equals(String.valueOf(e.getValue()))) {
                    diff.put(e.getKey(), e.getValue());
                }
            }
            if (!diff.isEmpty()) {
                overrides.put(key, diff);
            }
        }
        return overrides;
    }

    /**
     * 一键重跑当前所有失败的用例（沿用首次执行时的临时参数）
     */
    public CompletableFuture<Void> runFailedCases() {
        List<String> failedKeys = getFailedCaseKeys();
        if (failedKeys.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return runBatchCases(failedKeys, getFailedCaseOverrides(), TestRun.TRIGGER_RERUN_FAILED);
    }

    /**
     * 应用启动自跑：在"全部已开启用例"基础上，额外遵守各模块总开关
     * （function-test-config.enabled / 各协议 *-test-config.enabled / perf-param-configs.enabled），
     * 统一经由调度器执行，享有结果登记、看门狗与看板展示。
     */
    public CompletableFuture<Void> runStartupCases() {
        refreshCaseEnabledStatus();
        List<String> keys = new ArrayList<>();
        for (TestCaseMeta meta : registeredCases.values()) {
            if (!meta.isEnabled()) {
                continue;
            }
            if (!isModuleEnabledOnStartup(meta.getCategory())) {
                continue;
            }
            keys.add(meta.getCaseKey());
        }
        if (keys.isEmpty()) {
            log.info("[TestRunner] 启动自跑: 无已开启用例，跳过");
            return CompletableFuture.completedFuture(null);
        }
        log.info("[TestRunner] 启动自跑 {} 个已开启用例: {}", keys.size(), keys);
        return runBatchCases(keys, null, TestRun.TRIGGER_STARTUP);
    }

    /** 模块级总开关（yml 中 <module>-test-config.enabled），未配置视为开启 */
    private boolean isModuleEnabledOnStartup(String category) {
        Object v = TestCaseDescriptor.ConfigPath.read(tlqcnProperties,
                CaseCategory.moduleConfigPath(category) + ".enabled");
        return v == null || Boolean.parseBoolean(String.valueOf(v));
    }

    /**
     * 获取指定用例当前生效的看门狗时限（毫秒），供界面展示与接口查询
     */
    public long getWatchdogTimeoutMs(String caseKey, Map<String, Object> params) {
        return calculateWatchdogTimeoutMs(registeredCases.get(caseKey), params);
    }

    /**
     * 中止当前正在运行的测试任务
     */
    public boolean stopCurrentTest() {
        synchronized (runLock) {
            RunHandle handle = currentRunToken;
            if (handle != null && isRunning.get()) {
                handle.cancelled.set(true);
                stopRequested = true;
                if (currentTask != null && !currentTask.isDone()) {
                    currentTask.cancel(true);
                }
                recycleWorkerExecutor();
                if (currentRunningCaseKey != null) {
                    testResultRegistry.recordFailure(currentRunningCaseKey, 0, "用户手动终止执行", null);
                }
                testResultRegistry.finishRun(TestRun.STATUS_STOPPED);
                try {
                    executorService.shutdownNow();
                } catch (Exception ignored) {
                }
                this.executorService = Executors.newSingleThreadExecutor(r -> {
                    Thread t = new Thread(r, "test-runner-dispatcher");
                    t.setDaemon(true);
                    return t;
                });
                currentRunningCaseKey = null;
                currentTask = null;
                currentRunToken = null;
                isRunning.set(false);
                TestLogHelper.unbind();
                return true;
            }
            return false;
        }
    }

    /**
     * 重建单个用例执行工作线程池，防止超时阻塞线程污染后续任务
     */
    private synchronized void recycleWorkerExecutor() {
        if (caseWorkerExecutor != null) {
            try {
                caseWorkerExecutor.shutdownNow();
            } catch (Exception ignored) {
            }
        }
        caseWorkerExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "test-case-worker");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * 计算指定用例的看门狗超时时限 (毫秒)：界面显式参数 > 用例固有等待估算 / 注解 timeoutSec / 全局配置
     */
    private long calculateWatchdogTimeoutMs(TestCaseMeta meta, Map<String, Object> params) {
        if (params != null && params.containsKey("watchdogTimeoutSec")) {
            try {
                long sec = Long.parseLong(String.valueOf(params.get("watchdogTimeoutSec")));
                if (sec > 0)
                    return sec * 1000L;
            } catch (Exception ignored) {
            }
        }
        if (meta != null && "PERF".equalsIgnoreCase(meta.getCategory())) {
            long testDurationMs = 600_000L;
            if (params != null && params.containsKey("testTimePerCase")) {
                try {
                    long parsed = Long.parseLong(String.valueOf(params.get("testTimePerCase")).trim());
                    if (parsed > 0) {
                        testDurationMs = parsed;
                    }
                } catch (Exception ignored) {
                }
            }
            // 压测场景缓冲 60 秒用于资源释放与统计收敛
            return Math.max(testDurationMs, 10_000L) + 60_000L;
        }
        long timeoutSec = tlqcnProperties.getWatchdogTimeoutSec();
        if (meta != null) {
            long estimated = estimateCaseMinTimeoutSec(meta.getCaseKey(), params);
            if (estimated > timeoutSec) {
                timeoutSec = estimated;
            }
            TestCaseDescriptor d = caseRegistry.get(meta.getCaseKey());
            if (d != null && d.getTimeoutSec() > timeoutSec) {
                timeoutSec = d.getTimeoutSec();
            }
        }
        return Math.max(timeoutSec, 10L) * 1000L;
    }

    /**
     * 依据用例参数估算其固有等待时长 + 60s 收敛缓冲（固定等待型的用例直接在 @TestCase.timeoutSec 声明）
     */
    private long estimateCaseMinTimeoutSec(String caseKey, Map<String, Object> params) {
        long buffer = 60L;
        switch (caseKey) {
            case "messageTtlTest":
                return buffer + getLongParam(params, "ttlSec", 10) * 3;
            case "delayMessageTest":
                return buffer + getLongParam(params, "delaySec", 5) * 3;
            case "scheduledMessageTest":
                return buffer + getLongParam(params, "scheduleDelaySec", 5) * 3;
            case "multiDelayConcurrentTest": {
                long maxDelay = 20;
                Object d = params != null ? params.get("delays") : null;
                if (d != null) {
                    for (String s : String.valueOf(d).split(",")) {
                        try {
                            maxDelay = Math.max(maxDelay, Long.parseLong(s.trim()));
                        } catch (Exception ignored) {
                        }
                    }
                }
                return buffer + maxDelay * 3;
            }
            case "consumerRetryTest":
                return buffer + getLongParam(params, "maxRetry", 3) * getLongParam(params, "nackDelaySec", 2) * 4;
            case "manualAckTest":
                return buffer + getLongParam(params, "nackDelaySec", 3) * 6;
            case "backpressureTest": {
                long durationMs = 60000;
                Object d = params != null ? params.get("testDurationMs") : null;
                if (d != null) {
                    try {
                        durationMs = Long.parseLong(String.valueOf(d));
                    } catch (Exception ignored) {
                    }
                }
                return buffer + durationMs / 1000;
            }
            case "messageOrderTest":
            case "syncSendTest":
            case "asyncSendTest":
            case "batchSendTest": {
                long msgNum = getLongParam(params, "msgNum", 100);
                return buffer + Math.min(600, msgNum / 10);
            }
            default:
                return 0L;
        }
    }

    private long getLongParam(Map<String, Object> params, String key, long defaultVal) {
        if (params == null || !params.containsKey(key)) {
            return defaultVal;
        }
        try {
            return Long.parseLong(String.valueOf(params.get(key)).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    /**
     * 内部执行单个用例的核心调度逻辑（具备看门狗超时熔断与专有日志捕获）
     */
    private void executeInternal(String caseKey, Map<String, Object> overrideParams, RunHandle runHandle) {
        if (runHandle.cancelled.get() || Thread.currentThread().isInterrupted()) {
            return;
        }
        TestCaseMeta meta = registeredCases.get(caseKey);
        if (meta == null) {
            log.error("========== [TestRunner] 未找到注册用例: {} ==========", caseKey);
            if (!runHandle.cancelled.get()) {
                testResultRegistry.recordFailure(caseKey, 0, "未注册的用例Key: " + caseKey, overrideParams);
            }
            return;
        }
        Map<String, Object> effectiveParams = buildEffectiveParams(meta, overrideParams);

        long watchdogTimeoutMs = calculateWatchdogTimeoutMs(meta, effectiveParams);
        if (runHandle.cancelled.get()) {
            return;
        }
        testResultRegistry.startRunning(caseKey, effectiveParams);
        CaseContext ctx = TestLogHelper.bind();
        long start = System.currentTimeMillis();

        try {
            log.info("========== [TestRunner] 开始调度用例: {} ({}) [看门狗时限: {}s] ==========",
                    meta.getName(), caseKey, watchdogTimeoutMs / 1000);

            // 提交至工作线程池并接受看门狗超时守护；判定结果通过绑定的 CaseContext 跨线程回传
            Future<?> workerFuture = caseWorkerExecutor.submit(() -> {
                dispatchCase(caseKey, effectiveParams);
            });

            try {
                workerFuture.get(watchdogTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException te) {
                workerFuture.cancel(true);
                long duration = System.currentTimeMillis() - start;
                String timeoutSummary = String.format("用例执行超时熔断: 耗时超过看门狗时限 %d 秒", watchdogTimeoutMs / 1000);
                log.error("========== [TestRunner] {} : {} ({}) ==========", timeoutSummary, meta.getName(), caseKey);
                if (!runHandle.cancelled.get()) {
                    testResultRegistry.recordFailure(caseKey, duration, timeoutSummary, effectiveParams);
                }
                recycleWorkerExecutor();
                return;
            } catch (InterruptedException ie) {
                workerFuture.cancel(true);
                Thread.currentThread().interrupt();
                if (runHandle.cancelled.get()) {
                    log.warn("========== [TestRunner] 用例已被手动中止: {} ({}) ==========", meta.getName(), caseKey);
                    return;
                }
                throw ie;
            } catch (ExecutionException ee) {
                Throwable cause = ee.getCause() != null ? ee.getCause() : ee;
                throw cause;
            }

            if (runHandle.cancelled.get()) {
                return;
            }
            long duration = System.currentTimeMillis() - start;
            finishCase(caseKey, meta, ctx, duration, effectiveParams);
        } catch (Throwable e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (runHandle.cancelled.get()) {
                log.warn("========== [TestRunner] 用例已被手动中止，跳过重复落账: {} ({}) ==========", meta.getName(), caseKey);
                return;
            }
            long duration = System.currentTimeMillis() - start;
            String errorMsg = e.getMessage() != null ? e.getMessage() : e.toString();
            String summary = ctx.summaryText();
            if (summary != null && !summary.isBlank() && !errorMsg.contains(summary)) {
                errorMsg = summary + " | 异常: " + errorMsg;
            }
            testResultRegistry.recordFailure(caseKey, duration, errorMsg, effectiveParams);
            log.error("========== [TestRunner] 用例执行异常: {} ({}) 耗时: {}ms ==========", meta.getName(), caseKey, duration,
                    e);
        } finally {
            TestLogHelper.unbind(ctx);
        }
    }

    /**
     * 合并用例默认参数与界面临时参数；空白字符串视为"未填写"，不覆盖默认值
     */
    private Map<String, Object> buildEffectiveParams(TestCaseMeta meta, Map<String, Object> overrideParams) {
        Map<String, Object> effectiveParams = new LinkedHashMap<>();
        if (meta.getParams() != null) {
            effectiveParams.putAll(meta.getParams());
        }
        if (overrideParams != null && !overrideParams.isEmpty()) {
            for (Map.Entry<String, Object> entry : overrideParams.entrySet()) {
                Object v = entry.getValue();
                if (v == null) {
                    continue;
                }
                if (v instanceof String && ((String) v).trim().isEmpty()) {
                    continue;
                }
                effectiveParams.put(entry.getKey(), v);
            }
        }
        return effectiveParams;
    }

    /**
     * 根据用例上下文聚合判定落账：
     * SKIPPED 优先；无任何判定按失败处理（防止桩用例/断言未执行被记为通过）；多判定取 AND
     */
    private void finishCase(String caseKey, TestCaseMeta meta, CaseContext ctx, long duration,
            Map<String, Object> params) {
        if (ctx.isSkipped()) {
            testResultRegistry.recordSkipped(caseKey, duration, ctx.getSkipReason(), params);
            log.warn("========== [TestRunner] 用例跳过: {} ({}) 耗时: {}ms 原因: {} ==========",
                    meta.getName(), caseKey, duration, ctx.getSkipReason());
            return;
        }
        Boolean pass = ctx.allPass();
        String summary = ctx.summaryText();
        String detail = ctx.detailText();
        if (detail != null) {
            summary = (summary != null ? summary : "") + " | 关键数据: " + detail;
        }
        if (pass == null) {
            String msg = "用例执行完成但未产出任何判定（疑似桩用例或断言未执行），按失败处理";
            testResultRegistry.recordFailure(caseKey, duration, msg, params);
            log.warn("========== [TestRunner] 用例判定未通过: {} ({}) 耗时: {}ms 结论: {} ==========",
                    meta.getName(), caseKey, duration, msg);
            return;
        }
        if (!pass) {
            testResultRegistry.recordFailure(caseKey, duration, summary, params);
            log.warn("========== [TestRunner] 用例判定未通过: {} ({}) 耗时: {}ms 结论: {} ==========",
                    meta.getName(), caseKey, duration, summary);
        } else {
            testResultRegistry.recordSuccess(caseKey, duration, summary, params);
            log.info("========== [TestRunner] 用例执行完成: {} ({}) 耗时: {}ms 结论: {} ==========",
                    meta.getName(), caseKey, duration, summary);
        }
    }

    /**
     * 通过注解注册表反射调用用例方法；未注册的 key 直接抛错，避免静默跳过
     */
    private void dispatchCase(String caseKey, Map<String, Object> params) {
        TestCaseDescriptor d = caseRegistry.get(caseKey);
        if (d == null) {
            throw new UnsupportedOperationException("未注册的用例: " + caseKey);
        }
        try {
            d.invoke(params);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new IllegalStateException("用例执行异常: " + t.getMessage(), t);
        }
    }

    /**
     * 刷新所有注册用例的默认参数与启用开关（根据当前生效的 TlqcnProperties）
     */
    public void refreshAllCaseParams() {
        caseRegistry.refreshAll();
    }

    /**
     * 根据当前的 TlqcnProperties 刷新用例 enabled 开关
     */
    public void refreshCaseEnabledStatus() {
        for (TestCaseDescriptor d : caseRegistry.getAll().values()) {
            d.getMeta().setEnabled(d.readEnabled(tlqcnProperties));
        }
    }

    /**
     * 容器销毁或服务卸载时优雅关闭调度线程池与用例看门狗工作线程
     */
    @PreDestroy
    public void destroy() {
        synchronized (runLock) {
            if (currentRunToken != null) {
                currentRunToken.cancelled.set(true);
            }
            if (caseWorkerExecutor != null) {
                try {
                    caseWorkerExecutor.shutdownNow();
                } catch (Exception ignored) {
                }
            }
            if (executorService != null) {
                try {
                    executorService.shutdownNow();
                } catch (Exception ignored) {
                }
            }
            log.info("[TestRunner] 调度引擎与工作线程池已安全释放");
        }
    }
}
