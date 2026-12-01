package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.service.api.*;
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
 * 用例元数据统一来源于 {@link TestCaseRegistry}（@TestCase 注解扫描）；本类只负责调度、看门狗、参数临时覆盖与结果落账。
 * 各协议 *TestService 仅用于参数覆盖后的 refreshParams 回灌；原生功能与压测用例已改为 CaseParams 显式传参
 * （见 FunctionTestSupport#prepare / PerfTestSupport#preparePerf）。
 * </p>
 */
@Slf4j
@Service
public class TestRunnerService {

    private final RotTestService rotTestService;
    private final AotTestService aotTestService;
    private final KotTestService kotTestService;
    private final MotTestService motTestService;
    private final JmsTestService jmsTestService;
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
    /** 当前调度令牌：用于收尾时判断是否仍是当前调度 */
    private volatile Object currentRunToken = null;

    @Autowired
    public TestRunnerService(RotTestService rotTestService,
            AotTestService aotTestService,
            KotTestService kotTestService,
            MotTestService motTestService,
            JmsTestService jmsTestService,
            TlqcnProperties tlqcnProperties,
            TestCaseRegistry caseRegistry,
            TestResultRegistry testResultRegistry) {
        this.rotTestService = rotTestService;
        this.aotTestService = aotTestService;
        this.kotTestService = kotTestService;
        this.motTestService = motTestService;
        this.jmsTestService = jmsTestService;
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
        if (!isRunning.compareAndSet(false, true)) {
            future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
            return future;
        }

        currentRunningCaseKey = caseKey;
        stopRequested = false;
        final Object runToken = new Object();
        currentRunToken = runToken;
        testResultRegistry.startRun(TestRun.TRIGGER_MANUAL, Collections.singletonList(caseKey),
                EnvironmentUtil.capture(tlqcnProperties));
        currentTask = executorService.submit(() -> {
            try {
                executeInternal(caseKey, overrideParams);
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            } finally {
                finishRun(runToken);
            }
        });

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
        List<String> validKeys = new ArrayList<>();
        if (caseKeys != null) {
            for (String k : caseKeys) {
                if (registeredCases.containsKey(k)) {
                    validKeys.add(k);
                }
            }
        }
        if (validKeys.isEmpty()) {
            future.completeExceptionally(new IllegalArgumentException("用例列表为空或全部未注册"));
            return future;
        }
        if (!isRunning.compareAndSet(false, true)) {
            future.completeExceptionally(new IllegalStateException("已有测试正在执行中 (" + currentRunningCaseKey + ")，请稍候"));
            return future;
        }

        stopRequested = false;
        final Object runToken = new Object();
        currentRunToken = runToken;
        testResultRegistry.startRun(trigger != null ? trigger : TestRun.TRIGGER_BATCH, validKeys,
                EnvironmentUtil.capture(tlqcnProperties));
        currentTask = executorService.submit(() -> {
            try {
                for (String caseKey : caseKeys) {
                    if (Thread.currentThread().isInterrupted()) {
                        break;
                    }
                    if (registeredCases.containsKey(caseKey)) {
                        currentRunningCaseKey = caseKey;
                        Map<String, Object> override = (caseOverrides != null) ? caseOverrides.get(caseKey) : null;
                        executeInternal(caseKey, override);
                    }
                }
                future.complete(null);
            } catch (Throwable t) {
                future.completeExceptionally(t);
            } finally {
                finishRun(runToken);
            }
        });

        return future;
    }

    /**
     * 一次调度收尾：仅当本次调度仍是当前调度时才清理状态，避免被 stop 后新启动的调度被旧线程误清理
     */
    private void finishRun(Object runToken) {
        if (currentRunToken == runToken) {
            testResultRegistry.finishRun(stopRequested ? TestRun.STATUS_STOPPED : TestRun.STATUS_FINISHED);
            isRunning.set(false);
            currentRunningCaseKey = null;
            currentTask = null;
            currentRunToken = null;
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
    public synchronized boolean stopCurrentTest() {
        if (currentTask != null && !currentTask.isDone()) {
            stopRequested = true;
            currentTask.cancel(true);
            recycleWorkerExecutor();
            if (currentRunningCaseKey != null) {
                testResultRegistry.recordFailure(currentRunningCaseKey, 0, "用户手动终止执行", null);
            }
            try {
                executorService.shutdownNow();
            } catch (Exception ignored) {
            }
            this.executorService = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "test-runner-dispatcher");
                t.setDaemon(true);
                return t;
            });
            isRunning.set(false);
            currentRunningCaseKey = null;
            currentTask = null;
            TestLogHelper.unbind();
            return true;
        }
        return false;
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
                    testDurationMs = Long.parseLong(String.valueOf(params.get("testTimePerCase")));
                } catch (Exception ignored) {
                }
            }
            // 压测场景缓冲 60 秒用于资源释放与统计收敛
            return testDurationMs + 60_000L;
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
    private void executeInternal(String caseKey, Map<String, Object> overrideParams) {
        TestCaseMeta meta = registeredCases.get(caseKey);
        if (meta == null) {
            log.error("========== [TestRunner] 未找到注册用例: {} ==========", caseKey);
            testResultRegistry.recordFailure(caseKey, 0, "未注册的用例Key: " + caseKey, overrideParams);
            return;
        }
        Map<String, Object> effectiveParams = buildEffectiveParams(meta, overrideParams);
        Runnable restoreAction = applyOverrideParams(caseKey, effectiveParams);

        long watchdogTimeoutMs = calculateWatchdogTimeoutMs(meta, effectiveParams);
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
                testResultRegistry.recordFailure(caseKey, duration, timeoutSummary, effectiveParams);
                recycleWorkerExecutor();
                return;
            } catch (ExecutionException ee) {
                Throwable cause = ee.getCause() != null ? ee.getCause() : ee;
                throw cause;
            }

            long duration = System.currentTimeMillis() - start;
            finishCase(caseKey, meta, ctx, duration, effectiveParams);
        } catch (Throwable e) {
            long duration = System.currentTimeMillis() - start;
            String errorMsg;
            if (stopRequested || e instanceof InterruptedException) {
                errorMsg = "用户手动终止执行";
            } else {
                errorMsg = e.getMessage() != null ? e.getMessage() : e.toString();
            }
            String summary = ctx.summaryText();
            if (summary != null && !summary.isBlank() && !errorMsg.contains(summary)) {
                errorMsg = summary + " | 异常: " + errorMsg;
            }
            testResultRegistry.recordFailure(caseKey, duration, errorMsg, effectiveParams);
            log.error("========== [TestRunner] 用例执行异常: {} ({}) 耗时: {}ms ==========", meta.getName(), caseKey, duration,
                    e);
        } finally {
            TestLogHelper.unbind(ctx);
            if (restoreAction != null) {
                try {
                    restoreAction.run();
                } catch (Exception e) {
                    log.warn("[TestRunner] 恢复用例临时参数失败: {}", e.getMessage());
                }
            }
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
     * 将临时参数应用到运行时对象并通知对应协议 Service 重新加载
     *
     * @return 恢复动作（执行完用例后还原全局配置），无需恢复时返回 null
     */
    private Runnable applyOverrideParams(String caseKey, Map<String, Object> overrideParams) {
        if (overrideParams == null || overrideParams.isEmpty()) {
            return null;
        }
        List<Runnable> restores = new ArrayList<>();

        if (caseKey.startsWith("rot")) {
            TlqcnProperties.RotTestConfig rot = tlqcnProperties.getRotTestConfig();
            if (rot != null) {
                if (overrideParams.containsKey("topic")) {
                    String prev = rot.getTopic();
                    rot.setTopic(String.valueOf(overrideParams.get("topic")));
                    restores.add(() -> rot.setTopic(prev));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        int prev = rot.getMsgNum();
                        rot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                        restores.add(() -> rot.setMsgNum(prev));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("url")) {
                    String prev = rot.getUrl();
                    rot.setUrl(String.valueOf(overrideParams.get("url")));
                    restores.add(() -> rot.setUrl(prev));
                }
                if (overrideParams.containsKey("tag")) {
                    String prev = rot.getTag();
                    rot.setTag(String.valueOf(overrideParams.get("tag")));
                    restores.add(() -> rot.setTag(prev));
                }
                if (overrideParams.containsKey("consumerGroup")) {
                    String prev = rot.getConsumerGroup();
                    rot.setConsumerGroup(String.valueOf(overrideParams.get("consumerGroup")));
                    restores.add(() -> rot.setConsumerGroup(prev));
                }
                if (overrideParams.containsKey("producerGroup")) {
                    String prev = rot.getProducerGroup();
                    rot.setProducerGroup(String.valueOf(overrideParams.get("producerGroup")));
                    restores.add(() -> rot.setProducerGroup(prev));
                }
            }
            rotTestService.refreshParams();
        } else if (caseKey.startsWith("kot")) {
            TlqcnProperties.KotTestConfig kot = tlqcnProperties.getKotTestConfig();
            if (kot != null) {
                if (overrideParams.containsKey("topic")) {
                    String prev = kot.getTopic();
                    kot.setTopic(String.valueOf(overrideParams.get("topic")));
                    restores.add(() -> kot.setTopic(prev));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        int prev = kot.getMsgNum();
                        kot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                        restores.add(() -> kot.setMsgNum(prev));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("url")) {
                    String prev = kot.getUrl();
                    kot.setUrl(String.valueOf(overrideParams.get("url")));
                    restores.add(() -> kot.setUrl(prev));
                }
            }
            kotTestService.refreshParams();
        } else if (caseKey.startsWith("mot")) {
            TlqcnProperties.MotTestConfig mot = tlqcnProperties.getMotTestConfig();
            if (mot != null) {
                if (overrideParams.containsKey("topic")) {
                    String prev = mot.getTopic();
                    mot.setTopic(String.valueOf(overrideParams.get("topic")));
                    restores.add(() -> mot.setTopic(prev));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        int prev = mot.getMsgNum();
                        mot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                        restores.add(() -> mot.setMsgNum(prev));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("url")) {
                    String prev = mot.getUrl();
                    mot.setUrl(String.valueOf(overrideParams.get("url")));
                    restores.add(() -> mot.setUrl(prev));
                }
                if (overrideParams.containsKey("qos")) {
                    try {
                        int prev = mot.getQos();
                        mot.setQos(Integer.parseInt(String.valueOf(overrideParams.get("qos"))));
                        restores.add(() -> mot.setQos(prev));
                    } catch (Exception ignored) {
                    }
                }
            }
            motTestService.refreshParams();
        } else if (caseKey.startsWith("aot")) {
            TlqcnProperties.AotTestConfig aot = tlqcnProperties.getAotTestConfig();
            if (aot != null) {
                if (overrideParams.containsKey("topic")) {
                    String prev = aot.getTopic();
                    aot.setTopic(String.valueOf(overrideParams.get("topic")));
                    restores.add(() -> aot.setTopic(prev));
                }
                if (overrideParams.containsKey("virtualHost")) {
                    String prev = aot.getVirtualHost();
                    aot.setVirtualHost(String.valueOf(overrideParams.get("virtualHost")));
                    restores.add(() -> aot.setVirtualHost(prev));
                }
                if (overrideParams.containsKey("username")) {
                    String prev = aot.getUsername();
                    aot.setUsername(String.valueOf(overrideParams.get("username")));
                    restores.add(() -> aot.setUsername(prev));
                }
                if (overrideParams.containsKey("password")) {
                    String prev = aot.getPassword();
                    aot.setPassword(String.valueOf(overrideParams.get("password")));
                    restores.add(() -> aot.setPassword(prev));
                }
                if (overrideParams.containsKey("exchange")) {
                    String prev = aot.getExchangeName();
                    aot.setExchangeName(String.valueOf(overrideParams.get("exchange")));
                    restores.add(() -> aot.setExchangeName(prev));
                }
                if (overrideParams.containsKey("queue")) {
                    String prev = aot.getQueueName();
                    aot.setQueueName(String.valueOf(overrideParams.get("queue")));
                    restores.add(() -> aot.setQueueName(prev));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        int prev = aot.getMsgNum();
                        aot.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                        restores.add(() -> aot.setMsgNum(prev));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("url")) {
                    String prev = aot.getUrl();
                    aot.setUrl(String.valueOf(overrideParams.get("url")));
                    restores.add(() -> aot.setUrl(prev));
                }
                if (overrideParams.containsKey("routingKeys")) {
                    String prev = aot.getRoutingKeys();
                    aot.setRoutingKeys(String.valueOf(overrideParams.get("routingKeys")));
                    restores.add(() -> aot.setRoutingKeys(prev));
                } else if (overrideParams.containsKey("routingKey")) {
                    String prev = aot.getRoutingKeys();
                    aot.setRoutingKeys(String.valueOf(overrideParams.get("routingKey")));
                    restores.add(() -> aot.setRoutingKeys(prev));
                }
            }
            aotTestService.refreshParams();
        } else if (caseKey.startsWith("jms")) {
            TlqcnProperties.JmsTestConfig jms = tlqcnProperties.getJmsTestConfig();
            if (jms != null) {
                if (overrideParams.containsKey("topic")) {
                    String prev = jms.getTopic();
                    jms.setTopic(String.valueOf(overrideParams.get("topic")));
                    restores.add(() -> jms.setTopic(prev));
                }
                if (overrideParams.containsKey("msgNum")) {
                    try {
                        int prev = jms.getMsgNum();
                        jms.setMsgNum(Integer.parseInt(String.valueOf(overrideParams.get("msgNum"))));
                        restores.add(() -> jms.setMsgNum(prev));
                    } catch (Exception ignored) {
                    }
                }
                if (overrideParams.containsKey("brokerServiceUrl")) {
                    String prev = jms.getBrokerServiceUrl();
                    jms.setBrokerServiceUrl(String.valueOf(overrideParams.get("brokerServiceUrl")));
                    restores.add(() -> jms.setBrokerServiceUrl(prev));
                }
                if (overrideParams.containsKey("webServiceUrl")) {
                    String prev = jms.getWebServiceUrl();
                    jms.setWebServiceUrl(String.valueOf(overrideParams.get("webServiceUrl")));
                    restores.add(() -> jms.setWebServiceUrl(prev));
                }
            }
            jmsTestService.refreshParams();
        }
        // 原生功能（FUNCTION）与压测（PERF）用例通过 CaseParams 显式接收生效参数
        // （FunctionTestSupport#prepare / PerfTestSupport#preparePerf），不修改共享配置，无需恢复
        if (restores.isEmpty()) {
            return null;
        }
        // 逆序恢复，保证多次覆盖同一字段时能回到最初值
        return () -> {
            for (int i = restores.size() - 1; i >= 0; i--) {
                restores.get(i).run();
            }
            try {
                switch (moduleOf(caseKey)) {
                    case "rot" -> rotTestService.refreshParams();
                    case "kot" -> kotTestService.refreshParams();
                    case "mot" -> motTestService.refreshParams();
                    case "aot" -> aotTestService.refreshParams();
                    case "jms" -> jmsTestService.refreshParams();
                    default -> { }
                }
            } catch (Exception ignored) {
            }
        };
    }

    /** 用例所属模块（分类小写），用于参数应用后刷新对应服务的运行参数 */
    private String moduleOf(String caseKey) {
        TestCaseMeta meta = registeredCases.get(caseKey);
        return meta != null ? meta.getCategory().toLowerCase(Locale.ROOT) : "function";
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
    public synchronized void destroy() {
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
