package com.tongtech.cntest.start;

import com.tongtech.cntest.runner.TestRunnerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * 应用就绪后的启动自跑入口。
 * <p>
 * 统一委托给 {@link TestRunnerService#runStartupCases()}，不再直接调用各 Service 的 startTest()，
 * 以保证启动自跑与控制台触发走同一条调度链路（结果登记、看门狗熔断、看板展示一致）。
 * </p>
 */
@Slf4j
@Component
public class FunctionTestStarter {

    private final TestRunnerService testRunnerService;

    @Autowired
    public FunctionTestStarter(TestRunnerService testRunnerService) {
        this.testRunnerService = testRunnerService;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        try {
            CompletableFuture<Void> future = testRunnerService.runStartupCases();
            future.whenComplete((v, err) -> {
                if (err != null) {
                    log.error("[启动自跑] 调度失败: {}", err.getMessage());
                } else {
                    log.info("[启动自跑] 全部用例执行完毕");
                }
            });
        } catch (Exception e) {
            log.error("[启动自跑] 触发异常", e);
        }
    }
}
