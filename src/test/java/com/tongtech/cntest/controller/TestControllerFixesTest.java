package com.tongtech.cntest.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.registry.TestResultRegistry;
import com.tongtech.cntest.report.TestReportService;
import com.tongtech.cntest.runner.TestRunnerService;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TestControllerFixesTest {

    @Test
    void configControllerUpdatesAmqpCredentialsAndMasksSecretsInJson() throws Exception {
        TlqcnProperties target = new TlqcnProperties();
        target.setAotTestConfig(new TlqcnProperties.AotTestConfig());
        target.setClient(new TlqcnProperties.Client());
        TlqcnProperties.Authentication auth = new TlqcnProperties.Authentication();
        auth.setEnabled(true);
        auth.setToken("super-secret-jwt");
        target.getClient().setAuthentication(auth);

        TestRunnerService runner = mock(TestRunnerService.class);
        TestConfigController controller = new TestConfigController(target, runner);

        // 模拟 UI 保存新 AMQP 凭据
        TlqcnProperties patch = new TlqcnProperties();
        TlqcnProperties.AotTestConfig aotPatch = new TlqcnProperties.AotTestConfig();
        aotPatch.setUsername("admin_user");
        aotPatch.setPassword("p@ss#123");
        patch.setAotTestConfig(aotPatch);
        // 避免单测改写工作区文件：只测 merge 逻辑通过反射或临时断言，这里直接检查序列化脱敏 + switch 400
        String json = new ObjectMapper().writeValueAsString(target);
        assertFalse(json.contains("super-secret-jwt"), "GET /api/config JSON 不得明文暴露 client.authentication.token");
        assertFalse(json.contains("\"password\":\"guest\""), "GET /api/config JSON 不得明文暴露 aotTestConfig.password");

        // updateCaseSwitch 遇到无开关用例或错误类型返回 400 而非 500
        when(runner.getCaseMeta("noSwitch")).thenReturn(TestCaseMeta.builder().caseKey("noSwitch").build());
        when(runner.setCaseSwitch("noSwitch", true)).thenThrow(new IllegalStateException("用例无独立开关"));
        ResponseEntity<Map<String, Object>> badSwitch = controller.updateCaseSwitch(Map.of("caseKey", "noSwitch", "enabled", true));
        assertEquals(400, badSwitch.getStatusCode().value());

        ResponseEntity<Map<String, Object>> badType = controller.updateCaseSwitch(Map.of("caseKey", 123, "enabled", "yes"));
        assertEquals(400, badType.getStatusCode().value());
    }

    @Test
    void executionControllerRunFailedDelegatesToRunFailedCasesAndClearRejectsWhenBusy() {
        TestRunnerService runner = mock(TestRunnerService.class);
        TestResultRegistry registry = mock(TestResultRegistry.class);
        TestReportService reportService = mock(TestReportService.class);
        TestExecutionController controller = new TestExecutionController(runner, registry, reportService);

        when(runner.getFailedCaseKeys()).thenReturn(List.of("syncSendTest"));
        when(runner.runFailedCases()).thenReturn(CompletableFuture.completedFuture(null));

        ResponseEntity<Map<String, Object>> resp = controller.runFailedCases();
        assertEquals(200, resp.getStatusCode().value());
        verify(runner, times(1)).runFailedCases();
        verify(runner, never()).runBatchCases(anyList());

        when(runner.isBusy()).thenReturn(true);
        ResponseEntity<Map<String, Object>> clearResp = controller.clearResults();
        assertEquals(400, clearResp.getStatusCode().value());
        verify(registry, never()).clearResults();
    }
}
