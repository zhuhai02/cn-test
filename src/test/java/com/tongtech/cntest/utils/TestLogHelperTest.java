package com.tongtech.cntest.utils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import java.util.LinkedHashMap;
import java.util.Map;

public class TestLogHelperTest {

    private static final Logger log = LoggerFactory.getLogger("FUNCTION_TEST_LOGGER");
    private static final Marker FUNCTION_TEST = MarkerFactory.getMarker("FUNCTION_TEST");

    @Test
    public void testSummaryLifecycle() {
        TestLogHelper.recordSummary("测试结论: 发送10条，成功10条");
        String summary = TestLogHelper.getAndClearSummary();
        Assertions.assertEquals("测试结论: 发送10条，成功10条", summary);

        String emptySummary = TestLogHelper.getAndClearSummary();
        Assertions.assertNull(emptySummary);
    }

    @Test
    public void testLogFormatting() {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", "test_topic");
        params.put("msgNum", 100);

        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.1", "同步发送测试", "syncSendTest", params);
        TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "准备Topic与初始化消费者");

        for (int i = 1; i <= 100; i++) {
            TestLogHelper.logProgress(log, FUNCTION_TEST, "同步发送", i, 100, "msg-" + i);
        }

        TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "核验消费端全量接收");
        TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.1", "同步发送测试", true,
                "发送成功 100/100, 消费接收 100/100", "耗时 120ms");
        TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.1", "同步发送测试", true, 120);

        String summary = TestLogHelper.getAndClearSummary();
        Assertions.assertNotNull(summary);
        Assertions.assertTrue(summary.contains("发送成功 100/100"));
    }
}

