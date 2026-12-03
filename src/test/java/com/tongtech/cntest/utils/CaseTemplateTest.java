package com.tongtech.cntest.utils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CaseTemplate：正常判定落账、异常兜底，以及"用例被熔断后迟到判定不得写入下一个用例上下文"。
 */
class CaseTemplateTest {

    private static final Logger LOG = LoggerFactory.getLogger("TEST_LOGGER");
    private static final Marker MARKER = MarkerFactory.getMarker("TEST");

    @AfterEach
    void cleanup() {
        TestLogHelper.unbind();
    }

    @Test
    void verdictIsRecordedIntoBoundContext() {
        CaseContext ctx = TestLogHelper.bind();
        CaseTemplate.run(LOG, MARKER, "T-1", "模板用例", "m", Map.of("k", "v"), scope -> scope.pass("通过", "d=1"));
        assertEquals(Boolean.TRUE, ctx.allPass());
        assertTrue(ctx.summaryText().contains("通过"));
    }

    @Test
    void exceptionBecomesFailVerdict() {
        CaseContext ctx = TestLogHelper.bind();
        CaseTemplate.run(LOG, MARKER, "T-2", "模板用例-异常", "m", Map.of(), scope -> {
            throw new IllegalStateException("boom");
        });
        assertEquals(Boolean.FALSE, ctx.allPass());
        assertTrue(ctx.summaryText().contains("执行异常"));
        assertTrue(ctx.summaryText().contains("boom"));
    }

    @Test
    void nullVerdictIsTreatedAsFail() {
        CaseContext ctx = TestLogHelper.bind();
        CaseTemplate.run(LOG, MARKER, "T-3", "模板用例-空判定", "m", Map.of(), scope -> null);
        assertEquals(Boolean.FALSE, ctx.allPass());
        assertTrue(ctx.summaryText().contains("未返回判定"));
    }

    @Test
    void skipVerdictIsRecordedAsSkippedNotPass() {
        CaseContext ctx = TestLogHelper.bind();
        CaseTemplate.run(LOG, MARKER, "T-5", "模板用例-桩跳过", "m", Map.of(), scope -> scope.skip("桩实现"));
        assertTrue(ctx.isSkipped());
        assertNotEquals(Boolean.TRUE, ctx.allPass(), "skipped case must not be counted as pass");
        assertTrue(ctx.summaryText() != null && ctx.summaryText().contains("桩实现"));
    }

    @Test
    void lateVerdictAfterContextSwitchIsIgnored() {
        CaseContext first = TestLogHelper.bind();
        // 模拟看门狗熔断：用例体执行期间调度器已切换到下一个用例的上下文
        CaseTemplate.run(LOG, MARKER, "T-4", "模板用例-迟到判定", "m", Map.of(), scope -> {
            TestLogHelper.bind();
            return scope.pass("迟到", null);
        });
        CaseContext second = TestLogHelper.boundContext();
        assertEquals(null, first.allPass(), "first ctx should not receive any verdict");
        assertFalse(second.summaryText() != null && second.summaryText().contains("迟到"),
                "late verdict must not leak into the next case's context");
    }
}
