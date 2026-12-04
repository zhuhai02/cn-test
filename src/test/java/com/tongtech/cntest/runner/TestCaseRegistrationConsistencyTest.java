package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 注册一致性：所有 @TestCase 的开关键与参数配置路径都必须在 application.yml 中真实存在，
 * 且能解析到 {@link TlqcnProperties} 的实际字段，
 * 防止新增用例时漏配开关、漏加 Java 字段或写错键名导致"开关永远 false / 默认参数永远为空"的隐性漂移。
 */
@SpringBootTest
public class TestCaseRegistrationConsistencyTest {

    @Autowired
    private TestCaseRegistry registry;

    @Autowired
    private Environment environment;

    @Test
    public void testAllSwitchAndParamConfigPathsExist() {
        Set<String> keys = new HashSet<>();
        Set<String> orderKeys = new HashSet<>();
        List<String> problems = new ArrayList<>();
        int withSwitch = 0;
        for (TestCaseDescriptor d : registry.getAll().values()) {
            TestCase ann = d.getAnnotation();
            if (!keys.add(ann.key())) {
                problems.add("重复 key: " + ann.key());
            }
            // 展示顺序：同分类内显式设置的 order 不得重复，否则先后顺序会静默退化为 key 字母序
            if (ann.order() != Integer.MAX_VALUE && !orderKeys.add(ann.category() + "#" + ann.order())) {
                problems.add(ann.key() + ": 同分类内 order 重复: " + ann.order());
            }
            if (ann.name().isBlank() || !CaseCategory.moduleConfigPath(ann.category()).startsWith("tlqcn.")) {
                problems.add(ann.key() + ": name 为空或 category 非法: " + ann.category());
            }
            if (d.getSwitchPath() != null) {
                withSwitch++;
                if (!environment.containsProperty(d.getSwitchPath())) {
                    problems.add(ann.key() + ": 开关键在 application.yml 中不存在: " + d.getSwitchPath());
                }
                // 开关按字段反射读写：只有 yml 键而没有 Java 字段时开关恒为 false，界面切换开关还会抛异常
                if (!TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class, d.getSwitchPath())) {
                    problems.add(ann.key() + ": 开关键没有对应的 Java 配置字段: " + d.getSwitchPath());
                }
            }
            for (Param p : ann.params()) {
                if (p.cfg().isBlank()) {
                    continue;
                }
                if (!environment.containsProperty(p.cfg())) {
                    problems.add(ann.key() + "." + p.key() + ": 参数配置路径在 application.yml 中不存在: " + p.cfg());
                }
                // 参数默认值同样按字段反射读取：缺字段时读取结果恒为 null，会静默回落到 fallback / value
                if (!TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class, p.cfg())) {
                    problems.add(ann.key() + "." + p.key() + ": 参数配置路径没有对应的 Java 配置字段: " + p.cfg());
                }
            }
        }
        assertTrue(problems.isEmpty(), () -> "用例注册不一致:\n" + String.join("\n", problems));
        assertTrue(registry.size() >= 48, "应至少注册 48 个用例，实际 " + registry.size());
        assertTrue(withSwitch >= 47, "几乎所有用例都应有独立开关，实际 " + withSwitch);
    }

    /** 字段存在性校验本身的行为：真实路径为 true，键名拼错或中间配置段不存在为 false */
    @Test
    public void testConfigPathFieldExistsDetection() {
        assertTrue(TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class,
                "tlqcn.function-test-config.enabled-sync-send-test"));
        assertTrue(TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class,
                "tlqcn.jms-test-config.enabled-jms1-p2p-test"));
        assertFalse(TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class,
                "tlqcn.function-test-config.enabled-not-exist-test"), "末级字段不存在应返回 false");
        assertFalse(TestCaseDescriptor.ConfigPath.fieldExists(TlqcnProperties.class,
                "tlqcn.not-exist-config.enabled-sync-send-test"), "中间配置段不存在应返回 false");
    }

    /** 展示顺序：同分类内按 order 升序，order 相同（含未设置）时按 key 字母序 */
    @Test
    public void testRegistryOrderFollowsOrderThenKey() {
        String category = null;
        int prevOrder = Integer.MIN_VALUE;
        String prevKey = null;
        for (TestCaseDescriptor d : registry.getAll().values()) {
            TestCase ann = d.getAnnotation();
            if (!ann.category().equals(category)) {
                category = ann.category();
                prevOrder = Integer.MIN_VALUE;
                prevKey = null;
            }
            int order = ann.order();
            if (order < prevOrder) {
                fail(ann.key() + ": 分类 " + category + " 内 order 逆序 (" + prevOrder + " -> " + order + ")");
            }
            if (order == prevOrder && prevKey != null && prevKey.compareTo(ann.key()) > 0) {
                fail(ann.key() + ": order 相同时应按 key 字母序，实际 " + prevKey + " 排在 " + ann.key() + " 之前");
            }
            prevOrder = order;
            prevKey = ann.key();
        }
    }

    /**
     * FUNCTION 页签的排列 = 功能覆盖检查清单（20 项）的顺序：同步/异步发送、广播/集群消费、压缩、回溯、重试、过滤、
     * TTL、死信、顺序、延时、定时、优先级、断线重连、国密；未映射到清单的用例排在这 18 个之后。
     */
    @Test
    public void testFunctionTabFollowsFeatureChecklistOrder() {
        List<String> expectedHead = List.of(
                "syncSendTest", "asyncSendTest", "broadcastConsumeTest", "subscribeTypeTest",
                "messageCompressionTest", "messageSeekTest", "consumerRetryTest", "messageFilterTest",
                "messageTtlTest", "deadLetterQueueTest", "messageOrderTest", "partitionOrderTest",
                "delayMessageTest", "scheduledMessageTest", "messagePriorityTest", "failoverTest",
                "gmMessageTest", "gmTlsTest");
        List<String> actual = new ArrayList<>();
        for (TestCaseDescriptor d : registry.getAll().values()) {
            if (CaseCategory.FUNCTION.equals(d.getAnnotation().category())) {
                actual.add(d.getCaseKey());
            }
        }
        assertEquals(expectedHead, actual.subList(0, expectedHead.size()),
                "FUNCTION 页签前 18 个用例应与功能覆盖检查清单顺序一致");
    }
}
