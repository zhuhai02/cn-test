package com.tongtech.cntest.runner;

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
 * 防止新增用例时漏配开关或写错键名导致"开关永远 false / 默认参数永远为空"的隐性漂移。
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
        List<String> problems = new ArrayList<>();
        int withSwitch = 0;
        for (TestCaseDescriptor d : registry.getAll().values()) {
            TestCase ann = d.getAnnotation();
            if (!keys.add(ann.key())) {
                problems.add("重复 key: " + ann.key());
            }
            if (ann.name().isBlank() || !CaseCategory.moduleConfigPath(ann.category()).startsWith("tlqcn.")) {
                problems.add(ann.key() + ": name 为空或 category 非法: " + ann.category());
            }
            if (d.getSwitchPath() != null) {
                withSwitch++;
                if (!environment.containsProperty(d.getSwitchPath())) {
                    problems.add(ann.key() + ": 开关键在 application.yml 中不存在: " + d.getSwitchPath());
                }
            }
            for (Param p : ann.params()) {
                if (!p.cfg().isBlank() && !environment.containsProperty(p.cfg())) {
                    problems.add(ann.key() + "." + p.key() + ": 参数配置路径不存在: " + p.cfg());
                }
            }
        }
        assertTrue(problems.isEmpty(), () -> "用例注册不一致:\n" + String.join("\n", problems));
        assertTrue(registry.size() >= 48, "应至少注册 48 个用例，实际 " + registry.size());
        assertTrue(withSwitch >= 47, "几乎所有用例都应有独立开关，实际 " + withSwitch);
    }
}
