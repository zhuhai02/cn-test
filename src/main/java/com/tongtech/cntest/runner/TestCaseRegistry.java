package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.TestCase;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.stereotype.Component;
import org.springframework.util.ClassUtils;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 用例注册表：启动时扫描所有 Spring Bean 中带 {@link TestCase} 注解的方法并构建描述符。
 * <p>
 * 调度器、配置控制器、报告服务统一从此处获取用例元数据、调用器、开关与默认参数。
 * </p>
 */
@Slf4j
@Component
public class TestCaseRegistry {

    private static final List<String> CATEGORY_ORDER = List.of(CaseCategory.FUNCTION, CaseCategory.ROT,
            CaseCategory.AOT, CaseCategory.KOT, CaseCategory.MOT, CaseCategory.JMS, CaseCategory.PERF);

    private final ApplicationContext applicationContext;
    private final TlqcnProperties tlqcnProperties;
    private final Map<String, TestCaseDescriptor> descriptors = new LinkedHashMap<>();
    private volatile boolean scanned;

    @Autowired
    public TestCaseRegistry(ApplicationContext applicationContext, TlqcnProperties tlqcnProperties) {
        this.applicationContext = applicationContext;
        this.tlqcnProperties = tlqcnProperties;
    }

    /**
     * 确保已完成扫描（幂等）。延迟到首次访问而非 @PostConstruct，避免在容器初始化早期强制实例化全部 Bean。
     */
    public synchronized void ensureScanned() {
        if (scanned) {
            return;
        }
        scan();
        scanned = true;
    }

    private void scan() {
        List<TestCaseDescriptor> found = new ArrayList<>();
        java.util.Set<String> seenKeys = new java.util.HashSet<>();
        for (String name : applicationContext.getBeanDefinitionNames()) {
            Class<?> type = applicationContext.getType(name);
            if (type == null) {
                continue;
            }
            Class<?> userClass = ClassUtils.getUserClass(type);
            for (Method m : ReflectionUtils.getUniqueDeclaredMethods(userClass)) {
                TestCase ann = AnnotatedElementUtils.findMergedAnnotation(m, TestCase.class);
                if (ann == null) {
                    continue;
                }
                validate(m, ann);
                Method provider = null;
                if (!ann.paramsProvider().isBlank()) {
                    provider = ReflectionUtils.findMethod(userClass, ann.paramsProvider());
                    if (provider == null) {
                        throw new IllegalStateException("@TestCase.paramsProvider 指向的方法不存在: "
                                + userClass.getName() + "#" + ann.paramsProvider());
                    }
                    ReflectionUtils.makeAccessible(provider);
                }
                Supplier<Object> beanSupplier = () -> applicationContext.getBean(name);
                TestCaseDescriptor d = new TestCaseDescriptor(ann, beanSupplier, m, provider);
                if (!seenKeys.add(d.getCaseKey())) {
                    throw new IllegalStateException("用例 key 重复: " + d.getCaseKey());
                }
                found.add(d);
            }
        }
        // 展示顺序 = 分类顺序 → @TestCase.order（未设置者排末尾）→ key 字母序；前端用例列表与"全选执行"都按此顺序
        found.sort(Comparator
                .comparing((TestCaseDescriptor d) -> categoryRank(d.getMeta().getCategory()))
                .thenComparing(d -> d.getAnnotation().order())
                .thenComparing(TestCaseDescriptor::getCaseKey));
        for (TestCaseDescriptor d : found) {
            descriptors.put(d.getCaseKey(), d);
        }
        log.info("[TestCaseRegistry] 扫描到 {} 个注解用例: {}", found.size(), descriptors.keySet());
    }

    private void validate(Method m, TestCase ann) {
        if (ann.key().isBlank()) {
            throw new IllegalStateException("@TestCase.key 不能为空: " + m);
        }
        if (m.getParameterCount() > 1
                || (m.getParameterCount() == 1 && m.getParameterTypes()[0] != CaseParams.class)) {
            throw new IllegalStateException("@TestCase 方法签名必须为 void m() 或 void m(CaseParams): " + m);
        }
    }

    private static int categoryRank(String category) {
        int i = CATEGORY_ORDER.indexOf(category);
        return i < 0 ? Integer.MAX_VALUE : i;
    }

    // ------------------------------------------------------------------ 查询

    public Map<String, TestCaseDescriptor> getAll() {
        ensureScanned();
        return descriptors;
    }

    public TestCaseDescriptor get(String caseKey) {
        ensureScanned();
        return descriptors.get(caseKey);
    }

    public boolean contains(String caseKey) {
        ensureScanned();
        return descriptors.containsKey(caseKey);
    }

    public int size() {
        ensureScanned();
        return descriptors.size();
    }

    // ------------------------------------------------------------------ 开关与参数

    /**
     * 按当前配置刷新所有注解用例的 enabled 与默认参数
     */
    public void refreshAll() {
        for (TestCaseDescriptor d : getAll().values()) {
            d.getMeta().setEnabled(d.readEnabled(tlqcnProperties));
            d.getMeta().setParams(d.resolveParams(tlqcnProperties));
        }
    }

    /**
     * 读取开关
     */
    public boolean readEnabled(String caseKey) {
        TestCaseDescriptor d = get(caseKey);
        return d != null && d.readEnabled(tlqcnProperties);
    }

    /**
     * 写入开关（内存配置对象），返回 yml 持久化路径（无独立开关返回 null）
     */
    public String writeEnabled(String caseKey, boolean enabled) {
        TestCaseDescriptor d = get(caseKey);
        if (d == null) {
            throw new IllegalArgumentException("未注册的用例: " + caseKey);
        }
        d.writeEnabled(tlqcnProperties, enabled);
        d.getMeta().setEnabled(enabled);
        return d.getSwitchPath();
    }
}
