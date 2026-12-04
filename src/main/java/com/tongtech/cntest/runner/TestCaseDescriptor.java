package com.tongtech.cntest.runner;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.model.TestCaseMeta;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 一个被 {@link TestCase} 标注的用例的运行时描述：元数据、调用器、开关读写、默认参数解析。
 */
public class TestCaseDescriptor {

    private final TestCase ann;
    private final TestCaseMeta meta;
    private final Supplier<Object> beanSupplier;
    private final Method method;
    private final boolean takesParams;
    private final Method paramsProvider;
    private final String switchPath; // 完整配置路径，如 tlqcn.function-test-config.enabled-sync-send-test

    TestCaseDescriptor(TestCase ann, Supplier<Object> beanSupplier, Method method, Method paramsProvider) {
        this.ann = ann;
        this.beanSupplier = beanSupplier;
        this.method = method;
        this.takesParams = method.getParameterCount() == 1 && method.getParameterTypes()[0] == CaseParams.class;
        this.paramsProvider = paramsProvider;
        ReflectionUtils.makeAccessible(method);
        this.switchPath = ann.switchKey().isBlank() ? null
                : CaseCategory.moduleConfigPath(ann.category()) + "." + ann.switchKey();
        this.meta = TestCaseMeta.builder()
                .caseKey(ann.key())
                .name(ann.name())
                .category(ann.category())
                .pocSection(ann.poc())
                // 未设置 order 时对外暴露为 0（注解默认值 Integer.MAX_VALUE 仅用于排序时排到末尾）
                .order(ann.order() == Integer.MAX_VALUE ? 0 : ann.order())
                .description(ann.desc())
                .enabled(false)
                .params(new LinkedHashMap<>())
                .build();
    }

    public TestCaseMeta getMeta() {
        return meta;
    }

    /** 原始注解（供一致性校验等使用） */
    public TestCase getAnnotation() {
        return ann;
    }

    public String getCaseKey() {
        return ann.key();
    }

    public int getTimeoutSec() {
        return ann.timeoutSec();
    }

    /** 开关完整配置路径；无独立开关返回 null */
    public String getSwitchPath() {
        return switchPath;
    }

    /**
     * 解析默认参数：@Param 声明（cfg → fallback → value）再合并 paramsProvider 结果
     */
    public Map<String, Object> resolveParams(TlqcnProperties props) {
        Map<String, Object> p = new LinkedHashMap<>();
        for (Param param : ann.params()) {
            Object v = null;
            boolean resolved = false;
            if (!param.cfg().isBlank()) {
                Object cfgValue = ConfigPath.read(props, param.cfg());
                if (cfgValue != null) {
                    if (param.positive() && cfgValue instanceof Number n && n.doubleValue() <= 0) {
                        // 视为未配置
                    } else {
                        v = cfgValue;
                        resolved = true;
                    }
                }
            }
            if (!resolved && !param.fallback().isBlank()) {
                v = literal(param.fallback());
                resolved = true;
            }
            if (!resolved && !param.value().isBlank()) {
                v = literal(param.value());
            }
            p.put(param.key(), v != null ? v : "");
        }
        if (paramsProvider != null) {
            try {
                Object bean = beanSupplier.get();
                Object r = paramsProvider.invoke(bean);
                if (r instanceof Map<?, ?> m) {
                    for (Map.Entry<?, ?> e : m.entrySet()) {
                        p.put(String.valueOf(e.getKey()), e.getValue());
                    }
                }
            } catch (Exception e) {
                throw new IllegalStateException("paramsProvider 调用失败: " + ann.paramsProvider(), e);
            }
        }
        return p;
    }

    /**
     * 读取开关（配置对象中对应字段）；无独立开关返回 true
     */
    public boolean readEnabled(TlqcnProperties props) {
        if (switchPath == null) {
            return true;
        }
        Object v = ConfigPath.read(props, switchPath);
        return v instanceof Boolean b ? b : v != null && Boolean.parseBoolean(String.valueOf(v));
    }

    /**
     * 写入开关到配置对象
     */
    public void writeEnabled(TlqcnProperties props, boolean enabled) {
        if (switchPath == null) {
            throw new IllegalStateException("用例 " + ann.key() + " 无独立开关");
        }
        ConfigPath.write(props, switchPath, enabled);
    }

    /**
     * 执行用例方法
     */
    public void invoke(Map<String, Object> params) throws Throwable {
        Object bean = beanSupplier.get();
        try {
            if (takesParams) {
                method.invoke(bean, new CaseParams(params));
            } else {
                method.invoke(bean);
            }
        } catch (InvocationTargetException e) {
            throw e.getCause() != null ? e.getCause() : e;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException("用例方法不可访问: " + ann.key(), e);
        }
    }

    static Object literal(String s) {
        String t = s.trim();
        try {
            return Integer.parseInt(t);
        } catch (NumberFormatException ignored) {
        }
        try {
            return Long.parseLong(t);
        } catch (NumberFormatException ignored) {
        }
        if (t.indexOf('.') >= 0) {
            try {
                return Double.parseDouble(t);
            } catch (NumberFormatException ignored) {
            }
        }
        if ("true".equals(t) || "false".equals(t)) {
            return Boolean.parseBoolean(t);
        }
        return s;
    }

    /**
     * 基于字段反射的配置路径读写（路径段为 yml 短横线键名，自动转为驼峰字段名）
     */
    public static final class ConfigPath {

        private ConfigPath() {
        }

        /** 路径以 "tlqcn." 开头时跳过前缀（根对象即 TlqcnProperties） */
        private static int startOffset(String[] segments) {
            return segments.length > 1 && "tlqcn".equals(segments[0]) ? 1 : 0;
        }

        public static Object read(Object root, String path) {
            String[] segments = path.split("\\.");
            Object cur = root;
            for (int i = startOffset(segments); i < segments.length; i++) {
                if (cur == null) {
                    return null;
                }
                Field f = findField(cur.getClass(), camel(segments[i]));
                if (f == null) {
                    return null;
                }
                try {
                    cur = f.get(cur);
                } catch (IllegalAccessException e) {
                    throw new IllegalStateException("读取配置失败: " + path, e);
                }
            }
            return cur;
        }

        /**
         * 按字段声明类型逐级检查配置路径是否能解析到真实字段（不依赖配置实例是否已初始化）。
         * 开关与参数都按字段反射读写：路径只存在于 yml 而没有对应 Java 字段时，读取永远得到 null，开关恒为 false。
         */
        public static boolean fieldExists(Class<?> rootType, String path) {
            String[] segments = path.split("\\.");
            Class<?> type = rootType;
            for (int i = startOffset(segments); i < segments.length; i++) {
                Field f = findField(type, camel(segments[i]));
                if (f == null) {
                    return false;
                }
                type = f.getType();
            }
            return true;
        }

        static void write(Object root, String path, Object value) {
            String[] segments = path.split("\\.");
            int start = startOffset(segments);
            Object cur = root;
            for (int i = start; i < segments.length - 1; i++) {
                Field f = findField(cur.getClass(), camel(segments[i]));
                if (f == null) {
                    throw new IllegalStateException("配置路径不存在: " + path);
                }
                try {
                    cur = f.get(cur);
                } catch (IllegalAccessException e) {
                    throw new IllegalStateException("读取配置失败: " + path, e);
                }
                if (cur == null) {
                    throw new IllegalStateException("配置路径中间对象为空: " + path);
                }
            }
            Field target = findField(cur.getClass(), camel(segments[segments.length - 1]));
            if (target == null) {
                throw new IllegalStateException("配置路径不存在: " + path);
            }
            Class<?> type = target.getType();
            Object converted = value;
            if (value instanceof String s && !s.isBlank()) {
                if (type == int.class || type == Integer.class) {
                    converted = Integer.parseInt(s.trim());
                } else if (type == long.class || type == Long.class) {
                    converted = Long.parseLong(s.trim());
                } else if (type == double.class || type == Double.class) {
                    converted = Double.parseDouble(s.trim());
                } else if (type == boolean.class || type == Boolean.class) {
                    converted = Boolean.parseBoolean(s.trim());
                }
            }
            try {
                target.set(cur, converted);
            } catch (IllegalAccessException | IllegalArgumentException e) {
                throw new IllegalStateException("写入配置失败: " + path, e);
            }
        }

        private static Field findField(Class<?> clazz, String name) {
            Class<?> c = clazz;
            while (c != null && c != Object.class) {
                try {
                    Field f = c.getDeclaredField(name);
                    f.setAccessible(true);
                    return f;
                } catch (NoSuchFieldException e) {
                    c = c.getSuperclass();
                }
            }
            return null;
        }

        static String camel(String kebab) {
            if (kebab.indexOf('-') < 0) {
                return kebab;
            }
            // 配置类中少量缩写全大写（如 enabledJms1P2PTest），按既有字段名特殊处理
            String[] tokens = kebab.split("-");
            StringBuilder sb = new StringBuilder(kebab.length());
            for (int i = 0; i < tokens.length; i++) {
                String t = tokens[i];
                if (t.isEmpty()) {
                    continue;
                }
                if ("p2p".equalsIgnoreCase(t)) {
                    t = "P2P";
                } else if (i > 0) {
                    t = Character.toUpperCase(t.charAt(0)) + t.substring(1);
                }
                sb.append(t);
            }
            return sb.toString();
        }
    }
}
