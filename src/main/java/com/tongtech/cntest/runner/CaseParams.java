package com.tongtech.cntest.runner;

import java.util.Collections;
import java.util.Map;

/**
 * 用例执行参数（默认参数 + 界面临时参数合并后的最终值）。
 * 用例方法可通过 {@code void xxx(CaseParams p)} 显式接收，避免依赖共享可变配置。
 */
public final class CaseParams {

    private final Map<String, Object> params;

    public CaseParams(Map<String, Object> params) {
        this.params = params != null ? Collections.unmodifiableMap(params) : Collections.emptyMap();
    }

    public Map<String, Object> asMap() {
        return params;
    }

    public boolean has(String key) {
        Object v = params.get(key);
        return v != null && !(v instanceof String s && s.isBlank());
    }

    public String getString(String key, String defaultVal) {
        Object v = params.get(key);
        if (v == null) {
            return defaultVal;
        }
        String s = String.valueOf(v).trim();
        return s.isEmpty() ? defaultVal : s;
    }

    public int getInt(String key, int defaultVal) {
        Object v = params.get(key);
        if (v == null) {
            return defaultVal;
        }
        if (v instanceof Number n) {
            return n.intValue();
        }
        try {
            String s = String.valueOf(v).trim();
            return s.isEmpty() ? defaultVal : Integer.parseInt(s);
        } catch (Exception e) {
            return defaultVal;
        }
    }

    public long getLong(String key, long defaultVal) {
        Object v = params.get(key);
        if (v == null) {
            return defaultVal;
        }
        if (v instanceof Number n) {
            return n.longValue();
        }
        try {
            String s = String.valueOf(v).trim();
            return s.isEmpty() ? defaultVal : Long.parseLong(s);
        } catch (Exception e) {
            return defaultVal;
        }
    }

    public double getDouble(String key, double defaultVal) {
        Object v = params.get(key);
        if (v == null) {
            return defaultVal;
        }
        if (v instanceof Number n) {
            return n.doubleValue();
        }
        try {
            String s = String.valueOf(v).trim();
            return s.isEmpty() ? defaultVal : Double.parseDouble(s);
        } catch (Exception e) {
            return defaultVal;
        }
    }

    @Override
    public String toString() {
        return params.toString();
    }
}
