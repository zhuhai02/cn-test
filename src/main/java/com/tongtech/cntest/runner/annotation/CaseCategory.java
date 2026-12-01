package com.tongtech.cntest.runner.annotation;

/**
 * 用例分类常量及分类对应的配置模块路径（yml 中 tlqcn 下的键名）。
 */
public final class CaseCategory {

    public static final String FUNCTION = "FUNCTION";
    public static final String ROT = "ROT";
    public static final String AOT = "AOT";
    public static final String KOT = "KOT";
    public static final String MOT = "MOT";
    public static final String JMS = "JMS";
    public static final String PERF = "PERF";

    private CaseCategory() {
    }

    /**
     * 分类对应的配置模块键名，如 FUNCTION → "tlqcn.function-test-config"
     */
    public static String moduleConfigPath(String category) {
        return switch (category) {
            case FUNCTION -> "tlqcn.function-test-config";
            case ROT -> "tlqcn.rot-test-config";
            case AOT -> "tlqcn.aot-test-config";
            case KOT -> "tlqcn.kot-test-config";
            case MOT -> "tlqcn.mot-test-config";
            case JMS -> "tlqcn.jms-test-config";
            case PERF -> "tlqcn.perf-param-configs";
            default -> "tlqcn.function-test-config";
        };
    }
}
