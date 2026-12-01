package com.tongtech.cntest.runner.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

/**
 * 用例默认参数声明。取值优先级：{@link #cfg()} 指向的配置项 → {@link #fallback()} → {@link #value()}。
 * 配置项为 null（或数值项小于等于 0 且 {@link #positive()} 为 true）时使用 fallback；空串视为已配置。
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
public @interface Param {

    /** 参数键（界面输入框与用例读取的键名） */
    String key();

    /** 配置路径，如 tlqcn.function-test-config.msg-num（宽松绑定，支持短横线） */
    String cfg() default "";

    /** 配置项为空（null，或 positive 规则下视为未配置）时的兜底值 */
    String fallback() default "";

    /** 纯字面量默认值（未声明 cfg 时生效） */
    String value() default "";

    /** 数值配置项 <= 0 视为未配置 */
    boolean positive() default false;
}
