package com.tongtech.cntest.runner.annotation;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 标记一个测试用例方法。由 {@link com.tongtech.cntest.runner.TestCaseRegistry} 在启动时扫描注册，
 * 用例的元数据、开关、默认参数、超时时限全部在此声明，新增用例无需再改调度器。
 * <p>
 * 被标注方法所在类必须是 Spring Bean；方法签名支持 {@code void m()} 或 {@code void m(CaseParams p)}。
 * </p>
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface TestCase {

    /** 用例唯一标识键（如 syncSendTest），同时作为 API 路径与结果主键 */
    String key();

    /** 显示名称 */
    String name();

    /** 分类：FUNCTION / ROT / AOT / KOT / MOT / JMS / PERF（见 {@link CaseCategory}） */
    String category();

    /** POC 规范对应编号 */
    String poc() default "";

    /**
     * 前端展示顺序（同分类内升序，数值留间隔便于插入新用例，如 10、20、30…）。
     * 不设置时排在同分类所有已设置 order 的用例之后，再按 key 字母序；同时作为"全选执行"的调度顺序。
     */
    int order() default Integer.MAX_VALUE;

    /** 用例简要说明 */
    String desc() default "";

    /**
     * 开关键（yml 键名，不含前缀），如 "enabled-sync-send-test"。
     * 完整路径 = tlqcn.&lt;category 对应模块配置&gt;.&lt;switchKey&gt;；为空表示无独立开关，始终可用。
     */
    String switchKey() default "";

    /** 用例固有最短看门狗时限（秒）；0 表示仅使用全局配置与参数估算 */
    int timeoutSec() default 0;

    /** 声明式默认参数（按声明顺序展示在界面） */
    Param[] params() default {};

    /**
     * 计算型默认参数提供者：同类中返回 Map&lt;String,Object&gt; 的方法名，在 {@link #params()} 之后合并（覆盖同名键）。
     */
    String paramsProvider() default "";
}
