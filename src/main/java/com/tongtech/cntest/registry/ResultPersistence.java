package com.tongtech.cntest.registry;

import com.tongtech.cntest.model.TestResult;
import com.tongtech.cntest.model.TestRun;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 测试结果落盘 SPI：注册表每次状态变化回调 save；应用启动时通过 load 恢复
 */
public interface ResultPersistence {

    /**
     * 落盘快照
     */
    class Snapshot {
        public String savedAt;
        public List<TestRun> runs = new ArrayList<>();
        public Map<String, TestResult> latestResults = new LinkedHashMap<>();
        public List<TestResult> history = new ArrayList<>();
    }

    /**
     * 保存快照（实现需保证原子写入，失败抛出异常由调用方忽略）
     */
    void save(Snapshot snapshot);

    /**
     * 读取快照；不存在或解析失败返回 null
     */
    Snapshot load();
}
