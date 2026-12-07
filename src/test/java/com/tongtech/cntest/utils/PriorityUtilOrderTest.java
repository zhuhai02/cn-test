package com.tongtech.cntest.utils;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class PriorityUtilOrderTest {

    @Test
    void absolutePriorityOrderRejectsInterleaving() {
        assertTrue(PriorityUtil.isAbsolutePriorityOrderValid(List.of(0, 0, 0, 1, 1, 2, 2)));
        assertFalse(PriorityUtil.isAbsolutePriorityOrderValid(List.of(0, 1, 2, 0, 1, 2)),
                "穿插轮询序列不得通过绝对优先级断言");
        assertFalse(PriorityUtil.isAbsolutePriorityOrderValid(List.of(0, 2, 1)),
                "跳级消费不得通过绝对优先级断言");
        assertFalse(PriorityUtil.isAbsolutePriorityOrderValid(List.of()));
    }
}
