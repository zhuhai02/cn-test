package com.tongtech.cntest.utils;

import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.Consumer;
import org.slf4j.Logger;
import org.slf4j.Marker;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * 条件等待工具：用"轮询直到条件满足"替代固定 Thread.sleep，既缩短用例总时长，也避免机器慢时偶发漏等。
 * 所有方法返回是否在超时前满足条件，由调用方决定是否影响判定。
 */
public final class WaitHelper {

    private static final long POLL_MS = 100;

    /** 订阅建立后给 broker 端 dispatcher 的最小就绪缓冲 */
    private static final long SUBSCRIPTION_GRACE_MS = 300;

    private WaitHelper() {
    }

    /** 轮询直到条件为 true 或超时 */
    public static boolean await(BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() >= deadline) {
                return false;
            }
            Thread.sleep(POLL_MS);
        }
        return true;
    }

    /**
     * 等待计数器"安静"下来：连续 quietMs 内不再变化视为结束；超时返回 false。
     * 适用于"等待消费完毕"这类没有精确预期值的场景。
     */
    public static boolean awaitQuiet(LongSupplier counter, long quietMs, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        long last = counter.getAsLong();
        long lastChange = System.currentTimeMillis();
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(POLL_MS);
            long now = counter.getAsLong();
            if (now != last) {
                last = now;
                lastChange = System.currentTimeMillis();
            } else if (System.currentTimeMillis() - lastChange >= quietMs) {
                return true;
            }
        }
        return false;
    }

    /**
     * 等待消费者连接就绪（isConnected）并留出短暂的 dispatcher 就绪缓冲。
     * 连接状态不可用或超时的情况下仅记录日志，不抛异常，由后续收发结果决定判定。
     */
    public static boolean awaitSubscriptionReady(Logger log, Marker marker, Consumer<?> consumer, long timeoutMs) {
        try {
            boolean connected = await(consumer::isConnected, timeoutMs);
            if (!connected) {
                log.warn(marker, "消费者 <{}> 在 {}ms 内未进入连接状态，继续执行", consumer.getConsumerName(), timeoutMs);
            }
            Thread.sleep(SUBSCRIPTION_GRACE_MS);
            return connected;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn(marker, "等待消费者就绪被中断，提前返回");
            return false;
        } catch (Exception e) {
            log.warn(marker, "等待消费者就绪时出现异常，继续执行: {}", e.toString());
            return false;
        }
    }

    /** 等待 topic 下的订阅列表不再包含指定订阅（非持久订阅关闭后自动清除） */
    public static boolean awaitSubscriptionGone(TlqcnAdmin admin, String topic, String subscription, long timeoutMs)
            throws InterruptedException {
        return await(() -> {
            try {
                List<String> subs = admin.topics().getSubscriptions(topic);
                return subs == null || !subs.contains(subscription);
            } catch (Exception e) {
                return false;
            }
        }, timeoutMs);
    }
}
