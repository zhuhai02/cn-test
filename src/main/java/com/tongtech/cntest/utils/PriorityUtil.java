package com.tongtech.cntest.utils;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.tlqcn.client.api.AuthenticationFactory;
import com.tongtech.tlqcn.client.api.BatchReceivePolicy;
import com.tongtech.tlqcn.client.api.ClientBuilder;
import com.tongtech.tlqcn.client.api.Consumer;
import com.tongtech.tlqcn.client.api.MessageId;
import com.tongtech.tlqcn.client.api.Messages;
import com.tongtech.tlqcn.client.api.Producer;
import com.tongtech.tlqcn.client.api.Schema;
import com.tongtech.tlqcn.client.api.SubscriptionInitialPosition;
import com.tongtech.tlqcn.client.api.SubscriptionType;
import com.tongtech.tlqcn.client.api.TlqcnClient;
import com.tongtech.tlqcn.client.api.TlqcnClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import java.text.MessageFormat;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class PriorityUtil {
    private static final Logger log = LoggerFactory.getLogger("FUNCTION_TEST_LOGGER");
    private static final Marker FUNCTION_TEST = MarkerFactory.getMarker("FUNCTION_TEST");

    private static final String subName = "sub";

    public record ModeResult(boolean pass, String summary, String detail) {
    }

    /** 校验绝对优先级消费序列：高优先级（数值更小）未消费完前，不得穿插更低优先级（即序列必须单调非递减且不跳级） */
    static boolean isAbsolutePriorityOrderValid(List<Integer> consumedPriorities) {
        if (consumedPriorities == null || consumedPriorities.isEmpty()) {
            return false;
        }
        int maxSeen = consumedPriorities.get(0);
        if (maxSeen < 0) {
            return false;
        }
        for (int pri : consumedPriorities) {
            if (pri < maxSeen || pri > maxSeen + 1) {
                return false;
            }
            if (pri > maxSeen) {
                maxSeen = pri;
            }
        }
        return true;
    }

    public static void startTest(int totalPriority, String topicPrefix, String serviceUrl, boolean isAbsolutePriority)
            throws ExecutionException, InterruptedException, TlqcnClientException {
        ModeResult r = runMode(totalPriority, topicPrefix, serviceUrl, null, isAbsolutePriority);
        TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.20",
                "消息优先级测试 - " + (isAbsolutePriority ? "绝对优先级模式" : "权重轮询优先级模式"),
                r.pass(), r.summary(), r.detail());
    }

    public static ModeResult runMode(int totalPriority, String topicPrefix, String serviceUrl,
            TlqcnProperties.Authentication auth, boolean isAbsolutePriority)
            throws ExecutionException, InterruptedException, TlqcnClientException {
        if (totalPriority <= 0) {
            return new ModeResult(false, "优先级队列数 priorityCount 必须大于 0，当前=" + totalPriority, null);
        }
        long startTime = System.currentTimeMillis();
        String modeName = isAbsolutePriority ? "绝对优先级模式 (高优先必先消费)" : "权重轮询优先级模式";

        TlqcnClient client = null;
        Map<Integer, Producer<byte[]>> priorityProducerMap = new ConcurrentHashMap<>();
        Map<Integer, Consumer<byte[]>> priorityConsumerMap = new ConcurrentHashMap<>();
        Map<Integer, Messages<byte[]>> priorityMessagesMap = new ConcurrentHashMap<>();

        try {
            log.info(FUNCTION_TEST, "[{}] 初始化 {} 个优先级队列的 Producer 与 Consumer...", modeName, totalPriority);
            ClientBuilder builder = TlqcnClient.builder().serviceUrl(serviceUrl);
            if (auth != null && auth.isEnabled() && auth.getToken() != null && !auth.getToken().isBlank()) {
                builder.authentication(AuthenticationFactory.token(auth.getToken()));
            }
            client = builder.build();

            Map<Integer, CompletableFuture<Producer<byte[]>>> producerFutures = new HashMap<>();
            for (int i = 0; i < totalPriority; i++) {
                producerFutures.put(i, client.newProducer(Schema.BYTES)
                        .topic(topicPrefix + i)
                        .createAsync());
            }
            try {
                CompletableFuture.allOf(producerFutures.values().toArray(new CompletableFuture[0])).get();
            } finally {
                for (Map.Entry<Integer, CompletableFuture<Producer<byte[]>>> e : producerFutures.entrySet()) {
                    if (e.getValue().isDone() && !e.getValue().isCompletedExceptionally() && !e.getValue().isCancelled()) {
                        try {
                            priorityProducerMap.put(e.getKey(), e.getValue().getNow(null));
                        } catch (Exception ignored) {
                        }
                    }
                }
            }

            Map<Integer, CompletableFuture<Consumer<byte[]>>> consumerFutures = new HashMap<>();
            for (int i = 0; i < totalPriority; i++) {
                consumerFutures.put(i,
                        client.newConsumer(Schema.BYTES)
                                .topic(topicPrefix + i)
                                .subscriptionName(subName)
                                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                                .subscriptionType(SubscriptionType.Shared)
                                .receiverQueueSize(Math.max(1, totalPriority - i))
                                .batchReceivePolicy(BatchReceivePolicy.builder()
                                        .timeout(100, TimeUnit.MILLISECONDS)
                                        .maxNumMessages(Math.max(1, totalPriority - i))
                                        .build())
                                .subscribeAsync());
            }
            try {
                CompletableFuture.allOf(consumerFutures.values().toArray(new CompletableFuture[0])).get();
            } finally {
                for (Map.Entry<Integer, CompletableFuture<Consumer<byte[]>>> e : consumerFutures.entrySet()) {
                    if (e.getValue().isDone() && !e.getValue().isCompletedExceptionally() && !e.getValue().isCancelled()) {
                        try {
                            priorityConsumerMap.put(e.getKey(), e.getValue().getNow(null));
                        } catch (Exception ignored) {
                        }
                    }
                }
            }

            int totalMessages = 20;
            int remainingMessages = totalMessages;
            log.info(FUNCTION_TEST, "[{}] 交替发送各优先级消息 (共 {} 条)...", modeName, totalMessages);

            for (int i = 0; i < totalMessages; i++) {
                int priority = i % totalPriority;
                String message = MessageFormat.format("优先级<{0}> : 消息顺序<{1}>", priority, i);
                MessageId sendId = priorityProducerMap.get(priority).send(message.getBytes());
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, totalMessages, sendId, message, "队列优先级=" + priority);
            }

            log.info(FUNCTION_TEST, "[{}] 按优先级策略拉取并校验消费顺序...", modeName);
            List<Integer> consumedPriorities = new ArrayList<>();
            Map<Integer, Integer> priorityCountMap = new HashMap<>();

            long deadline = System.currentTimeMillis() + 30_000;
            while (remainingMessages > 0 && System.currentTimeMillis() < deadline) {
                receiveBatch(totalPriority, priorityConsumerMap, priorityMessagesMap);
                for (int i = 0; i < totalPriority; i++) {
                    Messages<byte[]> messages = priorityMessagesMap.get(i);
                    if (messages != null && messages.size() > 0) {
                        final int pri = i;
                        messages.forEach(message -> {
                            consumedPriorities.add(pri);
                            priorityCountMap.put(pri, priorityCountMap.getOrDefault(pri, 0) + 1);
                            TestLogHelper.logReceive(log, FUNCTION_TEST, consumedPriorities.size(), totalMessages,
                                    "PriorityQueue_" + pri, message.getMessageId(), new String(message.getValue()),
                                    "队列优先级=" + pri);
                        });
                        priorityConsumerMap.get(i).acknowledge(messages);
                        remainingMessages -= messages.size();
                        priorityMessagesMap.remove(i);

                        // 绝对优先级模式：高优先级的消息未排空前不处理低优先级
                        if (isAbsolutePriority) {
                            break;
                        }
                    }
                }
            }

            boolean countMatch = (remainingMessages == 0);
            boolean orderValid = true;

            if (isAbsolutePriority && countMatch) {
                orderValid = isAbsolutePriorityOrderValid(consumedPriorities);
            }

            boolean pass = countMatch && orderValid;
            long duration = System.currentTimeMillis() - startTime;
            String summary = String.format("%s 消费验证完成: 发送=%d, 消费=%d, 分布=%s",
                    modeName, totalMessages, totalMessages - remainingMessages, priorityCountMap);
            String detail = String.format("耗时: %dms, 完整性: %s, 保序性: %s", duration, countMatch, orderValid);
            log.info(FUNCTION_TEST, "[{}] {} | {}", modeName, summary, detail);
            return new ModeResult(pass, summary, detail);
        } finally {
            for (Producer<byte[]> p : priorityProducerMap.values()) {
                TestLogHelper.safeClose(p, "PriorityProducer", log, FUNCTION_TEST);
            }
            for (Consumer<byte[]> c : priorityConsumerMap.values()) {
                TestLogHelper.safeClose(c, "PriorityConsumer", log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(client, "PriorityClient", log, FUNCTION_TEST);
        }
    }

    private static void receiveBatch(int totalPriority,
            Map<Integer, Consumer<byte[]>> priorityConsumerMap,
            Map<Integer, Messages<byte[]>> priorityMessagesMap) throws ExecutionException, InterruptedException {
        Map<Integer, CompletableFuture<Messages<byte[]>>> priorityCompletableFuture = new HashMap<>();
        for (int i = 0; i < totalPriority; i++) {
            Messages<byte[]> messages = priorityMessagesMap.get(i);
            if (messages != null && messages.size() != 0) {
                continue;
            }
            priorityCompletableFuture.put(i, priorityConsumerMap.get(i).batchReceiveAsync());
        }
        CompletableFuture.allOf(priorityCompletableFuture.values().toArray(new CompletableFuture[0])).get();
        for (Map.Entry<Integer, CompletableFuture<Messages<byte[]>>> entry : priorityCompletableFuture.entrySet()) {
            priorityMessagesMap.put(entry.getKey(), entry.getValue().get());
        }
    }
}
