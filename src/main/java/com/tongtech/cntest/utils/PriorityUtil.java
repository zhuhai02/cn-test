package com.tongtech.cntest.utils;

import com.tongtech.tlqcn.client.api.BatchReceivePolicy;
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

    private static TlqcnClient client;
    private static final Map<Integer, Producer<byte[]>> priorityProducerMap = new ConcurrentHashMap<>();
    private static final Map<Integer, Consumer<byte[]>> priorityConsumerMap = new ConcurrentHashMap<>();
    private static final Map<Integer, Messages<byte[]>> priorityMessagesMap = new ConcurrentHashMap<>();

    public static void startTest(int totalPriority, String topicPrefix, String serviceUrl, boolean isAbsolutePriority)
            throws ExecutionException, InterruptedException, TlqcnClientException {
        long startTime = System.currentTimeMillis();
        String modeName = isAbsolutePriority ? "绝对优先级模式 (高优先必先消费)" : "权重轮询优先级模式";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("totalPriority", totalPriority);
        params.put("mode", modeName);
        params.put("topicPrefix", topicPrefix);

        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试 - " + modeName, "PriorityUtil.startTest", params);

        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "初始化各优先级队列的 Producer 与 Consumer...");
            init(serviceUrl, topicPrefix, totalPriority);

            int totalMessages = 20;
            int remainingMessages = totalMessages;
            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "交替发送各优先级消息 (共 " + totalMessages + " 条)...");

            for (int i = 0; i < totalMessages; i++) {
                int priority = i % totalPriority;
                String message = MessageFormat.format("优先级<{0}> : 消息顺序<{1}>", priority, i);
                MessageId sendId = send(priority, (message).getBytes());
                TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, totalMessages, sendId, message, "队列优先级=" + priority);
            }

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "按优先级策略拉取并校验消费顺序...");
            List<Integer> consumedPriorities = new ArrayList<>();
            Map<Integer, Integer> priorityCountMap = new HashMap<>();

            long deadline = System.currentTimeMillis() + 30_000;
            while (remainingMessages > 0 && System.currentTimeMillis() < deadline) {
                receive(totalPriority);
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
                        priorityConsumerMap.get(i).acknowledgeAsync(messages);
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
                // 校验：在所有更高优先级消息未消费完之前，不应出现低优先级消费
                int highestUnfinished = 0;
                for (int pri : consumedPriorities) {
                    if (pri > highestUnfinished + 1) {
                        orderValid = false;
                        break;
                    }
                    if (pri > highestUnfinished) {
                        highestUnfinished = pri;
                    }
                }
            }

            boolean pass = countMatch && orderValid;
            long duration = System.currentTimeMillis() - startTime;
            String summary = String.format("%s 消费验证完成: 发送=%d, 消费=%d, 分布=%s",
                    modeName, totalMessages, totalMessages - remainingMessages, priorityCountMap);
            String detail = String.format("耗时: %dms, 完整性: %s, 保序性: %s", duration, countMatch, orderValid);

            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试 - " + modeName, pass, summary, detail);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-3.20", "消息优先级测试 - " + modeName, pass, duration);
        } finally {
            cleanup();
        }
    }

    private static void init(String serviceUrl, String topicPrefix, int totalPriority) throws ExecutionException, InterruptedException, TlqcnClientException {
        client = TlqcnClient.builder()
                .serviceUrl(serviceUrl)
                .build();
        // 初始化对应优先级的生产者
        Map<Integer, CompletableFuture<Producer<byte[]>>> producerCompletableFutureMap = new HashMap<>();
        for (int i = 0; i < totalPriority; i++) {
            producerCompletableFutureMap.put(i, client.newProducer(Schema.BYTES)
                    .topic(topicPrefix + i)
                    .createAsync());
        }
        CompletableFuture.allOf(producerCompletableFutureMap.values().toArray(new CompletableFuture[0])).get();
        for (int i = 0; i < totalPriority; i++) {
            priorityProducerMap.put(i, producerCompletableFutureMap.get(i).get());
        }
        // 初始化对应优先级的消费者
        Map<Integer, CompletableFuture<Consumer<byte[]>>> consumerCompletableFutureMap = new HashMap<>();
        for (int i = 0; i < totalPriority; i++) {
            consumerCompletableFutureMap.put(i,
                    client.newConsumer(Schema.BYTES)
                            .topic(topicPrefix + i)
                            .subscriptionName(subName)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .subscriptionType(SubscriptionType.Shared)
                            .receiverQueueSize((totalPriority - i))
                            .batchReceivePolicy(BatchReceivePolicy.builder()
                                    .timeout(100, TimeUnit.MILLISECONDS)
                                    .maxNumMessages((totalPriority - i))
                                    .build())
                            .subscribeAsync()
            );
        }
        CompletableFuture.allOf(consumerCompletableFutureMap.values().toArray(new CompletableFuture[0])).get();
        for (int i = 0; i < totalPriority; i++) {
            priorityConsumerMap.put(i, consumerCompletableFutureMap.get(i).get());
        }
    }

    private static MessageId send(int priority, byte[] bytes) throws TlqcnClientException {
        return priorityProducerMap.get(priority).send(bytes);
    }

    private static void receive(int totalPriority) throws ExecutionException, InterruptedException {
        Map<Integer, CompletableFuture<Messages<byte[]>>> priorityCompletableFuture = new HashMap<>();
        for (int i = 0; i < totalPriority; i++) {
            Messages<byte[]> messages = priorityMessagesMap.get(i);
            if (messages != null && messages.size() != 0) {
                continue;
            }
            priorityCompletableFuture.put(i, priorityConsumerMap.get(i).batchReceiveAsync());
        }
        CompletableFuture.allOf(priorityCompletableFuture.values().toArray(new CompletableFuture[0])).get();
        for (int i = 0; i < totalPriority; i++) {
            Messages<byte[]> messages = priorityMessagesMap.get(i);
            if (messages != null && messages.size() != 0) {
                continue;
            }
            priorityMessagesMap.put(i, priorityCompletableFuture.get(i).get());
        }
    }

    private static void cleanup() {
        for (Producer<byte[]> p : priorityProducerMap.values()) {
            TestLogHelper.safeClose(p, "PriorityProducer", log, FUNCTION_TEST);
        }
        priorityProducerMap.clear();

        for (Consumer<byte[]> c : priorityConsumerMap.values()) {
            TestLogHelper.safeClose(c, "PriorityConsumer", log, FUNCTION_TEST);
        }
        priorityConsumerMap.clear();
        priorityMessagesMap.clear();

        TestLogHelper.safeClose(client, "PriorityClient", log, FUNCTION_TEST);
    }
}
