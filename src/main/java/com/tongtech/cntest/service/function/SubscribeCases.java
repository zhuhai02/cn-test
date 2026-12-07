package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.TestLogHelper;
import com.tongtech.cntest.utils.WaitHelper;
import com.tongtech.tlqcn.client.MessageCryptoGm4Consumer;
import com.tongtech.tlqcn.client.MessageCryptoGm4Producer;
import com.tongtech.tlqcn.client.admin.TlqcnAdmin;
import com.tongtech.tlqcn.client.api.*;
import com.tongtech.tlqcn.client.api.transaction.Transaction;
import com.tongtech.tlqcn.client.impl.AutoClusterFailover;
import com.tongtech.tlqcn.shade.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import jakarta.annotation.PreDestroy;

import java.io.File;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.text.MessageFormat;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import com.tongtech.cntest.runner.CaseParams;
import org.springframework.stereotype.Component;

/**
 * 订阅与过滤：订阅模式、消息过滤、广播消费、NonDurable 自动删除订阅。
 */
@Component
public class SubscribeCases extends FunctionTestSupport {
    @Autowired
    public SubscribeCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 5.1 订阅类型测试 (Exclusive / Failover / Shared / Key_Shared)
    // ====================================================================================
    @TestCase(key = "subscribeTypeTest", name = "订阅模式测试", category = CaseCategory.FUNCTION, order = 40, poc = "POC 5.1",
            desc = "Exclusive(独占)、Failover(主备)、Shared(共享)、Key_Shared(按Key保序)", switchKey = "enabled-subscribe-type-test", timeoutSec = 120, paramsProvider = "subscribeTypeParams",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "consumerNum", cfg = "tlqcn.function-test-config.consumer-num") })
    public void subscribeTypeTest(CaseParams p) {
        prepare(p);
        int effectiveConsumerNum = getParamInt("consumerNum", consumerNum > 0 ? consumerNum : 2);
        int count = getParamInt("msgNum", Math.max(msgNum, 10));
        String baseTopic = getParamString("topic", topic);
        String subTypeTopic = baseTopic + (baseTopic.endsWith("_sub_type") ? "" : "_sub_type");

        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", subTypeTopic);
        params.put("consumerNum", effectiveConsumerNum);
        params.put("msgNum", count);
        params.put("subTypes", "Exclusive, Failover, Shared, Key_Shared");
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.1", "基础消息模型-多订阅类型", "subscribeTypeTest", params, scope -> {

            boolean exPass = subscribeTest(subTypeTopic, "Exclusive_sub", SubscriptionType.Exclusive, effectiveConsumerNum,
                    count);
            boolean foPass = subscribeTest(subTypeTopic, "Failover_sub", SubscriptionType.Failover, effectiveConsumerNum,
                    count);
            boolean shPass = subscribeTest(subTypeTopic, "Shared_sub", SubscriptionType.Shared, effectiveConsumerNum,
                    count);
            boolean ksPass = subscribeTest(subTypeTopic, "Key_Shared_sub", SubscriptionType.Key_Shared,
                    effectiveConsumerNum, count);

            boolean allPass = exPass && foPass && shPass && ksPass;
            long duration = scope.elapsedMs();
            String summary = String.format("4类订阅模式测试%s: Exclusive=%s, Failover=%s, Shared=%s, Key_Shared=%s",
                    allPass ? "全部通过" : "部分未达预期", exPass, foPass, shPass, ksPass);
            return scope.verdict(allPass, summary, "耗时: " + duration + "ms");
        });
    }

private boolean subscribeTest(String topicName, String subName, SubscriptionType subscriptionType, int consumerNum,
            int count) {
        clearAndCreateTopic(topicName);
        log.info(FUNCTION_TEST, ">>>>> 开始子项测试: {} 订阅模式 (消费者数: {}, 消息数: {}) <<<<<", subscriptionType, consumerNum,
                count);
        List<Consumer<Long>> consumers = new ArrayList<>();
        Map<String, AtomicInteger> countPerConsumer = new ConcurrentHashMap<>();
        AtomicInteger totalReceived = new AtomicInteger(0);
        // 按 MessageId 去重集合（序列化字节含 ledger/entry/分区/批内序号），用于断言"每条消息只被投递一次"
        Set<String> distinctMessageIds = ConcurrentHashMap.newKeySet();
        Map<String, Set<String>> keyToConsumersMap = new ConcurrentHashMap<>();
        // Failover 子项：记录被主动下线的活跃消费者名（由 broker 选出，不一定是 consumer_0）
        AtomicReference<String> closedActiveConsumer = new AtomicReference<>();
        Producer<Long> producer = null;

        try {
            for (int i = 0; i < consumerNum; i++) {
                final String consumerName = subscriptionType + "_consumer_" + i;
                countPerConsumer.put(consumerName, new AtomicInteger(0));
                try {
                    Consumer<Long> consumer = tlqcnClient.newConsumer(Schema.INT64)
                            .topic(topicName)
                            .consumerName(consumerName)
                            .subscriptionName(subName)
                            .subscriptionType(subscriptionType)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .messageListener((c, msg) -> {
                                countPerConsumer.get(c.getConsumerName()).incrementAndGet();
                                int curr = totalReceived.incrementAndGet();
                                distinctMessageIds.add(Base64.getEncoder().encodeToString(msg.getMessageId().toByteArray()));
                                if (msg.getKey() != null) {
                                    keyToConsumersMap.computeIfAbsent(msg.getKey(), k -> ConcurrentHashMap.newKeySet())
                                            .add(c.getConsumerName());
                                }
                                TestLogHelper.logReceive(log, FUNCTION_TEST, curr, count, c.getConsumerName(),
                                        msg.getMessageId(), msg.getValue(),
                                        "模式=" + subscriptionType
                                                + (msg.getKey() != null ? ", key=" + msg.getKey() : ""));
                                try {
                                    c.acknowledge(msg);
                                } catch (TlqcnClientException ignored) {
                                }
                            })
                            .subscribe();
                    consumers.add(consumer);
                } catch (Exception e) {
                    if (subscriptionType == SubscriptionType.Exclusive && i > 0) {
                        log.info(FUNCTION_TEST, "   [Exclusive 独占性预期] 备用消费者<{}>被排斥无法重复订阅: {}", consumerName,
                                e.getMessage());
                    } else {
                        throw e;
                    }
                }
            }

            // 等待已成功订阅的消费者连接就绪（替代固定 2s 等待）
            consumers.forEach(c -> WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, c, 5000));
            producer = createProducer(topicName, Schema.INT64);

            for (long i = 0; i < count; i++) {
                if (subscriptionType == SubscriptionType.Failover && i == count / 2 && consumers.size() > 1) {
                    // Failover 的活跃消费者由 broker 决定（通常是先完成订阅的那个），不能假定是 consumer_0；
                    // 先等前半段消息送达并留出分组 ACK 刷出窗口，再按"实际有消费计数"的节点识别活跃消费者并下线它。
                    long waitDeadline = System.currentTimeMillis() + 5000;
                    while (distinctMessageIds.size() < i && System.currentTimeMillis() < waitDeadline) {
                        Thread.sleep(100);
                    }
                    Thread.sleep(300);
                    Consumer<Long> primary = consumers.get(0);
                    for (Consumer<Long> c : consumers) {
                        if (countPerConsumer.get(c.getConsumerName()).get() > 0) {
                            primary = c;
                            break;
                        }
                    }
                    consumers.remove(primary);
                    closedActiveConsumer.set(primary.getConsumerName());
                    try {
                        primary.close();
                    } catch (Exception ignored) {
                    }
                    log.info(FUNCTION_TEST, "   [Failover 故障切换] 模拟下线活跃消费者<{}>，备消费者接管...", primary.getConsumerName());
                    Thread.sleep(1000);
                }

                MessageId sendId;
                if (subscriptionType == SubscriptionType.Key_Shared) {
                    String key = "key_" + (i % 3);
                    sendId = producer.newMessage().key(key).value(i).send();
                    TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, count, sendId, i,
                            "key=" + key + ", 模式=" + subscriptionType);
                } else {
                    sendId = producer.send(i);
                    TestLogHelper.logSend(log, FUNCTION_TEST, i + 1, count, sendId, i, "模式=" + subscriptionType);
                }
            }

            // 轮询等待全量消费（按 MessageId 去重判断，避免重投冲抵丢失）
            WaitHelper.await(() -> distinctMessageIds.size() >= count, 8000);

            log.info(FUNCTION_TEST, "   [{}] 消费分布统计: {}", subscriptionType, countPerConsumer);

            boolean pass = false;
            int distinctCount = distinctMessageIds.size();
            switch (subscriptionType) {
                case Exclusive: {
                    long activeConsumers = countPerConsumer.values().stream().filter(c -> c.get() > 0).count();
                    boolean secondRejected = (consumerNum <= 1) || (consumers.size() == 1);
                    pass = secondRejected && (activeConsumers == 1) && (distinctCount == count);
                    log.info(FUNCTION_TEST, "   [Exclusive 独占性判定] 成功订阅数: {} (期望=1), 活跃消费节点数: {} (期望=1), 去重消息量: {}/{}, 独占性断言: {}",
                            consumers.size(), activeConsumers, distinctCount, count, pass);
                    break;
                }
                case Shared: {
                    long activeConsumers = countPerConsumer.values().stream().filter(c -> c.get() > 0).count();
                    // 集群消费语义：同一条消息只被其中一个消费者消费。
                    // 按 MessageId 去重后的条数必须等于发送数（无丢失），且等于投递总数（无重复投递）。
                    boolean noDuplicate = (totalReceived.get() == distinctCount);
                    boolean noLoss = (distinctCount == count);
                    pass = (activeConsumers > 1 || consumerNum <= 1) && noDuplicate && noLoss;
                    log.info(FUNCTION_TEST,
                            "   [Shared 集群消费判定] 参与消费节点数: {} (期望>1), 投递总数: {}, 按 MessageId 去重后: {}, 发送数: {}, 无重复投递: {}, 无丢失: {}, 单条仅被一个消费者消费断言: {}",
                            activeConsumers, totalReceived.get(), distinctCount, count, noDuplicate, noLoss, pass);
                    if (!noDuplicate) {
                        log.error(FUNCTION_TEST, "   [Shared 模式违背] 存在 {} 条重复投递 (同一 MessageId 被投递到多个消费者或重投)",
                                totalReceived.get() - distinctCount);
                    }
                    break;
                }
                case Failover: {
                    String closedName = closedActiveConsumer.get();
                    int primaryCount = (closedName != null)
                            ? countPerConsumer.getOrDefault(closedName, new AtomicInteger(0)).get()
                            : 0;
                    int standbyCount = totalReceived.get() - primaryCount;
                    pass = (primaryCount > 0) && (standbyCount > 0) && (distinctCount == count);
                    log.info(FUNCTION_TEST, "   [Failover 主备切换判定] 已下线活跃节点<{}>消费: {}, 其余节点接管消费: {}, 去重总计: {}/{}, 故障接管断言: {}",
                            closedName, primaryCount, standbyCount, distinctCount, count, pass);
                    break;
                }
                case Key_Shared: {
                    boolean ksKeySticky = !keyToConsumersMap.isEmpty();
                    for (Map.Entry<String, Set<String>> entry : keyToConsumersMap.entrySet()) {
                        if (entry.getValue().size() > 1) {
                            ksKeySticky = false;
                            log.error(FUNCTION_TEST, "   [Key_Shared 模式违背] key<{}> 被多个消费者交叉消费: {}", entry.getKey(),
                                    entry.getValue());
                        }
                    }
                    pass = ksKeySticky && (distinctCount == count);
                    log.info(FUNCTION_TEST, "   [Key_Shared 分区粘性判定] Key-消费者映射: {}, 路由粘性保序断言: {}, 去重消息量: {}/{}",
                            keyToConsumersMap, ksKeySticky, distinctCount, count);
                    break;
                }
                default: {
                    pass = distinctCount == count;
                    break;
                }
            }
            return pass;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            log.warn(FUNCTION_TEST, "   [{}] 订阅测试被中断", subscriptionType);
            return false;
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "   [{}] 订阅测试异常: {}", subscriptionType, e.getMessage());
            return false;
        } finally {
            for (Consumer<Long> c : consumers) {
                TestLogHelper.safeClose(c, c.getConsumerName(), log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "Producer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 5.3 & 5.4 过滤消费 (Tag过滤 & SQL92过滤)
    // ====================================================================================
    @TestCase(key = "messageFilterTest", name = "属性与SQL92过滤", category = CaseCategory.FUNCTION, order = 80, poc = "POC 5.3 & 5.4",
            desc = "基于 Property 标签过滤与 SQL92 表达式服务端精准过滤", switchKey = "enabled-message-filter-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "sqlExpr", value = "tag1 IS NOT NULL AND (tag1 IN ('123', '345'))") })
    public void messageFilterTest(CaseParams p) {
        prepare(p);
        int filterCount = getParamInt("msgNum", 10);
        String sqlExpr = getParamString("sqlExpr", "tag1 IS NOT NULL AND (tag1 IN ('123', '345'))");
        String baseTopic = getParamString("topic", topic);
        String filterTopic = baseTopic + (baseTopic.endsWith("_filter") ? "" : "_filter");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", filterTopic);
        params.put("msgNum", filterCount);
        params.put("sqlExpr", sqlExpr);

        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.3 & 5.4", "过滤消费-Tag/SQL92过滤", "messageFilterTest", params, scope -> {
            clearAndCreateTopic(filterTopic);
            Consumer<String> tagFilter = null;
            Consumer<String> sql92Filter = null;
            Producer<String> producer = null;
            AtomicInteger tagMatchCount = new AtomicInteger(0);
            AtomicInteger sql92MatchCount = new AtomicInteger(0);

            try {
                scope.step(1, 3, "构建 Tag 与 SQL92 条件过滤器...");
            String tag1 = "tag1";
            String tag2 = "tag2";
            List<String> list = Lists.newArrayList("123", "234", "345", "543", "321");

            int expectedTagMatches = 0;
            int expectedSqlMatches = 0;
            for (int i = 0; i < filterCount; i++) {
                int first = i % 5;
                int next = (i + 1) % 5;
                String v1 = list.get(first);
                String v2 = list.get(next);
                if ("123".equals(v1) || "321".equals(v2))
                    expectedTagMatches++;
                if ("123".equals(v1) || "345".equals(v1))
                    expectedSqlMatches++;
            }

            Map<String, String> tagFilterProperties = new HashMap<>();
            tagFilterProperties.put(tag1, "123");
            tagFilterProperties.put(tag2, "321");
            tagFilter = filterSubscribe(filterTopic, "tag_filter", tagFilterProperties, tagMatchCount,
                    expectedTagMatches);
            log.info(FUNCTION_TEST, "   [Tag过滤器订阅] tag1='123' or tag2='321', 期望匹配={}条", expectedTagMatches);

            Map<String, String> sql92FilterProperties = new HashMap<>();
            sql92FilterProperties.put("TLQ_CN_SQL92_FILTER_EXPRESSION", sqlExpr);
            sql92Filter = filterSubscribe(filterTopic, "sql92_filter", sql92FilterProperties, sql92MatchCount,
                    expectedSqlMatches);
            log.info(FUNCTION_TEST, "   [SQL92过滤器订阅] {}, 期望匹配={}条", sqlExpr, expectedSqlMatches);

            scope.step(2, 3, "循环发送带属性的多样化消息 (共 " + filterCount + " 条)...");
            producer = createProducer(filterTopic, Schema.STRING);

            for (int i = 0; i < filterCount; i++) {
                int first = i % 5;
                int next = (i + 1) % 5;
                String v1 = list.get(first);
                String v2 = list.get(next);
                String message = MessageFormat.format("tag1<{0}> : tag2 <{1}>", v1, v2);

                MessageId sendId = producer.newMessage()
                        .value(message)
                        .property(tag1, v1)
                        .property(tag2, v2)
                        .send();
                scope.send(i + 1, filterCount, sendId, message,
                        "tag1=" + v1 + ", tag2=" + v2);
            }

            scope.step(3, 3, "验证过滤规则匹配精确度...");
            // 先等到命中数达到预期，再额外观察静默窗口确认没有非匹配消息滞后误投递（避免竞态假阳性）
            final int wantTag = expectedTagMatches;
            final int wantSql = expectedSqlMatches;
            WaitHelper.await(() -> tagMatchCount.get() >= wantTag && sql92MatchCount.get() >= wantSql, 8000);
            WaitHelper.awaitQuiet(() -> (long) tagMatchCount.get() + sql92MatchCount.get(), 800, 3000);

            long duration = scope.elapsedMs();
            boolean tagPass = tagMatchCount.get() == expectedTagMatches;
            boolean sqlPass = sql92MatchCount.get() == expectedSqlMatches;
            boolean pass = filterCount > 0 && tagPass && sqlPass;

            String summary = String.format("过滤消费验证%s: Tag命中=%d/%d, SQL92命中=%d/%d",
                    pass ? "通过" : "未达预期", tagMatchCount.get(), expectedTagMatches,
                    sql92MatchCount.get(), expectedSqlMatches);
            String detail = String.format("耗时=%dms, Tag精准度=%s, SQL92精准度=%s", duration, tagPass, sqlPass);
            return scope.verdict(pass, summary, detail);
            } catch (Exception e) {
            log.warn(FUNCTION_TEST, "注意是否在broker 开启对应配置: entryFilterNames = entryTagFilter entryFiltersDirectory = interceptors");
            throw e;
            } finally {
            TestLogHelper.safeClose(tagFilter, "TagFilterConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(sql92Filter, "Sql92FilterConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "FilterProducer", log, FUNCTION_TEST);
            }
        });
    }

    private Consumer<String> filterSubscribe(String topicName, String subName,
            Map<String, String> subscriptionProperties,
            AtomicInteger counter, int expectedCount)
            throws TlqcnClientException {
        return tlqcnClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionProperties(subscriptionProperties)
                .messageListener((consumer, msg) -> {
                    int curr = counter.incrementAndGet();
                    TestLogHelper.logReceive(log, FUNCTION_TEST, curr, expectedCount, subName,
                            msg.getMessageId(), msg.getValue(), "匹配属性=" + msg.getProperties());
                    try {
                        consumer.acknowledge(msg);
                    } catch (TlqcnClientException ignored) {
                    }
                })
                .subscribe();
    }

    // ====================================================================================
    // 5.2 广播消费测试 (Reader全量独立消费)
    // ====================================================================================
    @TestCase(key = "broadcastConsumeTest", name = "广播消费测试", category = CaseCategory.FUNCTION, order = 30, poc = "POC 5.2",
            desc = "多个 Reader 实例独立并行消费全量消息", switchKey = "enabled-broadcast-consume-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.function-test-config.msg-num", fallback = "10", positive = true),
        @Param(key = "readerCount", value = "3") })
    public void broadcastConsumeTest(CaseParams p) {
        prepare(p);
        int readerCount = getParamInt("readerCount", 3);
        int totalMsgs = getParamInt("msgNum", 10);
        String baseTopic = getParamString("topic", topic);
        String broadcastTopic = baseTopic + (baseTopic.endsWith("_broadcast") ? "" : "_broadcast");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", broadcastTopic);
        params.put("readerCount", readerCount);
        params.put("msgNum", totalMsgs);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-5.2", "广播消费-全量独立消费", "broadcastConsumeTest", params, scope -> {
            if (readerCount <= 0 || totalMsgs <= 0) {
                return scope.fail("参数非法: readerCount=" + readerCount + ", msgNum=" + totalMsgs + " 均必须大于 0", null);
            }
            clearAndCreateTopic(broadcastTopic);
            List<Reader<Long>> readers = new ArrayList<>();
            Producer<Long> producer = null;
            AtomicInteger[] readerReceived = new AtomicInteger[readerCount];
            for (int i = 0; i < readerCount; i++)
            readerReceived[i] = new AtomicInteger(0);

            try {
            scope.step(1, 3, "启动 " + readerCount + " 个 Reader 独立监听...");
            for (int i = 0; i < readerCount; i++) {
                final int readerIdx = i;
                Reader<Long> r = tlqcnClient.newReader(Schema.INT64)
                        .topic(broadcastTopic)
                        .readerName("reader_" + i)
                        .startMessageId(MessageId.earliest)
                        .readerListener((reader, msg) -> {
                            int c = readerReceived[readerIdx].incrementAndGet();
                            scope.receive(c, totalMsgs, "reader_" + readerIdx,
                                    msg.getMessageId(), msg.getValue(), "广播全量独立拉取");
                        })
                        .create();
                readers.add(r);
            }

            Thread.sleep(1000);
            scope.step(2, 3, "发送 " + totalMsgs + " 条广播消息...");
            producer = createProducer(broadcastTopic, Schema.INT64);
            for (long i = 0; i < totalMsgs; i++) {
                MessageId mid = producer.send(i);
                scope.send(i + 1, totalMsgs, mid, i, "广播发送");
            }

            scope.step(3, 3, "等待并校验每个 Reader 是否均收到全量 " + totalMsgs + " 条消息...");
            // 等到每个 Reader 都收满或超时（替代固定 3s 等待）
            WaitHelper.await(() -> Arrays.stream(readerReceived).allMatch(c -> c.get() >= totalMsgs), 8000);

            boolean allMatch = true;
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < readerCount; i++) {
                int c = readerReceived[i].get();
                sb.append("Reader-").append(i).append("=").append(c).append("/").append(totalMsgs).append(", ");
                if (c != totalMsgs)
                    allMatch = false;
            }

            long duration = scope.elapsedMs();
            String summary = String.format("广播消费验证%s: 各节点消费分布: %s", allMatch ? "通过" : "未达预期", sb);
            return scope.verdict(allMatch, summary,
                    "耗时: " + duration + "ms");
            } finally {
            for (Reader<Long> r : readers) {
                TestLogHelper.safeClose(r, "Reader", log, FUNCTION_TEST);
            }
            TestLogHelper.safeClose(producer, "BroadcastProducer", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.18 动态订阅-自动删除订阅测试
    // ====================================================================================
    @TestCase(key = "autoDeleteSubTest", name = "自动删除订阅测试", category = CaseCategory.FUNCTION, order = 270, poc = "POC 3.18",
            desc = "NonDurable 订阅在消费者断开后自动删除，Durable 对照保留", switchKey = "enabled-auto-delete-sub-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic") })
    public void autoDeleteSubTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String autoDeleteTopic = baseTopic + (baseTopic.endsWith("_auto_delete_sub") ? "" : "_auto_delete_sub");
        final String nonDurableSub = "auto_delete_nondurable_sub";
        final String durableSub = "auto_delete_durable_sub";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", autoDeleteTopic);
        params.put("nonDurableSub", nonDurableSub);
        params.put("durableSub", durableSub);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.18", "动态订阅-自动删除订阅", "autoDeleteSubTest", params, scope -> {

            clearAndCreateTopic(autoDeleteTopic);
            Consumer<String> ndConsumer = null;
            Consumer<String> dConsumer = null;
            try {
                scope.step(1, 2, "阶段1: NonDurable 订阅，最后消费者断开后自动删除...");
                ndConsumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(autoDeleteTopic)
                        .consumerName("auto_delete_nd_cons")
                        .subscriptionName(nonDurableSub)
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionMode(SubscriptionMode.NonDurable)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, ndConsumer, 5000);
                // 先确认 NonDurable 订阅已建立并可见，避免 Admin 返回 null 时假阳性
                boolean ndExistedBeforeClose = WaitHelper.await(() -> {
                    try {
                        List<String> subs = tlqcnAdmin.topics().getSubscriptions(autoDeleteTopic);
                        return subs != null && subs.contains(nonDurableSub);
                    } catch (Exception e) {
                        return false;
                    }
                }, 3000);
                ndConsumer.close();
                ndConsumer = null;
                log.info(FUNCTION_TEST, "已关闭 NonDurable 消费者 (关闭前存在={})，等待订阅自动清除...", ndExistedBeforeClose);
                WaitHelper.awaitSubscriptionGone(tlqcnAdmin, autoDeleteTopic, nonDurableSub, 5000);

                List<String> subsAfterNdClose = tlqcnAdmin.topics().getSubscriptions(autoDeleteTopic);
                boolean phase1Pass = ndExistedBeforeClose
                        && (subsAfterNdClose != null && !subsAfterNdClose.contains(nonDurableSub));
                log.info(FUNCTION_TEST, "NonDurable 消费者关闭后订阅列表: {}, 自动删除判定: {}", subsAfterNdClose, phase1Pass);

                scope.step(2, 2, "阶段2: Durable 订阅对照组，消费者断开后仍然持久保留...");
                dConsumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(autoDeleteTopic)
                        .consumerName("auto_delete_d_cons")
                        .subscriptionName(durableSub)
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionMode(SubscriptionMode.Durable)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                WaitHelper.awaitSubscriptionReady(log, FUNCTION_TEST, dConsumer, 5000);
                dConsumer.close();
                dConsumer = null;
                log.info(FUNCTION_TEST, "已关闭 Durable 消费者，检查持久订阅保留状态...");
                // 持久订阅断开后应继续保留：观察 2.5s 确认不会被延迟自动清除
                Thread.sleep(2500);

                List<String> subsAfterDClose = tlqcnAdmin.topics().getSubscriptions(autoDeleteTopic);
                boolean phase2Pass = (subsAfterDClose != null && subsAfterDClose.contains(durableSub));
                log.info(FUNCTION_TEST, "Durable 消费者关闭后订阅列表: {}, 持久保留判定: {}", subsAfterDClose, phase2Pass);

                // 清理
                try {
                    tlqcnAdmin.topics().deleteSubscription(autoDeleteTopic, durableSub, true);
                } catch (Exception ignored) {
                }

                long duration = scope.elapsedMs();
                boolean pass = phase1Pass && phase2Pass;
                String summary = String.format("自动删除订阅验证%s: NonDurable自动删除=%s, Durable持久保留=%s",
                        pass ? "通过" : "未达预期", phase1Pass, phase2Pass);

                return scope.verdict(pass, summary,
                        "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(ndConsumer, "NdConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(dConsumer, "DConsumer", log, FUNCTION_TEST);
            }
        });
    }

    public Map<String, Object> subscribeTypeParams() {
        int n = fc().getConsumerNum();
        return Map.of("consumerNum", n > 1 ? n : 2);
    }
}
