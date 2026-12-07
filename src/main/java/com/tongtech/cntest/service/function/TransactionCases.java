package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
import com.tongtech.cntest.utils.CaseTemplate;
import com.tongtech.cntest.utils.TestLogHelper;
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
import com.tongtech.cntest.runner.CaseParams;
import org.springframework.stereotype.Component;

/**
 * 事务与幂等：事务提交、事务回滚、消息幂等。
 */
@Component
public class TransactionCases extends FunctionTestSupport {
    @Autowired
    public TransactionCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 3.11 事务消息测试 (Commit 提交)
    // ====================================================================================
    @TestCase(key = "transactionTest", name = "事务消息提交测试", category = CaseCategory.FUNCTION, order = 290, poc = "POC 3.11",
            desc = "开启两阶段事务生产，成功 commit 后消费端可见", switchKey = "enabled-transaction-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic") })
    public void transactionTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String txBase = baseTopic + (baseTopic.endsWith("_tx") ? "" : "_tx");
        String inputTopic = txBase + "_in";
        String outputTopicOne = txBase + "_out1";
        String outputTopicTwo = txBase + "_out2";
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("inputTopic", inputTopic);
        params.put("outputTopics", outputTopicOne + ", " + outputTopicTwo);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.11", "事务消息-二阶段提交Commit", "transactionTest", params, scope -> {

            clearAndCreateTopic(inputTopic);
            clearAndCreateTopic(outputTopicOne);
            clearAndCreateTopic(outputTopicTwo);
            TlqcnClient client = null;
            Producer<String> inProd = null;
            Producer<String> out1Prod = null;
            Producer<String> out2Prod = null;
            Consumer<String> inCons = null;
            Consumer<String> out1Cons = null;
            Consumer<String> out2Cons = null;
            try {
                scope.step(1, 3, "构建启用事务能力的客户端与收发端...");
                client = buildTransactionClient();

                inProd = client.newProducer(Schema.STRING).topic(inputTopic).create();
                out1Prod = client.newProducer(Schema.STRING).topic(outputTopicOne).create();
                out2Prod = client.newProducer(Schema.STRING).topic(outputTopicTwo).create();

                inCons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(inputTopic)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();
                out1Cons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(outputTopicOne)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();
                out2Cons = client.newConsumer(Schema.STRING).subscriptionName("sub").topic(outputTopicTwo)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                scope.step(2, 3, "发送源消息，开启事务，在事务中生产输出消息并确认输入消息...");
                String inPayload = "Hello TongLINK/Q-CN Transaction!";
                MessageId inSendId = inProd.send(inPayload);
                scope.send(1, 1, inSendId, inPayload, "事务输入源消息");
                Message<String> inMsg = inCons.receive(5, TimeUnit.SECONDS);
                if (inMsg == null) {
                    return scope.fail("超时未收到事务输入源消息", "耗时: " + scope.elapsedMs() + "ms");
                }
                scope.receive(1, 1, "tx_in_consumer", inMsg.getMessageId(), inMsg.getValue(),
                        "收到事务输入源消息");

                Transaction txn = client.newTransaction().withTransactionTimeout(10, TimeUnit.SECONDS).build()
                        .get(15, TimeUnit.SECONDS);
                log.info(FUNCTION_TEST, "   [开启事务] TxnID<{}>", txn.getTxnID());

                MessageId out1SendId = out1Prod.newMessage(txn).value("Output1 via Txn").send();
                scope.send(1, 2, out1SendId, "Output1 via Txn", "事务内发送至out1");
                MessageId out2SendId = out2Prod.newMessage(txn).value("Output2 via Txn").send();
                scope.send(2, 2, out2SendId, "Output2 via Txn", "事务内发送至out2");
                inCons.acknowledgeAsync(inMsg.getMessageId(), txn).get(15, TimeUnit.SECONDS);

                log.info(FUNCTION_TEST, "   [提交事务] 执行 txn.commit()...");
                txn.commit().get(15, TimeUnit.SECONDS);

                scope.step(3, 3, "校验事务提交后两个输出主题均成功收到已确认消息...");
                Message<String> out1Msg = out1Cons.receive(5, TimeUnit.SECONDS);
                Message<String> out2Msg = out2Cons.receive(5, TimeUnit.SECONDS);
                if (out1Msg != null) {
                    out1Cons.acknowledge(out1Msg);
                    scope.receive(1, 1, "tx_out1_consumer", out1Msg.getMessageId(),
                            out1Msg.getValue(), "事务提交后out1确认接收");
                }
                if (out2Msg != null) {
                    out2Cons.acknowledge(out2Msg);
                    scope.receive(1, 1, "tx_out2_consumer", out2Msg.getMessageId(),
                            out2Msg.getValue(), "事务提交后out2确认接收");
                }

                boolean pass = (out1Msg != null) && (out2Msg != null);
                long duration = scope.elapsedMs();
                String summary = String.format("事务Commit验证%s: Output1收到=%s, Output2收到=%s",
                        pass ? "通过" : "未达预期", out1Msg != null, out2Msg != null);

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(inProd, "InProducer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(out1Prod, "Out1Producer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(out2Prod, "Out2Producer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(inCons, "InConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(out1Cons, "Out1Consumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(out2Cons, "Out2Consumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(client, "TxnClient", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.12 事务消息测试 (Rollback 回滚)
    // ====================================================================================
    @TestCase(key = "transactionRollbackTest", name = "事务消息回滚测试", category = CaseCategory.FUNCTION, order = 300, poc = "POC 3.12",
            desc = "开启两阶段事务生产，执行 abort 回滚后消费端不可见", switchKey = "enabled-transaction-rollback-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic") })
    public void transactionRollbackTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String txTopic = baseTopic + (baseTopic.endsWith("_tx_rollback") ? "" : "_tx_rollback");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", txTopic);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.12", "事务消息-事务回滚Abort", "transactionRollbackTest", params, scope -> {

            clearAndCreateTopic(txTopic);
            TlqcnClient client = null;
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "构建事务客户端与消费者...");
                client = buildTransactionClient();
                consumer = client.newConsumer(Schema.STRING)
                        .topic(txTopic)
                        .consumerName("tx_rollback_consumer")
                        .subscriptionName("tx_rollback_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = client.newProducer(Schema.STRING).topic(txTopic).create();

                scope.step(2, 3, "开启事务发送半消息，随后执行 txn.abort() 显式回滚...");
                Transaction txn = client.newTransaction().withTransactionTimeout(30, TimeUnit.SECONDS).build()
                        .get(15, TimeUnit.SECONDS);
                String txRollbackPayload = "tx-rollback-msg";
                MessageId rollbackMsgId = producer.newMessage(txn).value(txRollbackPayload).send();
                scope.send(1, 1, rollbackMsgId, txRollbackPayload, "事务内半消息(待回滚)");
                log.info(FUNCTION_TEST, "已发送事务半消息，执行 abort() 废弃事务<{}>...", txn.getTxnID());
                txn.abort().get(15, TimeUnit.SECONDS);

                scope.step(3, 3, "消费端等待拉取，断言回滚半消息对业务绝对不可见且消费链路健康...");
                Message<String> receivedMsg = consumer.receive(6, TimeUnit.SECONDS);
                boolean rollbackInvisible = (receivedMsg == null);
                boolean healthControlPass = false;
                if (rollbackInvisible) {
                    String probePayload = "tx-rollback-health-probe-" + System.currentTimeMillis();
                    producer.send(probePayload);
                    Message<String> probeMsg = consumer.receive(5, TimeUnit.SECONDS);
                    if (probeMsg != null && probePayload.equals(probeMsg.getValue())) {
                        consumer.acknowledge(probeMsg);
                        healthControlPass = true;
                    }
                }

                long duration = scope.elapsedMs();
                boolean pass = rollbackInvisible && healthControlPass;
                String summary = pass
                        ? "事务回滚验证通过: 事务Abort后半消息不可见，且对照普通消息正常消费"
                        : (!rollbackInvisible
                                ? "事务回滚验证失败: 消费端意外收到了已回滚的消息: " + receivedMsg.getValue()
                                : "事务回滚验证失败: 消费端健康对照消息未能接收，消费链路异常");

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "TxRollbackConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "TxRollbackProducer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(client, "TxRollbackClient", log, FUNCTION_TEST);
            }
        });
    }

    // ====================================================================================
    // 3.26 消息可靠性-消息幂等去重测试
    // ====================================================================================
    @TestCase(key = "messageIdempotentTest", name = "消息幂等防重测试", category = CaseCategory.FUNCTION, order = 240, poc = "POC 3.26",
            desc = "基于 MessageKey 标识，模拟重复投递被业务层精准拦截", switchKey = "enabled-message-idempotent-test", timeoutSec = 120,
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic") })
    public void messageIdempotentTest(CaseParams p) {
        prepare(p);
        String baseTopic = getParamString("topic", topic);
        String idempotentTopic = baseTopic + (baseTopic.endsWith("_idempotent") ? "" : "_idempotent");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", idempotentTopic);
        CaseTemplate.run(log, FUNCTION_TEST, "POC-3.26", "消息可靠性-业务幂等去重", "messageIdempotentTest", params, scope -> {

            clearAndCreateTopic(idempotentTopic);
            Producer<String> producer = null;
            Consumer<String> consumer = null;
            try {
                scope.step(1, 3, "启动消费者...");
                consumer = tlqcnClient.newConsumer(Schema.STRING)
                        .topic(idempotentTopic)
                        .consumerName("idempotent_consumer")
                        .subscriptionName("idempotent_sub")
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

                producer = createProducer(idempotentTopic, Schema.STRING);
                List<String[]> messagesToSend = new ArrayList<>();
                messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-1" });
                messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-2-duplicate" });
                messagesToSend.add(new String[] { "BIZ_ORDER_1001", "order-1001-attempt-3-duplicate" });
                messagesToSend.add(new String[] { "BIZ_ORDER_1002", "order-1002-attempt-1" });
                messagesToSend.add(new String[] { "BIZ_ORDER_1002", "order-1002-attempt-2-duplicate" });
                messagesToSend.add(new String[] { "BIZ_ORDER_1003", "order-1003-attempt-1" });

                int totalSendCount = messagesToSend.size();
                int expectedUniqueBizCount = 3;
                int expectedDuplicateCount = totalSendCount - expectedUniqueBizCount;

                scope.step(2, 3, "发送 6 条消息 (涵盖 3 个唯一业务 Key，含多条重复投递)...");
                int sendIdx = 0;
                for (String[] pair : messagesToSend) {
                    sendIdx++;
                    MessageId mid = producer.newMessage().key(pair[0]).value(pair[1]).send();
                    scope.send(sendIdx, totalSendCount, mid, pair[1], "业务Key=" + pair[0]);
                }

                scope.step(3, 3, "消费端识别 MessageKey，执行防重表幂等去重拦截...");
                Set<String> processedBizKeys = new HashSet<>();
                int bizExecutedCount = 0;
                int duplicateIdentifiedCount = 0;

                for (int i = 0; i < totalSendCount; i++) {
                    Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
                    if (msg == null)
                        break;

                    String bizKey = msg.getKey();
                    if (processedBizKeys.contains(bizKey)) {
                        duplicateIdentifiedCount++;
                        scope.receive(i + 1, totalSendCount, "idempotent_consumer",
                                msg.getMessageId(), msg.getValue(), "【幂等拦截】重复Key=" + bizKey);
                    } else {
                        processedBizKeys.add(bizKey);
                        bizExecutedCount++;
                        scope.receive(i + 1, totalSendCount, "idempotent_consumer",
                                msg.getMessageId(), msg.getValue(), "【首次处理】业务Key=" + bizKey);
                    }
                    consumer.acknowledge(msg);
                }

                long duration = scope.elapsedMs();
                boolean pass = (bizExecutedCount == expectedUniqueBizCount)
                        && (duplicateIdentifiedCount == expectedDuplicateCount);
                String summary = String.format("消息幂等验证%s: 发送总数=%d, 期望唯一Key=%d, 实际业务执行=%d, 拦截重复投递=%d",
                        pass ? "通过" : "未达预期", totalSendCount, expectedUniqueBizCount, bizExecutedCount,
                        duplicateIdentifiedCount);

                return scope.verdict(pass, summary, "耗时: " + duration + "ms");
            } finally {
                TestLogHelper.safeClose(consumer, "IdempotentConsumer", log, FUNCTION_TEST);
                TestLogHelper.safeClose(producer, "IdempotentProducer", log, FUNCTION_TEST);
            }
        });
    }

    private TlqcnClient buildTransactionClient() throws TlqcnClientException {
        ClientBuilder builder = TlqcnClient.builder()
                .serviceUrl(serviceUrl)
                .enableTransaction(true);
        if (tlqcnProperties.getClient() != null && tlqcnProperties.getClient().getAuthentication() != null
                && tlqcnProperties.getClient().getAuthentication().isEnabled()
                && tlqcnProperties.getClient().getAuthentication().getToken() != null
                && !tlqcnProperties.getClient().getAuthentication().getToken().isBlank()) {
            builder.authentication(AuthenticationFactory.token(tlqcnProperties.getClient().getAuthentication().getToken()));
        }
        return builder.build();
    }
}
