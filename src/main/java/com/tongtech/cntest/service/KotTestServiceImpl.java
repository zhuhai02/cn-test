package com.tongtech.cntest.service;

import com.tongtech.cntest.runner.CaseParams;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.service.api.KotTestService;
import com.tongtech.cntest.utils.TestLogHelper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Kafka 协议用例。每个用例自建 producer / consumer，用例结束后关闭；参数全部来自 {@link CaseParams}。
 */
@Service
public class KotTestServiceImpl implements KotTestService {
    private static final Logger log = LoggerFactory.getLogger("PROTOCOL_TEST_LOGGER");

    private static final Marker PROTOCOL_TEST = MarkerFactory.getMarker("PROTOCOL_TEST");

    private static final int CONSUME_TIMEOUT_MS = 15000;

    private static Properties producerProps(String url) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, url);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        // 关闭幂等性，避免 INIT_PRODUCER_ID 请求失败
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, false);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        return props;
    }

    private static Properties consumerProps(String url, String groupId) {
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, url);
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        // 手动同步提交保证可靠性
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        return props;
    }

    @Override
    @TestCase(key = "kotSyncSendTest", name = "Kafka 原生同步发送", category = CaseCategory.KOT, poc = "POC 4.5",
            desc = "KafkaProducer 同步发送 Record 并校验 RecordMetadata", switchKey = "enabled-sync-send-test", params = {
        @Param(key = "url", cfg = "tlqcn.kot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.kot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.kot-test-config.msg-num") })
    public void syncSendTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "KOT-1", "Kafka协议-同步发送", "syncSendTest", p.asMap());

        int sendOk = 0;
        Set<Integer> partitions = new TreeSet<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(url))) {
            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 2, "创建 KafkaProducer 并按 Key 哈希同步发送 " + msgNum + " 条消息...");

            for (int i = 0; i < msgNum; i++) {
                String key = "key_sync_" + (i % 3);
                String msgStr = "Kafka协议同步发送消息[key=" + key + "]，num:" + i + ",time:" + System.currentTimeMillis();
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, msgStr);
                RecordMetadata metadata = producer.send(record).get();
                sendOk++;
                partitions.add(metadata.partition());
                TestLogHelper.logSend(log, PROTOCOL_TEST, i + 1, msgNum,
                        metadata.partition() + "@" + metadata.offset(), msgStr, "key=" + key + ", topic=" + metadata.topic());
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && sendOk == msgNum;
            String summary = String.format("Kafka同步发送验证%s: 发送成功=%d/%d, 分区覆盖=%s",
                    pass ? "通过" : "未达预期", sendOk, msgNum, partitions);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "KOT-1", "Kafka协议-同步发送", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "KOT-1", "Kafka协议-同步发送", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "kafka协议同步发送测试失败，topic：<{}>", topic, e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "KOT-1", "Kafka协议-同步发送", false,
                    "执行异常: " + e, null);
        }
    }

    @Override
    @TestCase(key = "kotSimpleConsumerTest", name = "Kafka 原生拉取消费", category = CaseCategory.KOT, poc = "POC 4.6",
            desc = "KafkaConsumer poll 循环消费消息并提交 offset", switchKey = "enabled-simple-consumer-test", params = {
        @Param(key = "url", cfg = "tlqcn.kot-test-config.url"),
        @Param(key = "topic", cfg = "tlqcn.kot-test-config.topic"),
        @Param(key = "msgNum", cfg = "tlqcn.kot-test-config.msg-num") })
    public void simpleConsumerTest(CaseParams p) {
        String url = p.getString("url", "");
        String topic = p.getString("topic", "");
        int msgNum = p.getInt("msgNum", 0);
        long start = System.currentTimeMillis();
        // 固定消费组 + 每批次指纹：组位点可跨轮次延续，历史消息靠指纹过滤，不再每轮生成新消费组
        String batchTag = "kot_" + UUID.randomUUID().toString().substring(0, 8);
        Map<String, Object> params = new LinkedHashMap<>(p.asMap());
        params.put("batchTag", batchTag);
        TestLogHelper.logCaseStart(log, PROTOCOL_TEST, "KOT-2", "Kafka协议-生产与消费", "simpleConsumerTest", params);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(
                     consumerProps(url, "kot-group-" + topic.replaceAll("[^A-Za-z0-9._-]", "_")));
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(url))) {

            TestLogHelper.logStep(log, PROTOCOL_TEST, 1, 3, "启动 KafkaConsumer 订阅 Topic 并等待分区协同分配...");
            consumer.subscribe(Collections.singletonList(topic));

            // 等待 Rebalance 分区分配完成，避免先发后收因组初始化丢失消息
            int waitCount = 0;
            while (consumer.assignment().isEmpty() && waitCount < 15) {
                consumer.poll(Duration.ofMillis(200));
                waitCount++;
            }
            log.info(PROTOCOL_TEST, "Kafka 消费者已分配分区: {}", consumer.assignment());

            TestLogHelper.logStep(log, PROTOCOL_TEST, 2, 3, "生产 " + msgNum + " 条携带指纹 <" + batchTag + "> 的测试消息...");
            Set<Integer> sentPartitions = new TreeSet<>();
            for (int j = 0; j < msgNum; j++) {
                String key = "key_" + (j % 3);
                String msgStr = String.format("Kafka协议测试消息[%s],num:%d,time:%d", batchTag, j, System.currentTimeMillis());
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, msgStr);
                RecordMetadata metadata = producer.send(record).get();
                sentPartitions.add(metadata.partition());
                TestLogHelper.logSend(log, PROTOCOL_TEST, j + 1, msgNum,
                        metadata.partition() + "@" + metadata.offset(), msgStr, "key=" + key);
            }

            TestLogHelper.logStep(log, PROTOCOL_TEST, 3, 3, "拉取消息、校验批次指纹并同步提交位点...");
            AtomicInteger consumeCount = new AtomicInteger(0);
            Set<Integer> recvPartitions = Collections.synchronizedSet(new TreeSet<>());
            long deadline = System.currentTimeMillis() + CONSUME_TIMEOUT_MS;

            while (consumeCount.get() < msgNum && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.value() != null && record.value().contains(batchTag)) {
                        int c = consumeCount.incrementAndGet();
                        recvPartitions.add(record.partition());
                        TestLogHelper.logReceive(log, PROTOCOL_TEST, c, msgNum, "KafkaConsumer",
                                record.partition() + "@" + record.offset(), record.value(), "key=" + record.key());
                    } else {
                        log.debug(PROTOCOL_TEST, "跳过历史残留或异构消息: offset={}", record.offset());
                    }
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }

            long duration = System.currentTimeMillis() - start;
            boolean pass = msgNum > 0 && consumeCount.get() == msgNum;
            String summary = String.format("Kafka生产消费验证%s: 发送=%d, 批次指纹消费=%d, 分区覆盖=(生产:%s, 消费:%s)",
                    pass ? "通过" : "未达预期", msgNum, consumeCount.get(), sentPartitions, recvPartitions);

            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "KOT-2", "Kafka协议-生产与消费", pass, summary, "耗时: " + duration + "ms");
            TestLogHelper.logCaseEnd(log, PROTOCOL_TEST, "KOT-2", "Kafka协议-生产与消费", pass, duration);
        } catch (Exception e) {
            log.error(PROTOCOL_TEST, "kafka协议简单消费测试失败", e);
            TestLogHelper.logVerdict(log, PROTOCOL_TEST, "KOT-2", "Kafka协议-生产与消费", false,
                    "执行异常: " + e, null);
        }
    }
}
