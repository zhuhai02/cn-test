package com.tongtech.cntest.service.function;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.annotation.CaseCategory;
import com.tongtech.cntest.runner.annotation.Param;
import com.tongtech.cntest.runner.annotation.TestCase;
import com.tongtech.cntest.utils.PriorityUtil;
import com.tongtech.cntest.utils.RawFileKeyReader;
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
 * 国密：国密消息加解密、国密 TLS 通道（桩）。
 */
@Component
public class GmCases extends FunctionTestSupport {
    @Autowired
    public GmCases(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin, TlqcnProperties tlqcnProperties) {
        super(tlqcnClient, tlqcnAdmin, tlqcnProperties);
    }

    // ====================================================================================
    // 6.1 & 6.2 国密通信-SM4数据加密
    // ====================================================================================
    @TestCase(key = "gmMessageTest", name = "国密算法消息加解密", category = CaseCategory.FUNCTION, poc = "POC 6.1 & 6.2",
            desc = "基于 Kona Crypto SM2/SM4 算法的消息端到端加密与验签", switchKey = "enabled-gm-message-test",
            params = {
        @Param(key = "topic", cfg = "tlqcn.function-test-config.topic"),
        @Param(key = "publicKeyPath", cfg = "tlqcn.function-test-config.public-key-path"),
        @Param(key = "privateKeyPath", cfg = "tlqcn.function-test-config.private-key-path") })
    public void gmMessageTest(CaseParams p) {
        prepare(p);
        long start = System.currentTimeMillis();
        String pubKey = getParamString("publicKeyPath", publicKeyPath);
        String priKey = getParamString("privateKeyPath", privateKeyPath);
        String baseTopic = getParamString("topic", topic);
        String gmTopic = baseTopic + (baseTopic.endsWith("_gm") ? "" : "_gm");
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("topic", gmTopic);
        params.put("publicKeyPath", pubKey);
        params.put("privateKeyPath", priKey);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", "gmMessageTest", params);

        clearAndCreateTopic(gmTopic);
        Producer<String> producer = null;
        Consumer<String> consumer = null;
        try {
            TestLogHelper.logStep(log, FUNCTION_TEST, 1, 3, "校验国密公私钥文件并初始化加解密驱动...");
            boolean keysExist = pubKey != null && priKey != null
                    && new File(pubKey).exists() && new File(priKey).exists();

            if (!keysExist) {
                log.warn(FUNCTION_TEST, "未检测到指定的国密密钥文件: public={}, private={}", pubKey, priKey);
                log.warn(FUNCTION_TEST, "请配置 application.yml -> public-key-path / private-key-path 后运行完整SM4加解密验证");
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false,
                        "缺少有效的国密SM4密钥文件", "路径不存在");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, 0);
                return;
            }

            consumer = tlqcnClient.newConsumer(Schema.STRING)
                    .topic(gmTopic)
                    .subscriptionName("gmTest")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageCrypto(new MessageCryptoGm4Consumer())
                    .cryptoKeyReader(new RawFileKeyReader(pubKey, priKey))
                    .subscribe();

            producer = tlqcnClient.newProducer(Schema.STRING)
                    .topic(gmTopic)
                    .addEncryptionKey("key1")
                    .messageCrypto(new MessageCryptoGm4Producer())
                    .cryptoKeyReader(new RawFileKeyReader(pubKey, priKey))
                    .create();

            TestLogHelper.logStep(log, FUNCTION_TEST, 2, 3, "生产者透明SM4加密发送密文消息...");
            String originalPayload = "国密SM4机密业务报文-" + System.currentTimeMillis();
            MessageId sendId = producer.newMessage().value(originalPayload).send();
            TestLogHelper.logSend(log, FUNCTION_TEST, 1, 1, sendId, originalPayload, "SM4透明加密发送");

            TestLogHelper.logStep(log, FUNCTION_TEST, 3, 3, "消费端自动SM4解密并核验明文一致性...");
            Message<String> receive = consumer.receive(5, TimeUnit.SECONDS);

            long duration = System.currentTimeMillis() - start;
            if (receive != null) {
                consumer.acknowledge(receive);
                TestLogHelper.logReceive(log, FUNCTION_TEST, 1, 1, "GmConsumer",
                        receive.getMessageId(), receive.getValue(), "SM4透明解密成功");
                boolean pass = originalPayload.equals(receive.getValue());
                String summary = String.format("国密SM4加解密验证%s: 明文内容完全吻合: %s",
                        pass ? "通过" : "未达预期", receive.getValue());
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", pass, summary,
                        "耗时: " + duration + "ms");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", pass, duration);
            } else {
                TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, "未收到国密消息", "超时");
                TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false, duration);
            }
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "国密测试异常", e);
            TestLogHelper.logVerdict(log, FUNCTION_TEST, "POC-6.1 & 6.2", "国密通信-SM4数据加密", false,
                    "执行异常: " + e.getMessage(), null);
        } finally {
            TestLogHelper.safeClose(consumer, "GmConsumer", log, FUNCTION_TEST);
            TestLogHelper.safeClose(producer, "GmProducer", log, FUNCTION_TEST);
        }
    }

    // ====================================================================================
    // 6.3 国密通信-TLCP/TLS传输加密
    // ====================================================================================
    @TestCase(key = "gmTlsTest", name = "国密 TLS 传输通道", category = CaseCategory.FUNCTION, poc = "POC 6.3",
            desc = "基于 Kona SSL 国密 TLS 通道加密传输收发（当前为桩实现，记为 SKIPPED）", switchKey = "enabled-gm-tls-test",
            params = {
        @Param(key = "serviceUrl", cfg = "tlqcn.client.service-url") })
    public void gmTlsTest(CaseParams p) {
        prepare(p);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("serviceUrl", serviceUrl);
        TestLogHelper.logCaseStart(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", "gmTlsTest", params);

        TestLogHelper.logStep(log, FUNCTION_TEST, 1, 2, "检查服务端国密双证书通道 TLCP/TLS 服务端口...");
        boolean isGmSsl = serviceUrl != null && serviceUrl.startsWith("tlqcn+ssl://");
        log.info(FUNCTION_TEST, "当前通信协议地址: {}, 是否开启国密SSL通道: {}", serviceUrl, isGmSsl);

        TestLogHelper.logStep(log, FUNCTION_TEST, 2, 2, "国密链路握手与证书就绪性评估...");
        if (!isGmSsl) {
            // 当前为桩逻辑：未真正建立 TLCP 通道收发，不得记为通过
            String reason = "国密TLCP/TLS用例为桩实现: 需配置 tlqcn+ssl 服务地址与国密双证书环境后才能真实验证";
            TestLogHelper.logSkipped(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", reason);
            TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", false, 0);
            return;
        }
        String summary = "当前地址为 tlqcn+ssl，但尚未实现基于该通道的真实收发断言，按跳过处理";
        TestLogHelper.logSkipped(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", summary);
        TestLogHelper.logCaseEnd(log, FUNCTION_TEST, "POC-6.3", "国密通信-TLCP/TLS传输加密", false, 0);
    }
}
