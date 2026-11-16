package com.tongtech.cntest.controller;

import com.tongtech.cntest.config.TlqcnProperties;
import com.tongtech.cntest.runner.TestRunnerService;
import com.tongtech.cntest.service.api.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 测试参数与用例开关配置控制器
 */
@Slf4j
@RestController
@RequestMapping("/api/config")
public class TestConfigController {

    private final TlqcnProperties tlqcnProperties;
    private final TestRunnerService testRunnerService;
    private final FunctionTestService functionTestService;
    private final RotTestService rotTestService;
    private final KotTestService kotTestService;
    private final MotTestService motTestService;
    private final AotTestService aotTestService;
    private final JmsTestService jmsTestService;
    private final PerfTestService perfTestService;

    @Autowired
    public TestConfigController(TlqcnProperties tlqcnProperties,
                                TestRunnerService testRunnerService,
                                FunctionTestService functionTestService,
                                RotTestService rotTestService,
                                KotTestService kotTestService,
                                MotTestService motTestService,
                                AotTestService aotTestService,
                                JmsTestService jmsTestService,
                                PerfTestService perfTestService) {
        this.tlqcnProperties = tlqcnProperties;
        this.testRunnerService = testRunnerService;
        this.functionTestService = functionTestService;
        this.rotTestService = rotTestService;
        this.kotTestService = kotTestService;
        this.motTestService = motTestService;
        this.aotTestService = aotTestService;
        this.jmsTestService = jmsTestService;
        this.perfTestService = perfTestService;
    }

    /**
     * 获取当前生效的完整配置
     */
    @GetMapping
    public ResponseEntity<TlqcnProperties> getConfig() {
        return ResponseEntity.ok(tlqcnProperties);
    }

    /**
     * 更新全局/模块配置（内存即时生效）
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> updateConfig(@RequestBody TlqcnProperties newConfig) {
        if (newConfig == null) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "配置不能为空"));
        }

        // 安全合并连接配置
        if (newConfig.getClient() != null) {
            TlqcnProperties.Client targetClient = tlqcnProperties.getClient();
            if (targetClient == null) {
                tlqcnProperties.setClient(newConfig.getClient());
            } else {
                TlqcnProperties.Client srcClient = newConfig.getClient();
                if (srcClient.getServiceUrl() != null && !srcClient.getServiceUrl().isBlank()) {
                    targetClient.setServiceUrl(srcClient.getServiceUrl().trim());
                }
                if (srcClient.getServiceHttpUrl() != null && !srcClient.getServiceHttpUrl().isBlank()) {
                    targetClient.setServiceHttpUrl(srcClient.getServiceHttpUrl().trim());
                }
                if (srcClient.getFailoverConfig() != null) {
                    TlqcnProperties.FailoverConfig targetFc = targetClient.getFailoverConfig();
                    TlqcnProperties.FailoverConfig srcFc = srcClient.getFailoverConfig();
                    if (targetFc == null) {
                        targetClient.setFailoverConfig(srcFc);
                    } else {
                        if (srcFc.getPrimaryUrl() != null && !srcFc.getPrimaryUrl().isBlank()) {
                            targetFc.setPrimaryUrl(srcFc.getPrimaryUrl().trim());
                        }
                        if (srcFc.getPrimaryHttpUrl() != null && !srcFc.getPrimaryHttpUrl().isBlank()) {
                            targetFc.setPrimaryHttpUrl(srcFc.getPrimaryHttpUrl().trim());
                        }
                        if (srcFc.getSecondaryUrl() != null && !srcFc.getSecondaryUrl().isBlank()) {
                            targetFc.setSecondaryUrl(srcFc.getSecondaryUrl().trim());
                        }
                        if (srcFc.getSecondaryHttpUrl() != null && !srcFc.getSecondaryHttpUrl().isBlank()) {
                            targetFc.setSecondaryHttpUrl(srcFc.getSecondaryHttpUrl().trim());
                        }
                        if (srcFc.getCheckTopic() != null && !srcFc.getCheckTopic().isBlank()) {
                            targetFc.setCheckTopic(srcFc.getCheckTopic().trim());
                        }
                    }
                }
                if (srcClient.getAuthentication() != null) {
                    targetClient.setAuthentication(srcClient.getAuthentication());
                }
            }
        }

        // 安全合并功能测试配置
        if (newConfig.getFunctionTestConfig() != null) {
            TlqcnProperties.FunctionTestConfig targetFc = tlqcnProperties.getFunctionTestConfig();
            TlqcnProperties.FunctionTestConfig srcFc = newConfig.getFunctionTestConfig();
            if (targetFc == null) {
                tlqcnProperties.setFunctionTestConfig(srcFc);
            } else {
                if (srcFc.getTopic() != null && !srcFc.getTopic().isBlank()) targetFc.setTopic(srcFc.getTopic().trim());
                if (srcFc.getMsgNum() > 0) targetFc.setMsgNum(srcFc.getMsgNum());
                if (srcFc.getTopicPartitionNum() > 0) targetFc.setTopicPartitionNum(srcFc.getTopicPartitionNum());
                if (srcFc.getConsumerNum() > 0) targetFc.setConsumerNum(srcFc.getConsumerNum());
                if (srcFc.getPublicKeyPath() != null && !srcFc.getPublicKeyPath().isBlank()) targetFc.setPublicKeyPath(srcFc.getPublicKeyPath().trim());
                if (srcFc.getPrivateKeyPath() != null && !srcFc.getPrivateKeyPath().isBlank()) targetFc.setPrivateKeyPath(srcFc.getPrivateKeyPath().trim());
            }
        }

        // 安全合并各协议测试配置
        if (newConfig.getRotTestConfig() != null) {
            TlqcnProperties.RotTestConfig target = tlqcnProperties.getRotTestConfig();
            TlqcnProperties.RotTestConfig src = newConfig.getRotTestConfig();
            if (target == null) {
                tlqcnProperties.setRotTestConfig(src);
            } else {
                if (src.getUrl() != null && !src.getUrl().isBlank()) target.setUrl(src.getUrl().trim());
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getMsgNum() > 0) target.setMsgNum(src.getMsgNum());
                if (src.getProducerGroup() != null && !src.getProducerGroup().isBlank()) target.setProducerGroup(src.getProducerGroup().trim());
                if (src.getConsumerGroup() != null && !src.getConsumerGroup().isBlank()) target.setConsumerGroup(src.getConsumerGroup().trim());
                if (src.getTag() != null) target.setTag(src.getTag().trim());
            }
        }
        if (newConfig.getAotTestConfig() != null) {
            TlqcnProperties.AotTestConfig target = tlqcnProperties.getAotTestConfig();
            TlqcnProperties.AotTestConfig src = newConfig.getAotTestConfig();
            if (target == null) {
                tlqcnProperties.setAotTestConfig(src);
            } else {
                if (src.getUrl() != null && !src.getUrl().isBlank()) target.setUrl(src.getUrl().trim());
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getMsgNum() > 0) target.setMsgNum(src.getMsgNum());
                if (src.getVirtualHost() != null && !src.getVirtualHost().isBlank()) target.setVirtualHost(src.getVirtualHost().trim());
                if (src.getExchangeName() != null && !src.getExchangeName().isBlank()) target.setExchangeName(src.getExchangeName().trim());
                if (src.getQueueName() != null && !src.getQueueName().isBlank()) target.setQueueName(src.getQueueName().trim());
                if (src.getRoutingKeys() != null) target.setRoutingKeys(src.getRoutingKeys().trim());
            }
        }
        if (newConfig.getKotTestConfig() != null) {
            TlqcnProperties.KotTestConfig target = tlqcnProperties.getKotTestConfig();
            TlqcnProperties.KotTestConfig src = newConfig.getKotTestConfig();
            if (target == null) {
                tlqcnProperties.setKotTestConfig(src);
            } else {
                if (src.getUrl() != null && !src.getUrl().isBlank()) target.setUrl(src.getUrl().trim());
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getMsgNum() > 0) target.setMsgNum(src.getMsgNum());
            }
        }
        if (newConfig.getMotTestConfig() != null) {
            TlqcnProperties.MotTestConfig target = tlqcnProperties.getMotTestConfig();
            TlqcnProperties.MotTestConfig src = newConfig.getMotTestConfig();
            if (target == null) {
                tlqcnProperties.setMotTestConfig(src);
            } else {
                if (src.getUrl() != null && !src.getUrl().isBlank()) target.setUrl(src.getUrl().trim());
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getMsgNum() > 0) target.setMsgNum(src.getMsgNum());
                if (src.getQos() >= 0) target.setQos(src.getQos());
            }
        }
        if (newConfig.getJmsTestConfig() != null) {
            TlqcnProperties.JmsTestConfig target = tlqcnProperties.getJmsTestConfig();
            TlqcnProperties.JmsTestConfig src = newConfig.getJmsTestConfig();
            if (target == null) {
                tlqcnProperties.setJmsTestConfig(src);
            } else {
                if (src.getBrokerServiceUrl() != null && !src.getBrokerServiceUrl().isBlank()) target.setBrokerServiceUrl(src.getBrokerServiceUrl().trim());
                if (src.getWebServiceUrl() != null && !src.getWebServiceUrl().isBlank()) target.setWebServiceUrl(src.getWebServiceUrl().trim());
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getMsgNum() > 0) target.setMsgNum(src.getMsgNum());
            }
        }
        if (newConfig.getPerfParamConfigs() != null) {
            TlqcnProperties.PerfParamConfig target = tlqcnProperties.getPerfParamConfigs();
            TlqcnProperties.PerfParamConfig src = newConfig.getPerfParamConfigs();
            if (target == null) {
                tlqcnProperties.setPerfParamConfigs(src);
            } else {
                if (src.getTopic() != null && !src.getTopic().isBlank()) target.setTopic(src.getTopic().trim());
                if (src.getTestTimePerCase() > 0) target.setTestTimePerCase(src.getTestTimePerCase());
                if (src.getLogInterval() > 0) target.setLogInterval(src.getLogInterval());
                if (src.getS2cRtThresholdMs() > 0) target.setS2cRtThresholdMs(src.getS2cRtThresholdMs());
            }
        }

        // 统一刷新所有测试服务与用例元数据状态
        functionTestService.refreshParams();
        rotTestService.refreshParams();
        kotTestService.refreshParams();
        motTestService.refreshParams();
        aotTestService.refreshParams();
        jmsTestService.refreshParams();
        perfTestService.refreshParams();
        testRunnerService.refreshAllCaseParams();

        // 将最新配置持久化回写至 application.yml 文件
        persistPropertiesToYamlFiles(tlqcnProperties);

        log.info("【配置更新】已成功更新测试配置、同步至各协议服务并持久化至 application.yml");
        return ResponseEntity.ok(Collections.singletonMap("message", "配置更新并已持久化成功"));
    }

    /**
     * 单独切换某个用例开关
     */
    @PostMapping("/case-switch")
    public ResponseEntity<Map<String, Object>> updateCaseSwitch(@RequestBody Map<String, Object> payload) {
        String caseKey = (String) payload.get("caseKey");
        Boolean enabled = (Boolean) payload.get("enabled");
        if (caseKey == null || enabled == null) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "caseKey 与 enabled 不能为空"));
        }

        TlqcnProperties.FunctionTestConfig fc = tlqcnProperties.getFunctionTestConfig();
        if (fc != null) {
            switch (caseKey) {
                case "syncSendTest": fc.setEnabledSyncSendTest(enabled); break;
                case "asyncSendTest": fc.setEnabledAsyncSendTest(enabled); break;
                case "onewaySendTest": fc.setEnabledOnewaySendTest(enabled); break;
                case "subscribeTypeTest": fc.setEnabledSubscribeTypeTest(enabled); break;
                case "messageFilterTest": fc.setEnabledMessageFilterTest(enabled); break;
                case "messageSeekTest": fc.setEnabledMessageSeekTest(enabled); break;
                case "broadcastConsumeTest": fc.setEnabledBroadcastConsumeTest(enabled); break;
                case "messageTtlTest": fc.setEnabledMessageTtlTest(enabled); break;
                case "deadLetterQueueTest": fc.setEnabledDeadLetterQueueTest(enabled); break;
                case "consumerRetryTest": fc.setEnabledConsumerRetryTest(enabled); break;
                case "delayMessageTest": fc.setEnabledDelayMessageTest(enabled); break;
                case "multiDelayConcurrentTest": fc.setEnabledMultiDelayConcurrentTest(enabled); break;
                case "scheduledMessageTest": fc.setEnabledScheduledMessageTest(enabled); break;
                case "messageOrderTest": fc.setEnabledMessageOrderTest(enabled); break;
                case "partitionOrderTest": fc.setEnabledPartitionOrderTest(enabled); break;
                case "orderMessageRetryTest": fc.setEnabledOrderMessageRetryTest(enabled); break;
                case "gmMessageTest": fc.setEnabledGmMessageTest(enabled); break;
                case "gmTlsTest": fc.setEnabledGmTlsTest(enabled); break;
                case "messagePriorityTest": fc.setEnabledMessagePriorityTest(enabled); break;
                case "failoverTest": fc.setEnabledFailoverTest(enabled); break;
                case "transactionTest": fc.setEnabledTransactionTest(enabled); break;
                case "transactionRollbackTest": fc.setEnabledTransactionRollbackTest(enabled); break;
                case "messageIdempotentTest": fc.setEnabledMessageIdempotentTest(enabled); break;
                case "batchSendTest": fc.setEnabledBatchSendTest(enabled); break;
                case "manualAckTest": fc.setEnabledManualAckTest(enabled); break;
                case "autoDeleteSubTest": fc.setEnabledAutoDeleteSubTest(enabled); break;
                case "maxMessageSizeRejectTest": fc.setEnabledMaxMessageSizeRejectTest(enabled); break;
                case "backpressureTest": fc.setEnabledBackpressureTest(enabled); break;
            }
        }

        TlqcnProperties.RotTestConfig rc = tlqcnProperties.getRotTestConfig();
        if (rc != null) {
            switch (caseKey) {
                case "rotSyncSendTest": rc.setEnabledSyncSendTest(enabled); break;
                case "rotAsyncSendTest": rc.setEnabledAsyncSendTest(enabled); break;
                case "rotOnewaySendTest": rc.setEnabledOnewaySendTest(enabled); break;
                case "rotConsumerPullTest": rc.setEnabledConsumerPullTest(enabled); break;
                case "rotConsumerPushTest": rc.setEnabledConsumerPushTest(enabled); break;
            }
        }

        TlqcnProperties.AotTestConfig ac = tlqcnProperties.getAotTestConfig();
        if (ac != null) {
            switch (caseKey) {
                case "aotDefaultExchangeTest": 
                    ac.setEnabledDefaultExchangeTest(enabled);
                    ac.setEnabledDefaulExchangeTest(enabled);
                    break;
                case "aotDirectExchangeTest": ac.setEnabledDirectExchangeTest(enabled); break;
                case "aotFanoutExchangeTest": ac.setEnabledFanoutExchangeTest(enabled); break;
                case "aotTopicExchangeTest": ac.setEnabledTopicExchangeTest(enabled); break;
            }
        }

        TlqcnProperties.KotTestConfig kc = tlqcnProperties.getKotTestConfig();
        if (kc != null) {
            switch (caseKey) {
                case "kotSyncSendTest": kc.setEnabledSyncSendTest(enabled); break;
                case "kotSimpleConsumerTest": kc.setEnabledSimpleConsumerTest(enabled); break;
            }
        }

        TlqcnProperties.MotTestConfig mc = tlqcnProperties.getMotTestConfig();
        if (mc != null) {
            if ("motSimpleTest".equals(caseKey)) {
                mc.setEnabledSimpleTest(enabled);
            }
        }

        TlqcnProperties.JmsTestConfig jc = tlqcnProperties.getJmsTestConfig();
        if (jc != null) {
            switch (caseKey) {
                case "jms1P2PTest": jc.setEnabledJms1P2PTest(enabled); break;
                case "jms1PubSubTest": jc.setEnabledJms1PubSubTest(enabled); break;
                case "jms2P2PTest": jc.setEnabledJms2P2PTest(enabled); break;
                case "jms2PubSubTest": jc.setEnabledJms2PubSubTest(enabled); break;
            }
        }

        TlqcnProperties.PerfParamConfig pc = tlqcnProperties.getPerfParamConfigs();
        if (pc != null) {
            switch (caseKey) {
                case "perfSyncTest": pc.setEnablePerfSyncTest(enabled); break;
                case "perfAsyncTest": pc.setEnablePerfAsyncTest(enabled); break;
                case "perfS2cTest": pc.setEnablePerfS2cTest(enabled); break;
                case "perfTxTest": pc.setEnablePerfTxTest(enabled); break;
            }
        }

        testRunnerService.refreshCaseEnabledStatus();

        String yamlSwitchKey = resolveCaseSwitchYamlKey(caseKey);
        if (yamlSwitchKey != null) {
            persistCaseSwitchToYamlFiles(yamlSwitchKey, enabled);
        }

        return ResponseEntity.ok(Collections.singletonMap("message", "用例开关已更新并持久化"));
    }

    private void persistPropertiesToYamlFiles(TlqcnProperties props) {
        if (props == null) return;
        Map<String, String> updates = new LinkedHashMap<>();

        if (props.getClient() != null) {
            TlqcnProperties.Client c = props.getClient();
            if (c.getServiceUrl() != null) updates.put("tlqcn.client.service-url", c.getServiceUrl());
            if (c.getServiceHttpUrl() != null) updates.put("tlqcn.client.service-http-url", c.getServiceHttpUrl());
            if (c.getFailoverConfig() != null) {
                TlqcnProperties.FailoverConfig fc = c.getFailoverConfig();
                if (fc.getPrimaryUrl() != null) updates.put("tlqcn.client.failover-config.primary-url", fc.getPrimaryUrl());
                if (fc.getPrimaryHttpUrl() != null) updates.put("tlqcn.client.failover-config.primary-http-url", fc.getPrimaryHttpUrl());
                if (fc.getSecondaryUrl() != null) updates.put("tlqcn.client.failover-config.secondary-url", fc.getSecondaryUrl());
                if (fc.getSecondaryHttpUrl() != null) updates.put("tlqcn.client.failover-config.secondary-http-url", fc.getSecondaryHttpUrl());
            }
        }

        if (props.getFunctionTestConfig() != null) {
            TlqcnProperties.FunctionTestConfig fc = props.getFunctionTestConfig();
            if (fc.getTopic() != null) updates.put("tlqcn.function-test-config.topic", fc.getTopic());
            updates.put("tlqcn.function-test-config.msg-num", String.valueOf(fc.getMsgNum()));
            updates.put("tlqcn.function-test-config.consumer-num", String.valueOf(fc.getConsumerNum()));
            updates.put("tlqcn.function-test-config.topic-partition-num", String.valueOf(fc.getTopicPartitionNum()));
        }

        if (props.getRotTestConfig() != null) {
            TlqcnProperties.RotTestConfig rot = props.getRotTestConfig();
            if (rot.getUrl() != null) updates.put("tlqcn.rot-test-config.url", rot.getUrl());
            if (rot.getTopic() != null) updates.put("tlqcn.rot-test-config.topic", rot.getTopic());
            updates.put("tlqcn.rot-test-config.msg-num", String.valueOf(rot.getMsgNum()));
        }

        if (props.getAotTestConfig() != null) {
            TlqcnProperties.AotTestConfig aot = props.getAotTestConfig();
            if (aot.getUrl() != null) updates.put("tlqcn.aot-test-config.url", aot.getUrl());
            if (aot.getVirtualHost() != null) updates.put("tlqcn.aot-test-config.virtual-host", aot.getVirtualHost());
            if (aot.getUsername() != null) updates.put("tlqcn.aot-test-config.username", aot.getUsername());
            if (aot.getPassword() != null) updates.put("tlqcn.aot-test-config.password", aot.getPassword());
            if (aot.getTopic() != null) updates.put("tlqcn.aot-test-config.topic", aot.getTopic());
            updates.put("tlqcn.aot-test-config.msg-num", String.valueOf(aot.getMsgNum()));
            if (aot.getExchangeName() != null) updates.put("tlqcn.aot-test-config.exchange-name", aot.getExchangeName());
            if (aot.getQueueName() != null) updates.put("tlqcn.aot-test-config.queue-name", aot.getQueueName());
        }

        if (props.getKotTestConfig() != null) {
            TlqcnProperties.KotTestConfig kot = props.getKotTestConfig();
            if (kot.getUrl() != null) updates.put("tlqcn.kot-test-config.url", kot.getUrl());
            if (kot.getTopic() != null) updates.put("tlqcn.kot-test-config.topic", kot.getTopic());
            updates.put("tlqcn.kot-test-config.msg-num", String.valueOf(kot.getMsgNum()));
        }

        if (props.getMotTestConfig() != null) {
            TlqcnProperties.MotTestConfig mot = props.getMotTestConfig();
            if (mot.getUrl() != null) updates.put("tlqcn.mot-test-config.url", mot.getUrl());
            if (mot.getTopic() != null) updates.put("tlqcn.mot-test-config.topic", mot.getTopic());
            updates.put("tlqcn.mot-test-config.msg-num", String.valueOf(mot.getMsgNum()));
            updates.put("tlqcn.mot-test-config.qos", String.valueOf(mot.getQos()));
        }

        if (props.getJmsTestConfig() != null) {
            TlqcnProperties.JmsTestConfig jms = props.getJmsTestConfig();
            if (jms.getBrokerServiceUrl() != null) updates.put("tlqcn.jms-test-config.broker-service-url", jms.getBrokerServiceUrl());
            if (jms.getWebServiceUrl() != null) updates.put("tlqcn.jms-test-config.web-service-url", jms.getWebServiceUrl());
            if (jms.getTopic() != null) updates.put("tlqcn.jms-test-config.topic", jms.getTopic());
            updates.put("tlqcn.jms-test-config.msg-num", String.valueOf(jms.getMsgNum()));
        }

        if (props.getPerfParamConfigs() != null) {
            TlqcnProperties.PerfParamConfig perf = props.getPerfParamConfigs();
            if (perf.getTopic() != null) updates.put("tlqcn.perf-param-configs.topic", perf.getTopic());
            updates.put("tlqcn.perf-param-configs.test-time-per-case", String.valueOf(perf.getTestTimePerCase()));
            updates.put("tlqcn.perf-param-configs.log-interval", String.valueOf(perf.getLogInterval()));
            if (perf.getS2cRtThresholdMs() > 0) {
                updates.put("tlqcn.perf-param-configs.s2c-rt-threshold-ms", String.valueOf(perf.getS2cRtThresholdMs()));
            }
        }

        // 查找并更新源码与运行时的 application.yml
        java.io.File[] candidateFiles = new java.io.File[] {
            new java.io.File("src/main/resources/application.yml"),
            new java.io.File("target/classes/application.yml"),
            new java.io.File("application.yml"),
            new java.io.File("config/application.yml"),
            new java.io.File("resources-application/application.yml")
        };
        for (java.io.File file : candidateFiles) {
            if (file.exists() && file.isFile()) {
                com.tongtech.cntest.utils.YamlConfigHelper.updateYamlFile(file, updates);
            }
        }
    }

    private void persistCaseSwitchToYamlFiles(String yamlKey, boolean enabled) {
        Map<String, String> updates = Collections.singletonMap(yamlKey, String.valueOf(enabled));
        java.io.File[] candidateFiles = new java.io.File[] {
            new java.io.File("src/main/resources/application.yml"),
            new java.io.File("target/classes/application.yml"),
            new java.io.File("application.yml"),
            new java.io.File("config/application.yml"),
            new java.io.File("resources-application/application.yml")
        };
        for (java.io.File file : candidateFiles) {
            if (file.exists() && file.isFile()) {
                com.tongtech.cntest.utils.YamlConfigHelper.updateYamlFile(file, updates);
            }
        }
    }

    private String resolveCaseSwitchYamlKey(String caseKey) {
        return switch (caseKey) {
            case "syncSendTest" -> "tlqcn.function-test-config.enabled-sync-send-test";
            case "asyncSendTest" -> "tlqcn.function-test-config.enabled-async-send-test";
            case "onewaySendTest" -> "tlqcn.function-test-config.enabled-oneway-send-test";
            case "subscribeTypeTest" -> "tlqcn.function-test-config.enabled-subscribe-type-test";
            case "messageFilterTest" -> "tlqcn.function-test-config.enabled-message-filter-test";
            case "messageSeekTest" -> "tlqcn.function-test-config.enabled-message-seek-test";
            case "broadcastConsumeTest" -> "tlqcn.function-test-config.enabled-broadcast-consume-test";
            case "messageTtlTest" -> "tlqcn.function-test-config.enabled-message-ttl-test";
            case "deadLetterQueueTest" -> "tlqcn.function-test-config.enabled-dead-letter-queue-test";
            case "consumerRetryTest" -> "tlqcn.function-test-config.enabled-consumer-retry-test";
            case "delayMessageTest" -> "tlqcn.function-test-config.enabled-delay-message-test";
            case "multiDelayConcurrentTest" -> "tlqcn.function-test-config.enabled-multi-delay-concurrent-test";
            case "scheduledMessageTest" -> "tlqcn.function-test-config.enabled-scheduled-message-test";
            case "messageOrderTest" -> "tlqcn.function-test-config.enabled-message-order-test";
            case "partitionOrderTest" -> "tlqcn.function-test-config.enabled-partition-order-test";
            case "orderMessageRetryTest" -> "tlqcn.function-test-config.enabled-order-message-retry-test";
            case "gmMessageTest" -> "tlqcn.function-test-config.enabled-gm-message-test";
            case "gmTlsTest" -> "tlqcn.function-test-config.enabled-gm-tls-test";
            case "messagePriorityTest" -> "tlqcn.function-test-config.enabled-message-priority-test";
            case "failoverTest" -> "tlqcn.function-test-config.enabled-failover-test";
            case "transactionTest" -> "tlqcn.function-test-config.enabled-transaction-test";
            case "transactionRollbackTest" -> "tlqcn.function-test-config.enabled-transaction-rollback-test";
            case "messageIdempotentTest" -> "tlqcn.function-test-config.enabled-message-idempotent-test";
            case "batchSendTest" -> "tlqcn.function-test-config.enabled-batch-send-test";
            case "manualAckTest" -> "tlqcn.function-test-config.enabled-manual-ack-test";
            case "autoDeleteSubTest" -> "tlqcn.function-test-config.enabled-auto-delete-sub-test";
            case "maxMessageSizeRejectTest" -> "tlqcn.function-test-config.enabled-max-message-size-reject-test";
            case "backpressureTest" -> "tlqcn.function-test-config.enabled-backpressure-test";

            case "rotSyncSendTest" -> "tlqcn.rot-test-config.enabled-sync-send-test";
            case "rotAsyncSendTest" -> "tlqcn.rot-test-config.enabled-async-send-test";
            case "rotOnewaySendTest" -> "tlqcn.rot-test-config.enabled-oneway-send-test";
            case "rotConsumerPullTest" -> "tlqcn.rot-test-config.enabled-consumer-pull-test";
            case "rotConsumerPushTest" -> "tlqcn.rot-test-config.enabled-consumer-push-test";

            case "aotDefaultExchangeTest" -> "tlqcn.aot-test-config.enabled-defaul-exchange-test";
            case "aotDirectExchangeTest" -> "tlqcn.aot-test-config.enabled-direct-exchange-test";
            case "aotFanoutExchangeTest" -> "tlqcn.aot-test-config.enabled-fanout-exchange-test";
            case "aotTopicExchangeTest" -> "tlqcn.aot-test-config.enabled-topic-exchange-test";

            case "kotSyncSendTest" -> "tlqcn.kot-test-config.enabled-sync-send-test";
            case "kotSimpleConsumerTest" -> "tlqcn.kot-test-config.enabled-simple-consumer-test";

            case "motSimpleTest" -> "tlqcn.mot-test-config.enabled-simple-test";

            case "jms1P2PTest" -> "tlqcn.jms-test-config.enabled-jms1-p2p-test";
            case "jms1PubSubTest" -> "tlqcn.jms-test-config.enabled-jms1-pub-sub-test";
            case "jms2P2PTest" -> "tlqcn.jms-test-config.enabled-jms2-p2p-test";
            case "jms2PubSubTest" -> "tlqcn.jms-test-config.enabled-jms2-pub-sub-test";

            case "perfSyncTest" -> "tlqcn.perf-param-configs.enable-perf-sync-test";
            case "perfAsyncTest" -> "tlqcn.perf-param-configs.enable-perf-async-test";
            case "perfS2cTest" -> "tlqcn.perf-param-configs.enable-perf-s2c-test";
            case "perfTxTest" -> "tlqcn.perf-param-configs.enable-perf-tx-test";
            default -> null;
        };
    }
}

