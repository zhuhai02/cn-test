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
    private final RotTestService rotTestService;
    private final KotTestService kotTestService;
    private final MotTestService motTestService;
    private final AotTestService aotTestService;
    private final JmsTestService jmsTestService;

    @Autowired
    public TestConfigController(TlqcnProperties tlqcnProperties,
                                TestRunnerService testRunnerService,
                                RotTestService rotTestService,
                                KotTestService kotTestService,
                                MotTestService motTestService,
                                AotTestService aotTestService,
                                JmsTestService jmsTestService) {
        this.tlqcnProperties = tlqcnProperties;
        this.testRunnerService = testRunnerService;
        this.rotTestService = rotTestService;
        this.kotTestService = kotTestService;
        this.motTestService = motTestService;
        this.aotTestService = aotTestService;
        this.jmsTestService = jmsTestService;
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
                target.setS2cRtThresholdMs(Math.max(0.0, src.getS2cRtThresholdMs()));
            }
        }

        // 统一刷新所有测试服务与用例元数据状态
        // 原生功能与压测用例在每次执行时通过 CaseParams 读取配置，无需在此刷新
        rotTestService.refreshParams();
        kotTestService.refreshParams();
        motTestService.refreshParams();
        aotTestService.refreshParams();
        jmsTestService.refreshParams();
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

        // 开关路径由 @TestCase.switchKey 推导：统一写配置对象并按 yml 键持久化
        if (testRunnerService.getCaseMeta(caseKey) == null) {
            return ResponseEntity.badRequest().body(Collections.singletonMap("message", "未注册的用例: " + caseKey));
        }
        String yamlPath = testRunnerService.setCaseSwitch(caseKey, enabled);
        testRunnerService.refreshCaseEnabledStatus();
        if (yamlPath != null) {
            persistCaseSwitchToYamlFiles(yamlPath, enabled);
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
}
