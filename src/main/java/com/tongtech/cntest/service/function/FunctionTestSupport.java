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
 * 原生功能用例的公共支撑：客户端/管理端持有与按地址变更重建、yml 配置 → 运行参数、用例级临时参数（{@link CaseParams}）、topic 清理与生产者创建。
 * 各用例类继承本类，方法签名 {@code void m(CaseParams p)}，首句调用 {@link #prepare(CaseParams)}。
 */
public abstract class FunctionTestSupport {
    protected static final Logger log = LoggerFactory.getLogger("FUNCTION_TEST_LOGGER");
    protected static final Marker FUNCTION_TEST = MarkerFactory.getMarker("FUNCTION_TEST");

    protected volatile TlqcnClient tlqcnClient;
    protected final TlqcnClient initialSpringClient;
    protected volatile TlqcnAdmin tlqcnAdmin;
    protected final TlqcnAdmin initialSpringAdmin;
    protected final TlqcnProperties tlqcnProperties;

    protected String topic;
    protected String publicKeyPath;
    protected String privateKeyPath;
    protected String serviceUrl;
    protected String serviceHttpUrl;
    protected boolean authEnabled;
    protected String authToken;
    protected int consumerNum = 1;
    protected int topicPartitionNum = 3;
    protected int msgNum = 10;
    protected volatile int ttlSec = 10;
    protected final Map<String, Object> customCaseParams = new ConcurrentHashMap<>();

    protected FunctionTestSupport(TlqcnClient tlqcnClient, TlqcnAdmin tlqcnAdmin,
            TlqcnProperties tlqcnProperties) {
        this.tlqcnClient = tlqcnClient;
        this.initialSpringClient = tlqcnClient;
        this.tlqcnAdmin = tlqcnAdmin;
        this.initialSpringAdmin = tlqcnAdmin;
        this.tlqcnProperties = tlqcnProperties;
        if (tlqcnProperties.getClient() != null) {
            this.serviceUrl = tlqcnProperties.getClient().getServiceUrl();
            this.serviceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
            if (tlqcnProperties.getClient().getAuthentication() != null) {
                this.authEnabled = tlqcnProperties.getClient().getAuthentication().isEnabled();
                this.authToken = tlqcnProperties.getClient().getAuthentication().getToken();
            }
        }
        refreshParams();
    }
    /** 本用例 bean 的名称，用于日志 */
    protected String beanName() {
        return getClass().getSimpleName();
    }

    /**
     * 用例入口：读取本次执行的生效参数（界面覆盖 + 默认值），再按当前 yml 配置刷新运行参数（含客户端地址变更重建）。
     * topic / msgNum / consumerNum / topicPartitionNum / ttlSec 若在参数中给出，则同步到字段，用例体可直接使用字段或 getParamXxx。
     */
    protected synchronized void prepare(CaseParams p) {
        customCaseParams.clear();
        if (p != null && p.asMap() != null) {
            customCaseParams.putAll(p.asMap());
        }
        refreshParams();
        this.topic = getParamString("topic", this.topic);
        this.msgNum = getParamInt("msgNum", this.msgNum);
        this.consumerNum = getParamInt("consumerNum", this.consumerNum);
        this.topicPartitionNum = getParamInt("topicPartitionNum", this.topicPartitionNum);
        this.ttlSec = getParamInt("ttlSec", this.ttlSec);
    }

    protected int getParamInt(String key, int defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        try {
            return Integer.parseInt(String.valueOf(v).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    protected long getParamLong(String key, long defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        try {
            return Long.parseLong(String.valueOf(v).trim());
        } catch (Exception e) {
            return defaultVal;
        }
    }

    protected String getParamString(String key, String defaultVal) {
        Object v = customCaseParams.get(key);
        if (v == null)
            return defaultVal;
        String s = String.valueOf(v).trim();
        return s.isEmpty() ? defaultVal : s;
    }

    protected TlqcnProperties.FunctionTestConfig fc() {
        return tlqcnProperties.getFunctionTestConfig() != null ? tlqcnProperties.getFunctionTestConfig()
                : new TlqcnProperties.FunctionTestConfig();
    }

    protected int fcMsgNum() {
        int n = fc().getMsgNum();
        return n <= 0 ? 10 : n;
    }

    protected synchronized void refreshParams() {
        if (tlqcnProperties.getFunctionTestConfig() != null) {
            this.topic = tlqcnProperties.getFunctionTestConfig().getTopic();
            this.publicKeyPath = tlqcnProperties.getFunctionTestConfig().getPublicKeyPath();
            this.privateKeyPath = tlqcnProperties.getFunctionTestConfig().getPrivateKeyPath();
            this.consumerNum = tlqcnProperties.getFunctionTestConfig().getConsumerNum();
            this.topicPartitionNum = tlqcnProperties.getFunctionTestConfig().getTopicPartitionNum();
            this.msgNum = tlqcnProperties.getFunctionTestConfig().getMsgNum();
        }
        if (tlqcnProperties.getClient() != null) {
            String newServiceUrl = tlqcnProperties.getClient().getServiceUrl();
            String newServiceHttpUrl = tlqcnProperties.getClient().getServiceHttpUrl();
            TlqcnProperties.Authentication auth = tlqcnProperties.getClient().getAuthentication();
            boolean newAuthEnabled = auth != null && auth.isEnabled();
            String newAuthToken = auth != null ? auth.getToken() : null;
            boolean authChanged = (newAuthEnabled != this.authEnabled) || !Objects.equals(newAuthToken, this.authToken);

            boolean clientOk = true;
            if (newServiceUrl != null && !newServiceUrl.isBlank()
                    && (!newServiceUrl.equals(this.serviceUrl) || authChanged)) {
                clientOk = rebuildTlqcnClient(newServiceUrl);
                if (clientOk) {
                    this.serviceUrl = newServiceUrl;
                }
            }
            boolean adminOk = true;
            if (newServiceHttpUrl != null && !newServiceHttpUrl.isBlank()
                    && (!newServiceHttpUrl.equals(this.serviceHttpUrl) || authChanged)) {
                adminOk = rebuildTlqcnAdmin(newServiceHttpUrl);
                if (adminOk) {
                    this.serviceHttpUrl = newServiceHttpUrl;
                }
            }
            if (authChanged && clientOk && adminOk) {
                this.authEnabled = newAuthEnabled;
                this.authToken = newAuthToken;
            }
        }
    }

    protected boolean rebuildTlqcnClient(String url) {
        try {
            log.info(FUNCTION_TEST, "检测到 TLQ-CN 集群连接地址或鉴权变更，重新构建 TlqcnClient: {}", url);
            com.tongtech.tlqcn.client.api.ClientBuilder builder = TlqcnClient.builder().serviceUrl(url.trim());
            TlqcnProperties.Authentication auth = tlqcnProperties.getClient().getAuthentication();
            if (auth != null && auth.isEnabled() && auth.getToken() != null && !auth.getToken().isBlank()) {
                builder.authentication(com.tongtech.tlqcn.client.api.AuthenticationFactory.token(auth.getToken()));
            }
            if (tlqcnProperties.getClient().getInThreads() != null) {
                builder.ioThreads(tlqcnProperties.getClient().getInThreads());
            }
            if (tlqcnProperties.getClient().getListenerThreads() != null) {
                builder.listenerThreads(tlqcnProperties.getClient().getListenerThreads());
            }
            TlqcnClient newClient = builder.build();
            TlqcnClient oldClient = this.tlqcnClient;
            this.tlqcnClient = newClient;
            if (oldClient != null && oldClient != initialSpringClient) {
                try {
                    oldClient.close();
                } catch (Exception ignored) {
                }
            }
            log.info(FUNCTION_TEST, "TlqcnClient 重建并连接成功: {}", url);
            return true;
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "重建 TlqcnClient 失败（保留原客户端以便下次重试）: {}", e.getMessage(), e);
            return false;
        }
    }

    protected boolean rebuildTlqcnAdmin(String httpUrl) {
        try {
            log.info(FUNCTION_TEST, "检测到 TLQ-CN HTTP 管理地址或鉴权变更，重新构建 TlqcnAdmin: {}", httpUrl);
            var adminBuilder = TlqcnAdmin.builder().serviceHttpUrl(httpUrl.trim());
            TlqcnProperties.Authentication auth = tlqcnProperties.getClient().getAuthentication();
            if (auth != null && auth.isEnabled() && auth.getToken() != null && !auth.getToken().isBlank()) {
                adminBuilder.authentication(com.tongtech.tlqcn.client.api.AuthenticationFactory.token(auth.getToken()));
            }
            TlqcnAdmin newAdmin = adminBuilder.build();
            TlqcnAdmin oldAdmin = this.tlqcnAdmin;
            this.tlqcnAdmin = newAdmin;
            if (oldAdmin != null && oldAdmin != initialSpringAdmin) {
                try {
                    oldAdmin.close();
                } catch (Exception ignored) {
                }
            }
            log.info(FUNCTION_TEST, "TlqcnAdmin 重建并连接成功: {}", httpUrl);
            return true;
        } catch (Exception e) {
            log.error(FUNCTION_TEST, "重建 TlqcnAdmin 失败（保留原管理端以便下次重试）: {}", e.getMessage(), e);
            return false;
        }
    }

    /**
     * 测试前清理并创建普通 topic
     */
    protected void clearAndCreateTopic(String topic) {
        try {
            tlqcnAdmin.topics().delete(topic, true);
            log.info(FUNCTION_TEST, "已删除 Topic<{}>", topic);
        } catch (Exception ignored) {
        }

        try {
            tlqcnAdmin.topics().createNonPartitionedTopic(topic);
            log.info(FUNCTION_TEST, "已创建非分区 Topic<{}>", topic);
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "创建 Topic<{}> 提示: {}", topic, e.getMessage());
        }
    }

    /**
     * 清理并创建指定分区数的 topic
     */
    protected void clearAndCreatePartitionedTopic(String topic, int partitionNum) {
        try {
            tlqcnAdmin.topics().deletePartitionedTopic(topic, true);
            log.info(FUNCTION_TEST, "已删除分区 Topic<{}>", topic);
        } catch (Exception ignored) {
        }

        try {
            tlqcnAdmin.topics().createPartitionedTopic(topic, partitionNum);
            log.info(FUNCTION_TEST, "已创建分区 Topic<{}>, 分区数<{}>", topic, partitionNum);
        } catch (Exception e) {
            log.warn(FUNCTION_TEST, "创建分区 Topic<{}> 提示: {}", topic, e.getMessage());
        }
    }

    protected <T> Producer<T> createProducer(String topic, Schema<T> schema) throws TlqcnClientException {
        return tlqcnClient.newProducer(schema)
                .topic(topic)
                .sendTimeout(5, TimeUnit.SECONDS)
                .create();
    }

    /**
     * 延迟/定时消息专用生产者：显式关闭 batching。客户端默认 batchingEnabled=true，
     * 而 broker 的延迟投递追踪器（DelayedDeliveryTracker）只对单条消息的 deliverAfter/deliverAt 生效，
     * 批消息会绕过延迟直接投递。
     */
    protected <T> Producer<T> createDelayProducer(String topic, Schema<T> schema) throws TlqcnClientException {
        return tlqcnClient.newProducer(schema)
                .topic(topic)
                .enableBatching(false)
                .sendTimeout(5, TimeUnit.SECONDS)
                .create();
    }

    protected static boolean isConsumerClosedException(Throwable e) {
        Throwable t = e;
        while (t != null) {
            String msg = t.getMessage();
            if (msg != null && (msg.contains("State: Closed") || msg.contains("Consumer not ready"))) {
                return true;
            }
            t = t.getCause();
        }
        return false;
    }

    /**
     * 容器销毁或服务卸载时释放动态构建的私有客户端与管理端
     */
    @PreDestroy
    public synchronized void destroy() {
        if (this.tlqcnClient != null && this.tlqcnClient != initialSpringClient) {
            try {
                this.tlqcnClient.close();
                log.info(FUNCTION_TEST, "" + beanName() + " 动态私有 TlqcnClient 已释放");
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "关闭私有 TlqcnClient 异常: {}", e.getMessage());
            }
        }
        if (this.tlqcnAdmin != null && this.tlqcnAdmin != initialSpringAdmin) {
            try {
                this.tlqcnAdmin.close();
                log.info(FUNCTION_TEST, "" + beanName() + " 动态私有 TlqcnAdmin 已释放");
            } catch (Exception e) {
                log.warn(FUNCTION_TEST, "关闭私有 TlqcnAdmin 异常: {}", e.getMessage());
            }
        }
    }
}
