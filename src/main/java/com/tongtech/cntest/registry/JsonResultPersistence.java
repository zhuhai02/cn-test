package com.tongtech.cntest.registry;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.tongtech.cntest.config.TlqcnProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * JSON 文件落盘实现：&lt;tlqcn.runner.result-dir&gt;/results.json，临时文件 + 原子替换
 */
@Slf4j
@Component
public class JsonResultPersistence implements ResultPersistence {

    private static final String FILE_NAME = "results.json";

    private final ObjectMapper objectMapper;
    private final Path file;

    @Autowired
    public JsonResultPersistence(TlqcnProperties tlqcnProperties) {
        String dir = (tlqcnProperties != null && tlqcnProperties.getRunner() != null
                && tlqcnProperties.getRunner().getResultDir() != null
                && !tlqcnProperties.getRunner().getResultDir().isBlank())
                        ? tlqcnProperties.getRunner().getResultDir().trim()
                        : "results";
        this.objectMapper = new ObjectMapper()
                .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS)
                .enable(SerializationFeature.INDENT_OUTPUT);
        this.file = Path.of(dir).toAbsolutePath().normalize().resolve(FILE_NAME);
        try {
            Files.createDirectories(file.getParent());
        } catch (IOException e) {
            log.warn("[结果落盘] 创建目录失败: {} - {}", file.getParent(), e.getMessage());
        }
    }

    public Path getFile() {
        return file;
    }

    @Override
    public synchronized void save(Snapshot snapshot) {
        Path tmp = null;
        try {
            Files.createDirectories(file.getParent());
            tmp = Files.createTempFile(file.getParent(), FILE_NAME + ".", ".tmp");
            objectMapper.writeValue(tmp.toFile(), snapshot);
            try {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException atomicEx) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
            tmp = null;
        } catch (IOException e) {
            throw new IllegalStateException("结果落盘失败: " + e.getMessage(), e);
        } finally {
            if (tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                }
            }
        }
    }

    @Override
    public Snapshot load() {
        if (!Files.exists(file)) {
            return null;
        }
        try {
            byte[] bytes = Files.readAllBytes(file);
            if (bytes.length == 0) {
                return null;
            }
            return objectMapper.readValue(new String(bytes, StandardCharsets.UTF_8), Snapshot.class);
        } catch (Exception e) {
            log.warn("[结果落盘] 读取失败，忽略已落盘结果: {} - {}", file, e.getMessage());
            return null;
        }
    }
}
