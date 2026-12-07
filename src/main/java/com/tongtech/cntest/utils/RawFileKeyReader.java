package com.tongtech.cntest.utils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import com.tongtech.tlqcn.client.api.CryptoKeyReader;
import com.tongtech.tlqcn.client.api.EncryptionKeyInfo;
import com.tongtech.tlqcn.client.api.TlqcnClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RawFileKeyReader implements CryptoKeyReader {
    private static final Logger log = LoggerFactory.getLogger(RawFileKeyReader.class);

    private final String publicKeyFile;
    private final String privateKeyFile;

    public RawFileKeyReader(String pubKeyFile, String privKeyFile) throws TlqcnClientException {
        this.publicKeyFile = pubKeyFile != null ? pubKeyFile.trim() : "";
        this.privateKeyFile = privKeyFile != null ? privKeyFile.trim() : "";
    }

    /** 检查密钥文件是否可读（优先文件系统路径，其次 classpath 资源） */
    public static boolean isReadable(String path) {
        if (path == null || path.isBlank()) {
            return false;
        }
        String trimmed = path.trim();
        if (Files.isReadable(Paths.get(trimmed))) {
            return true;
        }
        String cp = trimmed.startsWith("classpath:") ? trimmed.substring("classpath:".length()) : trimmed;
        if (cp.startsWith("/")) {
            cp = cp.substring(1);
        }
        return RawFileKeyReader.class.getClassLoader().getResource(cp) != null;
    }

    private static byte[] readKeyBytes(String path, String label) {
        if (path == null || path.isBlank()) {
            throw new IllegalStateException("国密" + label + "路径为空");
        }
        try {
            if (!path.startsWith("classpath:")) {
                Path filePath = Paths.get(path);
                if (Files.isReadable(filePath)) {
                    return Files.readAllBytes(filePath);
                }
            }
            String cp = path.startsWith("classpath:") ? path.substring("classpath:".length()) : path;
            if (cp.startsWith("/")) {
                cp = cp.substring(1);
            }
            try (InputStream in = RawFileKeyReader.class.getClassLoader().getResourceAsStream(cp)) {
                if (in != null) {
                    return in.readAllBytes();
                }
            }
            throw new IllegalStateException("未找到可读的国密" + label + "文件: " + path);
        } catch (IOException e) {
            log.error("读取国密{}失败: {}", label, path, e);
            throw new IllegalStateException("读取国密" + label + "失败 (" + path + "): " + e.getMessage(), e);
        }
    }

    @Override
    public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
        EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();
        keyInfo.setKey(readKeyBytes(publicKeyFile, "公钥"));
        return keyInfo;
    }

    @Override
    public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
        EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();
        keyInfo.setKey(readKeyBytes(privateKeyFile, "私钥"));
        return keyInfo;
    }
}
