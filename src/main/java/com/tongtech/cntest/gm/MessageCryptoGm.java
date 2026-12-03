package com.tongtech.cntest.gm;

import com.tencent.kona.crypto.KonaCryptoProvider;
import com.tencent.kona.pkix.KonaPKIXProvider;
import com.tencent.kona.pkix.PKIXUtils;
import com.tongtech.tlqcn.client.api.CryptoKeyReader;
import com.tongtech.tlqcn.client.api.EncryptionKeyInfo;
import com.tongtech.tlqcn.client.api.MessageCrypto;
import com.tongtech.tlqcn.client.api.TlqcnClientException;
import com.tongtech.tlqcn.shade.com.google.common.cache.CacheBuilder;
import com.tongtech.tlqcn.shade.com.google.common.cache.CacheLoader;
import com.tongtech.tlqcn.shade.com.google.common.cache.LoadingCache;
import com.tongtech.tlqcn.shade.com.tongtech.tlqcn.common.api.proto.EncryptionKeys;
import com.tongtech.tlqcn.shade.com.tongtech.tlqcn.common.api.proto.KeyValue;
import com.tongtech.tlqcn.shade.com.tongtech.tlqcn.common.api.proto.MessageMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.security.*;
import java.security.spec.InvalidKeySpecException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class MessageCryptoGm implements MessageCrypto<MessageMetadata, MessageMetadata> {
    private static final Logger log = LoggerFactory.getLogger(MessageCryptoGm.class);
    private static final String keyAlgo = "EC";
    private static final String SM2 = "SM2";
    private static final String SM3 = "SM3";
    private static final String SM4 = "SM4";
    private static final String CRYPTO_PROVIDER_NAME = "KonaCrypto";
    private static final String PKIX_PROVIDER_NAME = "KonaPKIX";
    private static final String SM4GCM = "SM4/GCM/NoPadding";
    private static final String logCtx = "国密加解密";
    private Cipher cipher;
    private final ConcurrentHashMap<String, EncryptionKeyInfo> encryptedDataKeyMap = new ConcurrentHashMap<>();
    private SecretKey dataKey;
    private final LoadingCache<ByteBuffer, SecretKey> dataKeyCache;
    MessageDigest digest;
    private static KeyGenerator keyGenerator;
    private static final int tagLen = 128;
    private byte[] iv = new byte[12];
    private static final SecureRandom secureRandom;

    public MessageCryptoGm(boolean isProducer) {
        this.dataKeyCache = CacheBuilder.newBuilder().expireAfterAccess(4L, TimeUnit.HOURS).build(new CacheLoader<ByteBuffer, SecretKey>() {
            public SecretKey load(ByteBuffer key) {
                return null;
            }
        });

        try {
            this.cipher = Cipher.getInstance(SM4GCM, CRYPTO_PROVIDER_NAME);
            if (!isProducer) {
                this.digest = MessageDigest.getInstance(SM3, CRYPTO_PROVIDER_NAME);
                this.dataKey = null;
                return;
            }

            keyGenerator = KeyGenerator.getInstance(SM4, CRYPTO_PROVIDER_NAME);
        } catch (NoSuchProviderException | NoSuchPaddingException | NoSuchAlgorithmException e) {
            this.cipher = null;
            log.error("{} MessageCrypto 实例化失败 {}", logCtx, e.getMessage());
        }

        this.dataKey = keyGenerator.generateKey();
    }

    public synchronized void addPublicKeyCipher(Set<String> keyNames, CryptoKeyReader keyReader) throws TlqcnClientException.CryptoException {
        this.dataKey = keyGenerator.generateKey();

        for(String key : keyNames) {
            this.addPublicKeyCipher(key, keyReader);
        }

    }

    private void addPublicKeyCipher(String keyName, CryptoKeyReader keyReader) throws TlqcnClientException.CryptoException {
        if (keyName != null && keyReader != null) {
            EncryptionKeyInfo keyInfo = keyReader.getPublicKey(keyName, null);

            PublicKey pubKey;
            try {
                pubKey = this.loadPublicKey(keyInfo.getKey());
            } catch (Exception e) {
                String msg = "国密加解密加载public key失败 " + keyName + ". " + e.getMessage();
                log.error(msg);
                throw new TlqcnClientException.CryptoException(msg);
            }

            Cipher dataKeyCipher;

            byte[] encryptedKey;
            try {
                dataKeyCipher = Cipher.getInstance(SM2, CRYPTO_PROVIDER_NAME);
                dataKeyCipher.init(1, pubKey);
                encryptedKey = dataKeyCipher.doFinal(this.dataKey.getEncoded());
            } catch (BadPaddingException | NoSuchAlgorithmException | NoSuchProviderException | NoSuchPaddingException | InvalidKeyException | IllegalBlockSizeException e) {
                log.error("{} Failed to encrypt data key {}. {}", logCtx, keyName, e.getMessage());
                throw new TlqcnClientException.CryptoException(e.getMessage());
            }

            EncryptionKeyInfo eki = new EncryptionKeyInfo(encryptedKey, keyInfo.getMetadata());
            this.encryptedDataKeyMap.put(keyName, eki);
        } else {
            throw new TlqcnClientException.CryptoException("Keyname or KeyReader is null");
        }
    }

    private PublicKey loadPublicKey(byte[] keyBytes) throws TlqcnClientException.CryptoException {
        try {
            return PKIXUtils.getPublicKey(keyAlgo, new String(keyBytes));
        } catch (InvalidKeySpecException | NoSuchAlgorithmException e) {
            log.error("{} 获取publicKey出现异常 {}", logCtx, e.getMessage());
            throw new TlqcnClientException.CryptoException(e.getMessage());
        }
    }

    private PrivateKey loadPrivateKey(byte[] keyBytes) throws TlqcnClientException.CryptoException {
        try {
            return PKIXUtils.getPrivateKey(keyAlgo, new String(keyBytes));
        } catch (InvalidKeySpecException | NoSuchAlgorithmException e) {
            log.error("{} 获取privateKey出现异常 {}", logCtx, e.getMessage());
            throw new TlqcnClientException.CryptoException(e.getMessage());
        }
    }

    public boolean removeKeyCipher(String keyName) {
        if (keyName == null) {
            return false;
        } else {
            this.encryptedDataKeyMap.remove(keyName);
            return true;
        }
    }

    public synchronized void encrypt(Set<String> encKeys, CryptoKeyReader keyReader, Supplier<MessageMetadata> messageMetadataBuilderSupplier, ByteBuffer payload, ByteBuffer outBuffer) throws TlqcnClientException {
        MessageMetadata msgMetadata = messageMetadataBuilderSupplier.get();
        if (encKeys.isEmpty()) {
            outBuffer.put(payload);
            outBuffer.flip();
        } else {
            msgMetadata.clearEncryptionKeys();

            for(String keyName : encKeys) {
                if (this.encryptedDataKeyMap.get(keyName) == null) {
                    this.addPublicKeyCipher(keyName, keyReader);
                }

                EncryptionKeyInfo keyInfo = this.encryptedDataKeyMap.get(keyName);
                if (keyInfo != null) {
                    if (keyInfo.getMetadata() != null && !keyInfo.getMetadata().isEmpty()) {
                        EncryptionKeys encKey = msgMetadata.addEncryptionKey().setKey(keyName).setValue(keyInfo.getKey());
                        keyInfo.getMetadata().forEach((key, value) -> encKey.addMetadata().setKey(key).setValue(value));
                    } else {
                        msgMetadata.addEncryptionKey().setKey(keyName).setValue(keyInfo.getKey());
                    }
                } else {
                    log.error("{} 根据keyName：{} 没找到对应的公钥.", logCtx, keyName);
                }
            }

            secureRandom.nextBytes(this.iv);
            GCMParameterSpec gcmParam = new GCMParameterSpec(128, this.iv);
            msgMetadata.setEncryptionParam(this.iv);

            try {
                this.cipher.init(1, this.dataKey, gcmParam);
                int maxLength = this.cipher.getOutputSize(payload.remaining());
                if (outBuffer.remaining() < maxLength) {
                    throw new IllegalArgumentException("Outbuffer没有足够的可用空间");
                } else {
                    int bytesStored = this.cipher.doFinal(payload, outBuffer);
                    outBuffer.flip();
                    outBuffer.limit(bytesStored);
                }
            } catch (BadPaddingException | InvalidKeyException | ShortBufferException | InvalidAlgorithmParameterException | IllegalBlockSizeException e) {
                log.error("{} 消息加密出现异常. {}", logCtx, e.getMessage());
                throw new TlqcnClientException.CryptoException(e.getMessage());
            }
        }
    }

    public int getMaxOutputSize(int inputLen) {
        return inputLen + Math.max(inputLen, 512);
    }

    public boolean decrypt(Supplier<MessageMetadata> messageMetadataSupplier, ByteBuffer payload, ByteBuffer outBuffer, CryptoKeyReader keyReader) {
        MessageMetadata msgMetadata = messageMetadataSupplier.get();
        if (this.dataKey != null && this.getKeyAndDecryptData(msgMetadata, payload, outBuffer)) {
            return true;
        } else {
            List<EncryptionKeys> encKeys = msgMetadata.getEncryptionKeysList();
            EncryptionKeys encKeyInfo = encKeys.stream().filter((kbv) -> {
                byte[] encDataKey = kbv.getValue();
                List<KeyValue> encKeyMeta = kbv.getMetadatasList();
                return this.decryptDataKey(kbv.getKey(), encDataKey, encKeyMeta, keyReader);
            }).findFirst().orElse(null);
            return encKeyInfo != null && this.dataKey != null && this.getKeyAndDecryptData(msgMetadata, payload, outBuffer);
        }
    }

    private boolean decryptDataKey(String keyName, byte[] encryptedDataKey, List<KeyValue> encKeyMeta, CryptoKeyReader keyReader) {
        Map<String, String> keyMeta = new HashMap<>();
        encKeyMeta.forEach((kv) -> keyMeta.put(kv.getKey(), kv.getValue()));
        EncryptionKeyInfo keyInfo = keyReader.getPrivateKey(keyName, keyMeta);

        PrivateKey privateKey;
        try {
            privateKey = this.loadPrivateKey(keyInfo.getKey());
            if (privateKey == null) {
                log.error("{} 加载私钥失败 {}.", logCtx, keyName);
                return false;
            }
        } catch (Exception e) {
            log.error("{} 无法解密data key {} 来解密消息 {}", logCtx, keyName, e.getMessage());
            return false;
        }

        Cipher dataKeyCipher;
        byte[] dataKeyValue;
        byte[] keyDigest;

        try {
            dataKeyCipher = Cipher.getInstance(SM2, CRYPTO_PROVIDER_NAME);
            dataKeyCipher.init(2, privateKey);
            dataKeyValue = dataKeyCipher.doFinal(encryptedDataKey);
            keyDigest = this.digest.digest(encryptedDataKey);
        } catch (BadPaddingException | NoSuchAlgorithmException | NoSuchProviderException | NoSuchPaddingException | InvalidKeyException | IllegalBlockSizeException e) {
            log.error("{} 无法解密 data key {} 来解密消息 {}", logCtx, keyName, e.getMessage());
            return false;
        }

        this.dataKey = new SecretKeySpec(dataKeyValue, SM4);
        this.dataKeyCache.put(ByteBuffer.wrap(keyDigest), this.dataKey);
        return true;
    }

    private boolean getKeyAndDecryptData(MessageMetadata msgMetadata, ByteBuffer payload, ByteBuffer targetBuffer) {
        List<EncryptionKeys> encKeys = msgMetadata.getEncryptionKeysList();

        for (EncryptionKeys encKey : encKeys) {
            byte[] msgDataKey = encKey.getValue();
            byte[] keyDigest = this.digest.digest(msgDataKey);
            SecretKey storedSecretKey = this.dataKeyCache.getIfPresent(ByteBuffer.wrap(keyDigest));
            if (storedSecretKey != null) {
                if (this.decryptData(storedSecretKey, msgMetadata, payload, targetBuffer)) {
                    return true;
                }
            } else {
                log.debug("{} 解密数据失败或数据密钥不在缓存中。程序将尝试刷新缓存，以获取正确的数据密钥或数据", logCtx);
            }
        }

        return false;
    }

    private boolean decryptData(SecretKey dataKeySecret, MessageMetadata msgMetadata, ByteBuffer payload, ByteBuffer targetBuffer) {
        this.iv = msgMetadata.getEncryptionParam();
        GCMParameterSpec gcmParams = new GCMParameterSpec(128, this.iv);

        try {
            this.cipher.init(2, dataKeySecret, gcmParams);
            int maxLength = this.cipher.getOutputSize(payload.remaining());
            if (targetBuffer.remaining() < maxLength) {
                throw new IllegalArgumentException("Target buffer size is too small");
            } else {
                int decryptedSize = this.cipher.doFinal(payload, targetBuffer);
                targetBuffer.flip();
                targetBuffer.limit(decryptedSize);
                return true;
            }
        } catch (InvalidAlgorithmParameterException | IllegalBlockSizeException | BadPaddingException | ShortBufferException | InvalidKeyException e) {
            log.error("{} 消息解密失败 {}", logCtx, e.getMessage());
            return false;
        }
    }

    static {
        if (Security.getProvider(CRYPTO_PROVIDER_NAME) == null) {
            Security.addProvider(new KonaCryptoProvider());
        }

        if (Security.getProvider(PKIX_PROVIDER_NAME) == null) {
            Security.addProvider(new KonaPKIXProvider());
        }

        SecureRandom rand;

        try {
            rand = SecureRandom.getInstance("NativePRNGNonBlocking");
        } catch (NoSuchAlgorithmException var2) {
            rand = new SecureRandom();
        }

        secureRandom = rand;
        secureRandom.nextBytes(new byte[12]);
    }
}