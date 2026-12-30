package com.webhook.engine.security;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Objects;

/**
 * AES-256-GCM encryptor for protecting stored webhook signing secrets at rest.
 * Reuses a thread-local {@link Cipher} instance and clears it on error.
 */
public class SecretEncryptor {

    private static final String PREFIX = "enc:v1:";
    private static final int IV_LENGTH = 12;
    private static final int TAG_BITS = 128;
    private static final int MIN_COMBINED_LENGTH = IV_LENGTH + (TAG_BITS / 8);
    private static final ThreadLocal<Cipher> THREAD_LOCAL_CIPHER = ThreadLocal.withInitial(() -> {
        try {
            return Cipher.getInstance("AES/GCM/NoPadding");
        } catch (Exception e) {
            throw new IllegalStateException("AES/GCM/NoPadding unavailable", e);
        }
    });

    private final SecretKeySpec keySpec;
    private final SecureRandom secureRandom = new SecureRandom();

    public SecretEncryptor(String rawKey) {
        Objects.requireNonNull(rawKey, "rawKey must not be null");
        if (rawKey.isBlank()) {
            throw new IllegalArgumentException("rawKey must not be blank");
        }
        try {
            byte[] keyBytes = MessageDigest.getInstance("SHA-256")
                    .digest(rawKey.getBytes(StandardCharsets.UTF_8));
            this.keySpec = new SecretKeySpec(keyBytes, "AES");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to initialize AES key", e);
        }
    }

    public String encrypt(String plaintext) {
        if (plaintext == null) {
            return null;
        }
        try {
            byte[] iv = new byte[IV_LENGTH];
            secureRandom.nextBytes(iv);
            Cipher cipher = THREAD_LOCAL_CIPHER.get();
            cipher.init(Cipher.ENCRYPT_MODE, keySpec, new GCMParameterSpec(TAG_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));
            byte[] combined = new byte[iv.length + ciphertext.length];
            System.arraycopy(iv, 0, combined, 0, iv.length);
            System.arraycopy(ciphertext, 0, combined, iv.length, ciphertext.length);
            return PREFIX + Base64.getEncoder().encodeToString(combined);
        } catch (Exception e) {
            THREAD_LOCAL_CIPHER.remove();
            throw new IllegalStateException("Failed to encrypt secret", e);
        }
    }

    public String decrypt(String value) {
        if (value == null) {
            return null;
        }
        if (!value.startsWith(PREFIX)) {
            if (value.startsWith("enc:")) {
                throw new IllegalStateException("Unsupported secret encryption version");
            }
            return value;
        }
        try {
            byte[] combined = Base64.getDecoder().decode(value.substring(PREFIX.length()));
            if (combined.length < MIN_COMBINED_LENGTH) {
                throw new IllegalStateException("Encrypted secret payload is truncated");
            }
            Cipher cipher = THREAD_LOCAL_CIPHER.get();
            cipher.init(Cipher.DECRYPT_MODE, keySpec, new GCMParameterSpec(TAG_BITS, combined, 0, IV_LENGTH));
            byte[] plain = cipher.doFinal(combined, IV_LENGTH, combined.length - IV_LENGTH);
            return new String(plain, StandardCharsets.UTF_8);
        } catch (IllegalStateException e) {
            THREAD_LOCAL_CIPHER.remove();
            throw e;
        } catch (Exception e) {
            THREAD_LOCAL_CIPHER.remove();
            throw new IllegalStateException("Failed to decrypt secret", e);
        }
    }
}
