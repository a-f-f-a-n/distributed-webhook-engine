package com.webhook.engine.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Signs and verifies webhook payloads using HMAC-SHA256 with a timestamp prefix
 * to prevent replay attacks (format: {@code t=<epochSeconds>,v1=<hexSignature>}).
 * Reuses a thread-local {@link Mac} and streams the timestamp/delimiter/payload directly
 * to avoid copying large payload strings.
 */
public class HmacSigner {

    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();
    private static final byte[] DOT = new byte[]{'.'};
    private static final ThreadLocal<Mac> THREAD_LOCAL_MAC = ThreadLocal.withInitial(() -> {
        try {
            return Mac.getInstance(HMAC_SHA256);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    });

    public SecretKeySpec createKeySpec(String secret) {
        Objects.requireNonNull(secret, "secret must not be null");
        if (secret.isEmpty()) {
            throw new IllegalArgumentException("secret must not be empty");
        }
        return new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_SHA256);
    }

    public String sign(String secret, Instant timestamp, String payload) {
        return sign(createKeySpec(secret), timestamp, payload);
    }

    public String sign(SecretKeySpec keySpec, Instant timestamp, String payload) {
        Objects.requireNonNull(keySpec, "keySpec must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        long epochSeconds = timestamp.getEpochSecond();
        String signatureHex = computeHmacHex(keySpec, epochSeconds, payload);
        return "t=" + epochSeconds + ",v1=" + signatureHex;
    }

    public boolean verify(String secret, String signatureHeader, String payload, Instant now, Duration tolerance) {
        if (secret == null || secret.isEmpty() || signatureHeader == null || payload == null || now == null || tolerance == null) {
            return false;
        }
        Long timestampSec = null;
        String v1Signature = null;

        for (String part : signatureHeader.split(",")) {
            String trimmed = part.trim();
            if (trimmed.startsWith("t=")) {
                if (timestampSec != null) {
                    return false;
                }
                try {
                    timestampSec = Long.parseLong(trimmed.substring(2));
                } catch (NumberFormatException e) {
                    return false;
                }
            } else if (trimmed.startsWith("v1=")) {
                if (v1Signature != null) {
                    return false;
                }
                v1Signature = trimmed.substring(3);
            }
        }

        if (timestampSec == null || v1Signature == null || v1Signature.isEmpty()) {
            return false;
        }

        Instant signedAt;
        try {
            signedAt = Instant.ofEpochSecond(timestampSec);
        } catch (DateTimeException e) {
            return false;
        }
        Duration age = Duration.between(signedAt, now).abs();
        if (age.compareTo(tolerance) > 0) {
            return false;
        }

        String expectedHex = computeHmacHex(createKeySpec(secret), timestampSec, payload);
        return MessageDigest.isEqual(
                expectedHex.getBytes(StandardCharsets.UTF_8),
                v1Signature.getBytes(StandardCharsets.UTF_8)
        );
    }

    private String computeHmacHex(SecretKeySpec keySpec, long epochSeconds, String payload) {
        try {
            Mac mac = THREAD_LOCAL_MAC.get();
            mac.init(keySpec);
            mac.update(Long.toString(epochSeconds).getBytes(StandardCharsets.UTF_8));
            mac.update(DOT);
            byte[] raw = mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
            return HEX.formatHex(raw);
        } catch (InvalidKeyException e) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", e);
        }
    }
}
