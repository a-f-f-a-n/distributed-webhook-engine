package com.webhook.engine.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Signs and verifies webhook payloads using HMAC-SHA256 with a timestamp prefix
 * to prevent replay attacks (format: {@code t=<epochSeconds>,v1=<hexSignature>}).
 */
public class HmacSigner {

    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();
    private static final ThreadLocal<Mac> MAC_THREAD_LOCAL = ThreadLocal.withInitial(() -> {
        try {
            return Mac.getInstance(HMAC_SHA256);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("HmacSHA256 algorithm unavailable", e);
        }
    });

    public String sign(String secret, Instant timestamp, String payload) {
        Objects.requireNonNull(secret, "secret must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        Objects.requireNonNull(payload, "payload must not be null");

        long epochSeconds = timestamp.getEpochSecond();
        String signedContent = epochSeconds + "." + payload;
        String signatureHex = computeHmacHex(secret, signedContent);
        return "t=" + epochSeconds + ",v1=" + signatureHex;
    }

    public boolean verify(String secret, String signatureHeader, String payload, Instant now, Duration tolerance) {
        if (secret == null || signatureHeader == null || payload == null || now == null || tolerance == null) {
            return false;
        }
        Long timestampSec = null;
        String v1Signature = null;

        for (String part : signatureHeader.split(",")) {
            String trimmed = part.trim();
            if (trimmed.startsWith("t=")) {
                try {
                    timestampSec = Long.parseLong(trimmed.substring(2));
                } catch (NumberFormatException e) {
                    return false;
                }
            } else if (trimmed.startsWith("v1=")) {
                v1Signature = trimmed.substring(3);
            }
        }

        if (timestampSec == null || v1Signature == null || v1Signature.isEmpty()) {
            return false;
        }

        Instant signedAt = Instant.ofEpochSecond(timestampSec);
        Duration age = Duration.between(signedAt, now).abs();
        if (age.compareTo(tolerance) > 0) {
            return false;
        }

        String expectedHex = computeHmacHex(secret, timestampSec + "." + payload);
        return MessageDigest.isEqual(
                expectedHex.getBytes(StandardCharsets.UTF_8),
                v1Signature.getBytes(StandardCharsets.UTF_8)
        );
    }

    private String computeHmacHex(String secret, String data) {
        try {
            Mac mac = MAC_THREAD_LOCAL.get();
            SecretKeySpec keySpec = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), HMAC_SHA256);
            mac.init(keySpec);
            byte[] raw = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
            return HEX.formatHex(raw);
        } catch (InvalidKeyException e) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", e);
        }
    }
}
