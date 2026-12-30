package com.webhook.engine.security;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HmacSignerTest {

    private final HmacSigner signer = new HmacSigner();

    @Test
    void signsAndVerifiesValidPayload() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        String secret = "whsec_super_secret";
        String payload = "{\"event\":\"invoice.paid\"}";

        String header = signer.sign(secret, now, payload);

        assertTrue(header.startsWith("t=" + now.getEpochSecond() + ",v1="));
        assertTrue(signer.verify(secret, header, payload, now.plusSeconds(30), Duration.ofMinutes(5)));
    }

    @Test
    void rejectsTamperedPayloadOrWrongSecret() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        String header = signer.sign("secret-1", now, "{\"amount\":100}");

        assertFalse(signer.verify("secret-1", header, "{\"amount\":999}", now, Duration.ofMinutes(5)));
        assertFalse(signer.verify("secret-2", header, "{\"amount\":100}", now, Duration.ofMinutes(5)));
    }

    @Test
    void rejectsExpiredTimestampOutsideTolerance() {
        Instant signedAt = Instant.parse("2026-12-02T12:00:00Z");
        String header = signer.sign("secret-1", signedAt, "{}");

        assertFalse(signer.verify("secret-1", header, "{}", signedAt.plusSeconds(301), Duration.ofMinutes(5)));
    }

    @Test
    void rejectsOutOfRangeOrDuplicateTimestampHeader() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        assertFalse(signer.verify("secret-1", "t=999999999999999999,v1=deadbeef", "{}", now, Duration.ofMinutes(5)));
        String valid = signer.sign("secret-1", now, "{}");
        assertFalse(signer.verify("secret-1", "t=1," + valid, "{}", now, Duration.ofMinutes(5)));
    }

    @Test
    void signsWithPrecomputedKeySpecConcurrently() throws Exception {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        String secret = "whsec_cached_secret";
        String payload = "{\"data\":\"" + "x".repeat(1024) + "\"}";
        String expected = signer.sign(secret, now, payload);
        var keySpec = signer.createKeySpec(secret);

        java.util.List<Thread> threads = new java.util.ArrayList<>();
        java.util.concurrent.atomic.AtomicInteger mismatches = new java.util.concurrent.atomic.AtomicInteger();
        for (int i = 0; i < 16; i++) {
            threads.add(Thread.ofVirtual().start(() -> {
                for (int j = 0; j < 20; j++) {
                    if (!expected.equals(signer.sign(keySpec, now, payload))) {
                        mismatches.incrementAndGet();
                    }
                }
            }));
        }
        for (Thread t : threads) {
            t.join(5_000L);
        }
        org.junit.jupiter.api.Assertions.assertEquals(0, mismatches.get());
    }
}
