package com.webhook.engine.security;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SecretEncryptorTest {

    @Test
    void encryptsWithRandomIvAndDecryptsRoundTrip() {
        SecretEncryptor encryptor = new SecretEncryptor("test-master-key-32-bytes-minimum");
        String plaintext = "whsec_super_secret_value";

        String enc1 = encryptor.encrypt(plaintext);
        String enc2 = encryptor.encrypt(plaintext);

        assertTrue(enc1.startsWith("enc:v1:"));
        assertNotEquals(plaintext, enc1);
        assertNotEquals(enc1, enc2);
        assertEquals(plaintext, encryptor.decrypt(enc1));
        assertEquals(plaintext, encryptor.decrypt(enc2));
    }

    @Test
    void encryptsAndDecryptsSecretEvenIfPlaintextStartsWithCipherPrefix() {
        SecretEncryptor enc = new SecretEncryptor("test-master-key-123456");
        String trickySecret = "enc:v1:user-literal-secret";
        String encrypted = enc.encrypt(trickySecret);
        assertNotEquals(trickySecret, encrypted);
        assertEquals(trickySecret, enc.decrypt(encrypted));
    }

    @Test
    void recoversCleanlyAfterCorruptCiphertextAndWorksConcurrently() throws Exception {
        SecretEncryptor enc = new SecretEncryptor("test-master-key-concurrent-12345");
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> enc.decrypt("enc:v1:!!!not-base64!!!"));
        String roundTrip = enc.encrypt("whsec_after_error");
        assertEquals("whsec_after_error", enc.decrypt(roundTrip));

        java.util.List<Thread> threads = new java.util.ArrayList<>();
        java.util.concurrent.atomic.AtomicInteger errors = new java.util.concurrent.atomic.AtomicInteger();
        for (int i = 0; i < 16; i++) {
            final int id = i;
            threads.add(Thread.ofVirtual().start(() -> {
                String secret = "whsec_worker_" + id;
                String cipher = enc.encrypt(secret);
                if (!secret.equals(enc.decrypt(cipher))) {
                    errors.incrementAndGet();
                }
            }));
        }
        for (Thread t : threads) {
            t.join(5_000L);
        }
        assertEquals(0, errors.get());
    }
}
