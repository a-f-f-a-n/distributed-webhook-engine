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
}
