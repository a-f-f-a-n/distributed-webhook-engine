package com.webhook.engine.security;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class UrlValidatorTest {

    private final UrlValidator strictValidator = new UrlValidator(false);

    @Test
    void blocksLoopbackPrivateLinkLocalMetadataAndUnsafeSchemes() {
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://127.0.0.1:8080/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://localhost:8080/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://169.254.169.254/latest/meta-data"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://10.0.0.1/internal"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://192.168.1.10/admin"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://198.18.0.1/bench"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[fc00::1]/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[::ffff:127.0.0.1]/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[::ffff:169.254.169.254]/latest"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[64:ff9b::169.254.169.254]/latest"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[2002:7f00:0001::1]/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[2001:0000::1]/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://[::127.0.0.1]/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://255.255.255.255/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("http://192.0.2.1/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("https://user:pass@example.com/hook"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("file:///etc/passwd"));
        assertThrows(IllegalArgumentException.class, () -> strictValidator.validate("ftp://example.com/file"));
    }

    @Test
    void allowsLoopbackOnlyWhenExplicitlyEnabledForLocalTesting() {
        UrlValidator localValidator = new UrlValidator(true);
        assertDoesNotThrow(() -> localValidator.validate("http://127.0.0.1:9999/hook"));
    }
}
