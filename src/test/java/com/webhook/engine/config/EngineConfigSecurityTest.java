package com.webhook.engine.config;

import com.webhook.engine.security.SecretEncryptor;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

import static org.assertj.core.api.Assertions.assertThat;

class EngineConfigSecurityTest {

    @Configuration
    @EnableConfigurationProperties(WebhookProperties.class)
    static class TestSecurityConfig {
        @Bean
        io.micrometer.core.instrument.MeterRegistry meterRegistry() {
            return new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        }
    }

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(TestSecurityConfig.class, EngineConfig.class);

    @Test
    void prodProfileFailsWhenApiKeysEmpty() {
        contextRunner
                .withPropertyValues(
                        "spring.profiles.active=prod",
                        "webhook.security.encryption-key=super-secret-prod-encryption-key-32"
                )
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalStateException.class)
                            .hasStackTraceContaining("at least one configured API key");
                });
    }

    @Test
    void prodProfileFailsWhenDefaultDevApiKeyRetained() {
        contextRunner
                .withPropertyValues(
                        "spring.profiles.active=prod",
                        "webhook.security.encryption-key=super-secret-prod-encryption-key-32",
                        "webhook.security.api-keys.dev-api-key=tenant-default"
                )
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalStateException.class)
                            .hasStackTraceContaining("must not retain default dev-api-key or tenant-b-key");
                });
    }

    @Test
    void prodProfileFailsWhenAllowPrivateTargetsEnabled() {
        contextRunner
                .withPropertyValues(
                        "spring.profiles.active=prod",
                        "webhook.security.encryption-key=super-secret-prod-encryption-key-32",
                        "webhook.security.api-keys.prod-key-1=tenant-1",
                        "webhook.security.allow-private-targets=true"
                )
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasRootCauseInstanceOf(IllegalStateException.class)
                            .hasStackTraceContaining("allow-private-targets");
                });
    }

    @Test
    void prodProfileSucceedsWithStrongKeyAndCustomApiKey() {
        contextRunner
                .withPropertyValues(
                        "spring.profiles.active=prod",
                        "webhook.security.encryption-key=super-secret-prod-encryption-key-32",
                        "webhook.security.api-keys.prod-key-1=tenant-1"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(SecretEncryptor.class);
                });
    }
}
