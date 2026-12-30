package com.webhook.engine.security;

import com.webhook.engine.resilience.RateLimiter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;

/**
 * Authenticates /api/v1/** requests via X-Api-Key using O(1) random-peppered HMAC-SHA256
 * index lookup plus constant-time equality verification, derives the trusted tenantId,
 * and enforces per-tenant API rate limits.
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String HEADER_API_KEY = "X-Api-Key";
    public static final String ATTR_TENANT_ID = "authenticatedTenantId";

    private static final String HMAC_SHA256 = "HmacSHA256";
    private static final HexFormat HEX = HexFormat.of();
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final ThreadLocal<Mac> THREAD_LOCAL_MAC = ThreadLocal.withInitial(() -> {
        try {
            return Mac.getInstance(HMAC_SHA256);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    });

    private record KeyEntry(byte[] keyBytes, String tenantId) {}

    private final SecretKeySpec pepperKey;
    private final Map<String, KeyEntry> apiKeyIndex;
    private final RateLimiter apiRateLimiter;
    private final int apiRequestsPerSecond;
    private final int apiBurstCapacity;

    public ApiKeyAuthFilter(
            Map<String, String> apiKeysToTenants,
            RateLimiter apiRateLimiter,
            int apiRequestsPerSecond,
            int apiBurstCapacity) {
        Objects.requireNonNull(apiKeysToTenants, "apiKeysToTenants must not be null");
        this.apiRateLimiter = Objects.requireNonNull(apiRateLimiter, "apiRateLimiter must not be null");
        if (apiRequestsPerSecond <= 0) {
            throw new IllegalArgumentException("apiRequestsPerSecond must be > 0");
        }
        if (apiBurstCapacity <= 0) {
            throw new IllegalArgumentException("apiBurstCapacity must be > 0");
        }
        byte[] pepper = new byte[32];
        SECURE_RANDOM.nextBytes(pepper);
        this.pepperKey = new SecretKeySpec(pepper, HMAC_SHA256);
        Map<String, KeyEntry> index = new HashMap<>(Math.max(16, apiKeysToTenants.size() * 2));
        for (Map.Entry<String, String> e : apiKeysToTenants.entrySet()) {
            byte[] keyBytes = e.getKey().getBytes(StandardCharsets.UTF_8);
            index.put(computePepperDigest(keyBytes), new KeyEntry(keyBytes, e.getValue()));
        }
        this.apiKeyIndex = Map.copyOf(index);
        this.apiRequestsPerSecond = apiRequestsPerSecond;
        this.apiBurstCapacity = apiBurstCapacity;
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        String apiKey = request.getHeader(HEADER_API_KEY);
        String tenantId = resolveTenantConstantTime(apiKey);
        if (tenantId == null) {
            writeJsonError(response, HttpServletResponse.SC_UNAUTHORIZED, "Missing or invalid X-Api-Key");
            return;
        }

        if (!apiRateLimiter.tryAcquire("api:" + tenantId, apiBurstCapacity, apiRequestsPerSecond)) {
            writeJsonError(response, HttpStatus.TOO_MANY_REQUESTS.value(), "API rate limit exceeded");
            return;
        }

        request.setAttribute(ATTR_TENANT_ID, tenantId);
        filterChain.doFilter(request, response);
    }

    private static void writeJsonError(HttpServletResponse response, int status, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        response.getWriter().write("{\"error\":\"" + message + "\"}");
    }

    private String resolveTenantConstantTime(String providedKey) {
        if (providedKey == null || providedKey.isEmpty()) {
            return null;
        }
        byte[] providedBytes = providedKey.getBytes(StandardCharsets.UTF_8);
        KeyEntry entry = apiKeyIndex.get(computePepperDigest(providedBytes));
        if (entry == null) {
            return null;
        }
        return MessageDigest.isEqual(entry.keyBytes(), providedBytes) ? entry.tenantId() : null;
    }

    private String computePepperDigest(byte[] keyBytes) {
        try {
            Mac mac = THREAD_LOCAL_MAC.get();
            mac.init(pepperKey);
            return HEX.formatHex(mac.doFinal(keyBytes));
        } catch (InvalidKeyException e) {
            throw new IllegalStateException("Failed to hash API key", e);
        }
    }
}
