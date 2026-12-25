package com.webhook.engine.security;

import com.webhook.engine.resilience.RateLimiter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.UrlPathHelper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Authenticates /api/v1/** requests via X-Api-Key, derives the trusted tenantId,
 * and enforces per-tenant API rate limits.
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String HEADER_API_KEY = "X-Api-Key";
    public static final String ATTR_TENANT_ID = "authenticatedTenantId";

    private record KeyEntry(byte[] keyBytes, String tenantId) {}

    private final List<KeyEntry> apiKeyEntries;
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
        this.apiKeyEntries = apiKeysToTenants.entrySet().stream()
                .map(e -> new KeyEntry(e.getKey().getBytes(StandardCharsets.UTF_8), e.getValue()))
                .toList();
        this.apiRequestsPerSecond = apiRequestsPerSecond;
        this.apiBurstCapacity = apiBurstCapacity;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = UrlPathHelper.defaultInstance.getPathWithinApplication(request);
        return !(path.equals("/api/v1") || path.startsWith("/api/v1/"));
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
        String matchedTenant = null;
        for (KeyEntry entry : apiKeyEntries) {
            if (MessageDigest.isEqual(entry.keyBytes(), providedBytes)) {
                matchedTenant = entry.tenantId();
            }
        }
        return matchedTenant;
    }
}
