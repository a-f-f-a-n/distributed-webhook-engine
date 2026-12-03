package com.webhook.engine.security;

import com.webhook.engine.resilience.TokenBucketRateLimiter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Authenticates /api/v1/** requests via X-Api-Key, derives the trusted tenantId,
 * and enforces per-tenant API rate limits.
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    public static final String HEADER_API_KEY = "X-Api-Key";
    public static final String ATTR_TENANT_ID = "authenticatedTenantId";

    private final Map<String, String> apiKeysToTenants;
    private final TokenBucketRateLimiter apiRateLimiter;
    private final int apiRequestsPerSecond;
    private final int apiBurstCapacity;

    public ApiKeyAuthFilter(
            Map<String, String> apiKeysToTenants,
            TokenBucketRateLimiter apiRateLimiter,
            int apiRequestsPerSecond,
            int apiBurstCapacity) {
        this.apiKeysToTenants = Objects.requireNonNull(apiKeysToTenants);
        this.apiRateLimiter = Objects.requireNonNull(apiRateLimiter);
        this.apiRequestsPerSecond = apiRequestsPerSecond;
        this.apiBurstCapacity = apiBurstCapacity;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return !path.startsWith("/api/v1");
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain) throws ServletException, IOException {
        String apiKey = request.getHeader(HEADER_API_KEY);
        String tenantId = resolveTenantConstantTime(apiKey);
        if (tenantId == null) {
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType("application/json");
            response.getWriter().write("{\"error\":\"Missing or invalid X-Api-Key\"}");
            return;
        }

        if (!apiRateLimiter.tryAcquire("api:" + tenantId, apiBurstCapacity, apiRequestsPerSecond)) {
            response.setStatus(429);
            response.setContentType("application/json");
            response.getWriter().write("{\"error\":\"API rate limit exceeded\"}");
            return;
        }

        request.setAttribute(ATTR_TENANT_ID, tenantId);
        filterChain.doFilter(request, response);
    }

    private String resolveTenantConstantTime(String providedKey) {
        if (providedKey == null || providedKey.isEmpty()) {
            return null;
        }
        byte[] providedBytes = providedKey.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String matchedTenant = null;
        for (Map.Entry<String, String> entry : apiKeysToTenants.entrySet()) {
            byte[] expectedBytes = entry.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if (java.security.MessageDigest.isEqual(expectedBytes, providedBytes)) {
                matchedTenant = entry.getValue();
            }
        }
        return matchedTenant;
    }
}
