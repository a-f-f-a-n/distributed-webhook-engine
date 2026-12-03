package com.webhook.engine.security;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.Set;

/**
 * Validates outbound webhook target URLs against SSRF:
 * enforces http/https schemes and blocks loopback, private, link-local,
 * multicast, IPv4-mapped IPv6, and cloud metadata IP ranges (unless explicitly allowed for local testing).
 */
public class UrlValidator {

    public record ValidatedTarget(URI uri, InetAddress resolvedAddress) {
    }

    private static final Set<String> ALLOWED_SCHEMES = Set.of("http", "https");
    private final boolean allowPrivateTargets;

    public UrlValidator(boolean allowPrivateTargets) {
        this.allowPrivateTargets = allowPrivateTargets;
    }

    public URI validate(String rawUrl) {
        return validateAndResolve(rawUrl).uri();
    }

    public URI parseAndValidateUri(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            throw new IllegalArgumentException("targetUrl must not be blank");
        }
        URI uri;
        try {
            uri = new URI(rawUrl.trim());
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid targetUrl syntax", e);
        }

        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase();
        if (!ALLOWED_SCHEMES.contains(scheme)) {
            throw new IllegalArgumentException("Unsupported URL scheme: " + scheme);
        }
        if (uri.getUserInfo() != null && !uri.getUserInfo().isBlank()) {
            throw new IllegalArgumentException("targetUrl must not contain userInfo credentials");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("targetUrl must include a valid host");
        }
        return uri;
    }

    public ValidatedTarget validateAndResolve(String rawUrl) {
        URI uri = parseAndValidateUri(rawUrl);
        String host = uri.getHost();
        try {
            InetAddress[] addresses = resolveAndValidateAll(host);
            return new ValidatedTarget(uri, addresses[0]);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("Unable to resolve host: " + host, e);
        } catch (IllegalArgumentException e) {
            throw e;
        }
    }

    public InetAddress[] resolveAndValidateAll(String host) throws UnknownHostException {
        InetAddress[] addresses = InetAddress.getAllByName(host);
        if (addresses.length == 0) {
            throw new UnknownHostException("Unable to resolve host: " + host);
        }
        if (!allowPrivateTargets) {
            for (InetAddress addr : addresses) {
                if (isBlockedAddress(addr)) {
                    throw new IllegalArgumentException("Blocked destination IP address for host: " + host);
                }
            }
        }
        return addresses;
    }

    static boolean isBlockedAddress(InetAddress addr) {
        if (addr.isAnyLocalAddress()
                || addr.isLoopbackAddress()
                || addr.isLinkLocalAddress()
                || addr.isSiteLocalAddress()
                || addr.isMulticastAddress()) {
            return true;
        }
        byte[] raw = addr.getAddress();
        if (raw.length == 4) {
            return isBlockedIpv4(raw);
        } else if (raw.length == 16) {
            // Check IPv4-mapped IPv6 (::ffff:0:0/96) and deprecated IPv4-compatible IPv6 (::/96)
            if (isIpv4MappedIpv6(raw) || isIpv4CompatibleIpv6(raw)) {
                byte[] v4 = new byte[4];
                System.arraycopy(raw, 12, v4, 0, 4);
                try {
                    InetAddress mappedV4 = InetAddress.getByAddress(v4);
                    if (mappedV4.isAnyLocalAddress() || mappedV4.isLoopbackAddress()
                            || mappedV4.isLinkLocalAddress() || mappedV4.isSiteLocalAddress()
                            || mappedV4.isMulticastAddress()) {
                        return true;
                    }
                } catch (UnknownHostException ignored) {
                }
                return isBlockedIpv4(v4);
            }
            int b0 = raw[0] & 0xFF;
            int b1 = raw[1] & 0xFF;
            int b2 = raw[2] & 0xFF;
            int b3 = raw[3] & 0xFF;
            // fc00::/7 Unique Local Addresses (IPv6 private)
            if ((b0 & 0xFE) == 0xFC) {
                return true;
            }
            // 64:ff9b::/96 & 64:ff9b:1::/48 (NAT64 — can embed private/metadata IPv4)
            if (b0 == 0x00 && b1 == 0x64 && b2 == 0xFF && b3 == 0x9B) {
                return true;
            }
            // 2002::/16 (6to4 — embeds arbitrary IPv4)
            if (b0 == 0x20 && b1 == 0x02) {
                return true;
            }
            // 2001:0000::/32 (Teredo) and 2001:0db8::/32 (Documentation)
            if (b0 == 0x20 && b1 == 0x01 && ((b2 == 0x00 && b3 == 0x00) || (b2 == 0x0D && b3 == 0xB8))) {
                return true;
            }
            // 100::/64 (Discard-Only)
            if (b0 == 0x01 && b1 == 0x00 && b2 == 0x00 && b3 == 0x00
                    && raw[4] == 0 && raw[5] == 0 && raw[6] == 0 && raw[7] == 0) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBlockedIpv4(byte[] raw) {
        int first = raw[0] & 0xFF;
        int second = raw[1] & 0xFF;
        int third = raw[2] & 0xFF;
        if (first == 0 || first == 10 || first == 127 || first >= 240) {
            return true;
        }
        if (first == 100 && second >= 64 && second <= 127) {
            return true;
        }
        if (first == 169 && second == 254) {
            return true;
        }
        if (first == 172 && second >= 16 && second <= 31) {
            return true;
        }
        if (first == 192 && second == 168) {
            return true;
        }
        // 192.0.0.0/24 (IETF), 192.0.2.0/24 (TEST-NET-1), 198.51.100.0/24 (TEST-NET-2), 203.0.113.0/24 (TEST-NET-3)
        if (first == 192 && second == 0 && (third == 0 || third == 2)) {
            return true;
        }
        if (first == 198 && second == 51 && third == 100) {
            return true;
        }
        if (first == 203 && second == 0 && third == 113) {
            return true;
        }
        // 198.18.0.0/15 benchmark/interconnect
        if (first == 198 && (second == 18 || second == 19)) {
            return true;
        }
        return false;
    }

    private static boolean isIpv4MappedIpv6(byte[] raw) {
        for (int i = 0; i < 10; i++) {
            if (raw[i] != 0) {
                return false;
            }
        }
        return (raw[10] & 0xFF) == 0xFF && (raw[11] & 0xFF) == 0xFF;
    }

    private static boolean isIpv4CompatibleIpv6(byte[] raw) {
        for (int i = 0; i < 12; i++) {
            if (raw[i] != 0) {
                return false;
            }
        }
        return true;
    }
}
