/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import java.net.URI;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Picks the signing region for an S3-compatible endpoint when the region is not known.
 *
 * <p>Mirrors how Snowflake picks the region for S3COMPAT locations: Cloudflare R2 endpoints use "auto"
 * and every other endpoint falls back to "us-west-2". Regional endpoints that carry their region in the host name,
 * like s3.us-east-2.example.com or s3-us-east-2.example.com, use that region, and the global AWS endpoint s3.amazonaws.com uses us-east-1 (the AWS SDK v1 does the same).
 * A region is considered unknown when it is blank or
 * starts with "unknown" (for example "unknown_yet").
 */
public final class RegionResolver {
    public static final String CLOUDFLARE_R2_DOMAIN_SUFFIX = ".r2.cloudflarestorage.com";
    public static final String CLOUDFLARE_R2_DEFAULT_REGION = "auto";
    public static final String S3COMPAT_DEFAULT_REGION = "us-west-2";

    private static final Pattern REGION_IN_HOST = Pattern.compile("(?:^|\\.)s3[.-]([a-z]{2}(?:-[a-z]+)+-\\d+)\\.");

    private RegionResolver() {
    }

    public static boolean isUnknown(String region) {
        return region == null || region.trim().isEmpty() || region.trim().toLowerCase(Locale.ROOT).startsWith("unknown");
    }

    /**
     * @return the given region, or the endpoint specific default when the region is unknown.
     */
    public static String resolve(String region, String endpoint) {
        if (!isUnknown(region)) {
            return region.trim();
        }
        return defaultRegion(endpoint);
    }

    public static String defaultRegion(String endpoint) {
        String host = host(endpoint);
        if (host != null && host.endsWith(CLOUDFLARE_R2_DOMAIN_SUFFIX)) {
            return CLOUDFLARE_R2_DEFAULT_REGION;
        }
        if ("s3.amazonaws.com".equals(host)) {
            // The global AWS endpoint, signed with us-east-1.
            return "us-east-1";
        }
        if (host != null) {
            Matcher m = REGION_IN_HOST.matcher(host);
            if (m.find()) {
                return m.group(1);
            }
        }
        return S3COMPAT_DEFAULT_REGION;
    }

    /** The host of an endpoint given with or without a scheme. */
    static String host(String endpoint) {
        if (endpoint == null || endpoint.trim().isEmpty()) {
            return null;
        }
        String e = endpoint.trim();
        if (!e.contains("://")) {
            e = "https://" + e;
        }
        try {
            String host = URI.create(e).getHost();
            return host == null ? null : host.toLowerCase(Locale.ROOT);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    /** The endpoint as an absolute URI string; https is assumed when no scheme is given. */
    public static String toEndpointUri(String endpoint) {
        String e = endpoint.trim();
        return e.contains("://") ? e : "https://" + e;
    }
}
