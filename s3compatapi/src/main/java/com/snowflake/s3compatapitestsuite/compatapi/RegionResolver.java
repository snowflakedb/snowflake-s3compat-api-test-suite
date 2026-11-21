/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import java.net.URI;
import java.util.Locale;

/**
 * Picks the signing region for an S3-compatible endpoint when the region is not known.
 *
 * <p>Mirrors how Snowflake picks the region for S3COMPAT locations: Cloudflare R2 endpoints use "auto"
 * and every other endpoint falls back to "us-west-2". A region is considered unknown when it is blank or
 * starts with "unknown" (for example "unknown_yet").
 */
public final class RegionResolver {
    public static final String CLOUDFLARE_R2_DOMAIN_SUFFIX = ".r2.cloudflarestorage.com";
    public static final String CLOUDFLARE_R2_DEFAULT_REGION = "auto";
    public static final String S3COMPAT_DEFAULT_REGION = "us-west-2";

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
