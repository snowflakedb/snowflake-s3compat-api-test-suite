/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import java.util.Locale;

/**
 * The AWS Java SDK generation used to talk to the S3-compatible endpoint.
 */
public enum SdkVersion {
    /** AWS SDK for Java v1 (com.amazonaws). */
    V1,
    /** AWS SDK for Java v2 (software.amazon.awssdk). This is the default. */
    V2;

    public static final SdkVersion DEFAULT = V2;

    /**
     * Parse a user supplied value such as "v1", "V2", "1" or "2". Null or blank means {@link #DEFAULT}.
     */
    public static SdkVersion parse(String value) {
        if (value == null || value.trim().isEmpty()) {
            return DEFAULT;
        }
        switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "v1":
            case "1":
                return V1;
            case "v2":
            case "2":
                return V2;
            default:
                throw new IllegalArgumentException(
                        "Unsupported S3COMPAT_SDK_VERSION '" + value + "'. Use 'v1' or 'v2'.");
        }
    }
}
