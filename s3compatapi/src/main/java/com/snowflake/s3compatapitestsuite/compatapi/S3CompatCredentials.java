/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * SDK neutral static credentials. A null credentials object means anonymous (unsigned) requests.
 */
public final class S3CompatCredentials {
    private final String accessKey;
    private final String secretKey;

    public S3CompatCredentials(String accessKey, String secretKey) {
        this.accessKey = accessKey;
        this.secretKey = secretKey;
    }

    public String getAccessKey() {
        return accessKey;
    }

    public String getSecretKey() {
        return secretKey;
    }
}
