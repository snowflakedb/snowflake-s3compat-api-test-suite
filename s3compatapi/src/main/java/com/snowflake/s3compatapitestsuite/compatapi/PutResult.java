/**
 * Copyright (c) 2026 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * Result of a successful put.
 */
public final class PutResult {
    private final String versionId;
    private final String eTag;

    public PutResult(String versionId, String eTag) {
        this.versionId = versionId;
        this.eTag = eTag;
    }

    /** The version id, or null when the bucket is not versioned (or the service does not return one). */
    public String getVersionId() {
        return versionId;
    }

    public String getETag() {
        return eTag;
    }
}
