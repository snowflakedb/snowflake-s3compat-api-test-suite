/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * An entry of a list object versions response.
 */
public final class VersionSummary {
    private final String key;
    private final String versionId;
    private final String eTag;
    private final long size;

    public VersionSummary(String key, String versionId, String eTag, long size) {
        this.key = key;
        this.versionId = versionId;
        this.eTag = eTag;
        this.size = size;
    }

    public String getKey() {
        return key;
    }

    public String getVersionId() {
        return versionId;
    }

    public String getETag() {
        return eTag;
    }

    public long getSize() {
        return size;
    }
}
