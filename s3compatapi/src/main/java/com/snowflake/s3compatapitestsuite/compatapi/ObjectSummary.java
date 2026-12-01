/**
 * Copyright (c) 2026 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * An entry of a list objects response.
 */
public final class ObjectSummary {
    private final String key;
    private final long size;
    private final String eTag;

    public ObjectSummary(String key, long size, String eTag) {
        this.key = key;
        this.size = size;
        this.eTag = eTag;
    }

    public String getKey() {
        return key;
    }

    public long getSize() {
        return size;
    }

    public String getETag() {
        return eTag;
    }
}
