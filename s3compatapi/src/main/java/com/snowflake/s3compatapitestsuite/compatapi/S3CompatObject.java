/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * SDK neutral description of an object returned by a get object request. The content stream is not
 * exposed: the tests only validate the response headers.
 */
public class S3CompatObject {

    private final String eTag;
    private final long contentLength;
    private final String versionId;
    private final String bucketName;
    private final String key;
    private final String contentRange;

    public S3CompatObject(String eTag, long contentLength, String versionId, String bucketName, String key, String contentRange) {
        this.eTag = eTag;
        this.contentLength = contentLength;
        this.versionId = versionId;
        this.bucketName = bucketName;
        this.key = key;
        this.contentRange = contentRange;
    }

    public String getETag() {
        return eTag;
    }

    public long getContentLength() {
        return contentLength;
    }

    public String getVersionId() {
        return versionId;
    }

    public String getBucketName() {
        return bucketName;
    }

    public String getKey() {
        return key;
    }

    /** The Content-Range response header, null if the response has none. */
    public String getContentRange() {
        return contentRange;
    }
}
