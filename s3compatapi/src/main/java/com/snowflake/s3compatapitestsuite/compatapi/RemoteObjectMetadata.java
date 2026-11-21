/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import org.jetbrains.annotations.Nullable;

import java.util.Date;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * SDK neutral metadata about an object stored in remote storage (the result of a HEAD object request).
 */
public class RemoteObjectMetadata {
    /** Length of the object content. */
    private final long objectContentLength;
    /** ETag assigned to the object by the storage provider, without surrounding quotes. */
    private final @Nullable String objectETag;
    /** Version id of the object, null if the service does not return one. */
    private final @Nullable String objectVersionId;
    /** Time of the last modification of the remote object. */
    private final @Nullable Date objectLastModified;
    /** User metadata (x-amz-meta-*), keys are case insensitive. */
    private final @Nullable Map<String, String> objectUserMetadata;
    /** All response headers, keys are case insensitive. */
    private final Map<String, String> rawHeaders;

    public RemoteObjectMetadata(
            long contentLength,
            @Nullable String eTag,
            @Nullable String versionId,
            @Nullable Date lastModified,
            @Nullable Map<String, String> objectUserMetadata,
            @Nullable Map<String, String> rawHeaders) {
        this.objectContentLength = contentLength;
        this.objectETag = eTag;
        this.objectVersionId = versionId;
        this.objectLastModified = lastModified;
        if (objectUserMetadata != null) {
            this.objectUserMetadata = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            this.objectUserMetadata.putAll(objectUserMetadata);
        } else {
            this.objectUserMetadata = null;
        }
        this.rawHeaders = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        if (rawHeaders != null) {
            this.rawHeaders.putAll(rawHeaders);
        }
    }

    @Override
    public String toString() {
        return String.format("ObjectMetadata: {ContentLength: %s, eTag: %s, versionId: %s, lastModified: %s}", objectContentLength, objectETag, objectVersionId, objectLastModified);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof RemoteObjectMetadata)) return false;
        RemoteObjectMetadata that = (RemoteObjectMetadata) o;
        return objectContentLength == that.objectContentLength
                && Objects.equals(objectETag, that.objectETag)
                && Objects.equals(objectVersionId, that.objectVersionId)
                && Objects.equals(objectLastModified, that.objectLastModified)
                && Objects.equals(objectUserMetadata, that.objectUserMetadata)
                && Objects.equals(rawHeaders, that.rawHeaders);
    }

    @Override
    public int hashCode() {
        return Objects.hash(objectContentLength, objectETag, objectVersionId, objectLastModified, objectUserMetadata, rawHeaders);
    }

    public long getObjectContentLength() {
        return objectContentLength;
    }

    public String getObjectETag() {
        return objectETag;
    }

    public String getObjectVersionId() {
        return objectVersionId;
    }

    public Date getObjectLastModified() {
        return objectLastModified;
    }

    public Map<String, String> getObjectUserMetadata() {
        return objectUserMetadata;
    }

    /**
     * Get the value of a response header.
     * @param name Header name, case insensitive.
     * @return The header value or null if absent.
     */
    public @Nullable String getRawHeader(String name) {
        return rawHeaders.get(name);
    }
}
