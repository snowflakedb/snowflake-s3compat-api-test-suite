/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.perf.PerfMeasurement;
import org.jetbrains.annotations.Nullable;

import java.util.List;

/**
 * Interface representing a storage client. It only uses SDK neutral types; there is one implementation
 * for the AWS SDK v1 and one for the AWS SDK v2, see {@link StorageClientFactory}.
 *
 * <p>Service errors (HTTP status codes of 300 and above) are reported as {@link S3CompatApiException}.
 */
public interface StorageClient extends AutoCloseable {
    /**
     * Gets the geographical location where stored the specified bucket.
     * @param bucketName The name of the bucket to lookup.
     * @return The location of the bucket.
     */
    String getBucketLocation(String bucketName);
    /**
     * Gets the region of a bucket from the "x-amz-bucket-region" header returned by the service.
     * @param bucketName The name of the bucket to lookup.
     * @return The region of the bucket, or null if the service did not return it.
     */
    String getBucketRegionThroughMetadata(String bucketName);
    /**
     * Get the object by providing bucket name and key.
     * @param bucketName The name of the bucket containing the desired object.
     * @param key The key in the specified bucket under which the object is stored.
     * @return The object.
     */
    S3CompatObject getObject(String bucketName, String key);
    /**
     * Get a byte range of the object by providing bucket name and key.
     * @param bucketName The name of the bucket containing the desired object.
     * @param key The key in the specified bucket under which the object is stored.
     * @param start First byte of the range (inclusive), null to read the whole object.
     * @param end Last byte of the range (inclusive), null to read until the end of the object.
     * @return The object.
     */
    S3CompatObject getObject(String bucketName, String key, @Nullable Long start, @Nullable Long end);
    /**
     * Get the object metadata by providing bucket name and key.
     * @param bucketName The name of the bucket containing the desired object
     * @param key The key in the specified bucket under which the object is stored.
     * @param versionId VersionId to request metadata about a specific version
     * @return The object metadata.
     */
    RemoteObjectMetadata getObjectMetadata(String bucketName, String key, @Nullable String versionId);
    /**
     * Write an object to a remote storage location.
     * @param bucketName The name of an existing bucket, to which the new object will be uploaded.
     * @param key The key under which to store the new object.
     * @param fileName The name of the local file to upload.
     * @return return the put object result
     */
    PutResult putObject(String bucketName, String key, String fileName);
    /**
     * Write an object to a remote storage location per the spec.
     * @param writeObjectSpec Wrapper for the information of the object to write.
     * @return result of the writing operation.
     */
    PutResult putObject(WriteObjectSpec writeObjectSpec);
    /**
     * List objects V2 by providing bucket name and prefix of the object.
     * @param bucketName Name of the bucket
     * @param prefix A parameter restricting the response to keys beginning with the specified prefix.
     * @param maxKeys The optional parameter indicating the maximum number of keys to include in each response page
     * @return list of objects summaries, all pages.
     */
    List<ObjectSummary> listObjectsV2(String bucketName, String prefix, @Nullable Integer maxKeys);
    /**
     * Same as {@link #listObjectsV2(String, String, Integer)}, recording the time under the given perf function.
     * @param funcName Either LIST_OBJECTS_V2 or LIST_LARGE_NUM_OBJECTS.
     */
    List<ObjectSummary> listObjectsV2(String bucketName, String prefix, @Nullable Integer maxKeys, PerfMeasurement.FUNC_NAME funcName);
    /**
     * List all versions in a location.
     *
     * @param bucketName Bucket name to read the object in the remote storage platform from.
     * @param key The key in the specified bucket under which the object is stored.
     * @param useUrlEncoding If true, set URL encoding for S3 requests.
     * @param maxKey The optional parameter indicating the maximum number of keys to include in the response.
     * @return list of versions
     */
    List<VersionSummary> listVersions(String bucketName, String key, boolean useUrlEncoding, @Nullable Integer maxKey);
    /**
     * Deletes the specified object in the specified bucket.
     * @param bucketName Name of the bucket that contains the object to delete.
     * @param fileKey The key of the object to delete.
     */
    void deleteObject(String bucketName, String fileKey);
    /**
     * Delete all the objects per the list of delete objects.
     * @param bucketName The bucket name where the objects locate
     * @param toDeleteList A list of object spec (filename, versionId) to delete
     * @return The number of deleted objects.
     */
    int deleteObjects(String bucketName, List<DeleteRemoteObjectSpec> toDeleteList);
    /**
     * Delete all the objects under the prefix path.
     * @param bucketName The bucket name where the objects locate
     * @param prefixPath The prefix path where the objects stored.
     * @return The number of deleted objects.
     */
    int deleteObjects(String bucketName, String prefixPath);
    /**
     * Copy an object.
     * @param sourceBucket Bucket name of the source object of the copy.
     * @param sourceKey Name of the source object of the copy.
     * @param sourceFileVersionId Version id of the source object of the copy.
     * @param dstBucket Bucket name of the target of the copy.
     * @param destKey Name of the target of the copy.
     */
    void copyObject(String sourceBucket, String sourceKey, @Nullable String sourceFileVersionId, String dstBucket, String destKey);
    /**
     * Sets the region for this client's service calls.
     * @param region The region this client will communicate with.
     */
    void setRegion(@Nullable String region);
    /**
     * Generate a pre-signed GET URL.
     * @param bucketName Bucket name.
     * @param key The key in the specified bucket under which the object is stored.
     * @param expiryTimeInSec expiry time in seconds, a negative value means the default of one hour.
     * @param contentType Content type (e.g. "image/jpeg"), may be null.
     * @return a string of pre-signed url.
     */
    String generatePresignedUrl(String bucketName, String key, int expiryTimeInSec, @Nullable String contentType);

    /** Enable or disable recording of the elapsed time of the APIs. */
    void setMeasurementPerformance(boolean measurementPerformance);
    /** Select the API whose elapsed time is recorded. */
    void setPerfMeasurement(PerfMeasurement.FUNC_NAME funcName);

    /** Release the resources (connections, threads) held by this client. */
    @Override
    void close();
}
