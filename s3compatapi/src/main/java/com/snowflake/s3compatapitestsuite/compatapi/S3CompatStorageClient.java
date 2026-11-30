/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.compatapi.S3CompatApiException;
import com.snowflake.s3compatapitestsuite.compatapi.S3CompatCredentials;
import com.snowflake.s3compatapitestsuite.compatapi.S3CompatObject;
import com.snowflake.s3compatapitestsuite.EnvConstants;
import com.snowflake.s3compatapitestsuite.perf.PerfMeasurement;
import com.snowflake.s3compatapitestsuite.perf.PerfMeasurementRecorder;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.Nullable;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.ContentStreamProvider;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.EncodingType;
import software.amazon.awssdk.services.s3.model.GetBucketLocationResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.OptionalObjectAttributes;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * S3Compat storage client on top of the AWS SDK for Java v2.
 *
 * <p>The client is configured as follows:
 * <ul>
 *   <li>the endpoint is overridden and virtual host style access is used unless path style is requested;</li>
 *   <li>the region is the configured one, or picked by {@link com.snowflake.s3compatapitestsuite.compatapi.RegionResolver} when unknown;</li>
 *   <li>static credentials, or anonymous credentials when none are given;</li>
 *   <li>request checksums are only calculated, and response checksums only validated, when required
 *       (the v2 default of always sending a CRC checksum, in an aws-chunked body, is rejected by many
 *       S3-compatible services); DeleteObjects requests get a Content-MD5 header;</li>
 *   <li>Apache HTTP client with TCP keep alive, bounded connect and pool acquisition timeouts;</li>
 *   <li>the standard retry strategy with {@value #MAX_ERROR_RETRY} attempts.</li>
 * </ul>
 */
public class S3CompatStorageClient implements StorageClient {
    private static final Logger logger = LogManager.getLogger(S3CompatStorageClient.class);

    /** Socket / API call timeout, in MS. */
    private static final int TIME_OUT = 300_000;
    private static final int MAX_ERROR_RETRY = 5;
    private static final String BUCKET_REGION_HEADER_NAME = "x-amz-bucket-region";
    private static final int DEFAULT_PRESIGNED_URL_LIFETIME_SECS = 3600;

    private static final Duration CONNECTION_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration CONNECTION_ACQUISITION_TIMEOUT = Duration.ofSeconds(10);
    private static final int MAX_CONNECTIONS = 400;

    private final @Nullable S3CompatCredentials credentials;
    private final String endpoint;
    private final boolean pathStyleAccess;
    private String region;
    private S3Client s3Client;
    private boolean measurementPerformance = false;
    private PerfMeasurementRecorder perfMeasurement;

    /**
     * Constructor for a s3 compat storage client.
     * @param credentials Static credentials, null for anonymous requests.
     * @param region The region the client targeting. A null or unknown region is resolved from the endpoint,
     *               see {@link RegionResolver}.
     * @param endpoint Endpoint the client would make requests to.
     * @param pathStyleAccess Use path style access instead of virtual host style access.
     */
    public S3CompatStorageClient(
            @Nullable S3CompatCredentials credentials,
            @Nullable String region,
            String endpoint,
            boolean pathStyleAccess) {
        this.credentials = credentials;
        this.endpoint = endpoint;
        this.pathStyleAccess = pathStyleAccess;
        this.region = RegionResolver.resolve(region, endpoint);
        this.s3Client = createS3Client();
    }

    /**
     * Constructor for a client of the endpoint and addressing style from {@link EnvConstants}.
     * @param credentials Static credentials, null for anonymous requests.
     * @param region The region the client targeting, null for the default region ("auto" for Cloudflare R2 endpoints, "us-west-2" otherwise).
     */
    public S3CompatStorageClient(@Nullable S3CompatCredentials credentials, @Nullable String region) {
        this(credentials, region, EnvConstants.ENDPOINT, EnvConstants.PATH_STYLE_ACCESS);
    }

    private AwsCredentialsProvider credentialsProvider() {
        if (credentials == null) {
            return AnonymousCredentialsProvider.create();
        }
        return StaticCredentialsProvider.create(AwsBasicCredentials.create(credentials.getAccessKey(), credentials.getSecretKey()));
    }

    private S3Configuration serviceConfiguration() {
        return S3Configuration.builder().pathStyleAccessEnabled(pathStyleAccess).build();
    }

    private S3Client createS3Client() {
        ApacheHttpClient.Builder httpClientBuilder = ApacheHttpClient.builder()
                .socketTimeout(Duration.ofMillis(TIME_OUT))
                .tcpKeepAlive(true)
                .connectionTimeout(CONNECTION_TIMEOUT)
                .connectionAcquisitionTimeout(CONNECTION_ACQUISITION_TIMEOUT)
                .maxConnections(MAX_CONNECTIONS);

        ClientOverrideConfiguration overrideConfig = ClientOverrideConfiguration.builder()
                .retryStrategy(AwsRetryStrategy.standardRetryStrategy().toBuilder().maxAttempts(MAX_ERROR_RETRY).build())
                .addExecutionInterceptor(new S3CompatDeleteObjectsContentMd5Interceptor())
                .build();

        return S3Client.builder()
                .region(Region.of(region))
                .endpointOverride(URI.create(RegionResolver.toEndpointUri(endpoint)))
                .credentialsProvider(credentialsProvider())
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .serviceConfiguration(serviceConfiguration())
                .httpClientBuilder(httpClientBuilder)
                .overrideConfiguration(overrideConfig)
                .build();
    }

    private static S3CompatApiException toApiException(S3Exception ex) {
        String errorCode = ex.awsErrorDetails() != null ? ex.awsErrorDetails().errorCode() : null;
        return new S3CompatApiException(ex.statusCode(), errorCode, ex.getMessage(), ex);
    }

    /** True when the service rejected the request because it was signed with, or sent to, the wrong region. */
    private static boolean isWrongRegionError(S3Exception ex) {
        String code = ex.awsErrorDetails() == null ? null : ex.awsErrorDetails().errorCode();
        return "AuthorizationHeaderMalformed".equals(code) || "PermanentRedirect".equals(code)
                || ex.statusCode() == 301 || ex.statusCode() == 307;
    }

    /**
     * The region of a bucket after a request to it was rejected for its region. In this order: the bucket region of a HEAD bucket request (an empty region or "US" is
     * us-east-1); if that request fails, its x-amz-bucket-region response header, or else the region of the endpoint
     * in its Location response header; otherwise null.
     */
    private @Nullable String recoverBucketRegion(String bucketName) {
        try {
            String region = this.s3Client.headBucket(HeadBucketRequest.builder().bucket(bucketName).build()).bucketRegion();
            if (region == null || region.isEmpty() || "US".equals(region)) {
                return "us-east-1";
            }
            return region;
        } catch (S3Exception headEx) {
            return regionFromErrorHeaders(headEx);
        }
    }

    /** The region in the x-amz-bucket-region header of an error response, or else in its Location (redirect) header. */
    private static @Nullable String regionFromErrorHeaders(S3Exception ex) {
        if (ex.awsErrorDetails() == null || ex.awsErrorDetails().sdkHttpResponse() == null) {
            return null;
        }
        SdkHttpResponse response = ex.awsErrorDetails().sdkHttpResponse();
        String region = response.firstMatchingHeader(BUCKET_REGION_HEADER_NAME).orElse(null);
        if (region != null && !region.isEmpty()) {
            return region;
        }
        String location = response.firstMatchingHeader("Location").orElse(null);
        if (location != null) {
            // The location is an endpoint like "bucket.s3-<region>.amazonaws.com" or "bucket.s3.<region>.amazonaws.com":
            // the region is the third label from the end, and "s3" there means the default region.
            String[] labels = location.split("\\.");
            if (labels.length >= 3) {
                String specifier = labels[labels.length - 3].toLowerCase(Locale.ROOT);
                return "s3".equals(specifier) ? "us-east-1" : specifier;
            }
        }
        return null;
    }

    private static String stripQuotes(@Nullable String eTag) {
        if (eTag == null) {
            return null;
        }
        return eTag.replace("\"", "");
    }

    /** Run an API call, recording its elapsed time if perf measurement is on for {@code funcName}. */
    private <T> T timed(PerfMeasurement.FUNC_NAME funcName, Supplier<T> call) {
        if (measurementPerformance && perfMeasurement != null) {
            perfMeasurement.startTiming(funcName);
        }
        T result = call.get();
        if (measurementPerformance && perfMeasurement != null) {
            perfMeasurement.recordElapsedTime(funcName);
        }
        return result;
    }

    @Override
    public void setMeasurementPerformance(boolean measurementPerformance) {
        this.measurementPerformance = measurementPerformance;
    }

    @Override
    public void setPerfMeasurement(PerfMeasurement.FUNC_NAME funcName) {
        this.perfMeasurement = new PerfMeasurementRecorder(funcName);
    }

    @Override
    public S3CompatObject getObject(String bucketName, String key) {
        return getObject(bucketName, key, null, null);
    }

    @Override
    public PutResult putObject(String bucketName, String key, String fileName) {
        final File file = new File(fileName);
        try {
            WriteObjectSpec writeObjectSpec = new WriteObjectSpec(bucketName, key, () -> new FileInputStream(file), file.length(), null /* timeoutInMs */, null);
            return putObject(writeObjectSpec);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public PutResult putObject(WriteObjectSpec writeObjectSpec) {
        PutResult putResult = timed(PerfMeasurement.FUNC_NAME.PUT_OBJECT, () -> doPutObject(writeObjectSpec));
        if (putResult == null) {
            throw new RuntimeException("Put Object result should not be null! ");
        }
        // Read after write.
        RemoteObjectMetadata objectMetadata = getObjectMetadata(writeObjectSpec.getBucketName(), writeObjectSpec.getFilePath(), putResult.getVersionId());
        if (putResult.getVersionId() != null && !putResult.getVersionId().equalsIgnoreCase(objectMetadata.getObjectVersionId())) {
            throw new RuntimeException("Version id not match a read after write.");
        }
        logger.log(Level.INFO, "Put " + objectMetadata.getObjectContentLength() + " bytes to remote location " + writeObjectSpec.getBucketName() + "/" + writeObjectSpec.getFilePath());
        return putResult;
    }

    private static void checkListFunc(PerfMeasurement.FUNC_NAME funcName) {
        if (!(funcName == PerfMeasurement.FUNC_NAME.LIST_OBJECTS_V2 || funcName == PerfMeasurement.FUNC_NAME.LIST_LARGE_NUM_OBJECTS)) {
            throw new IllegalArgumentException("Only LIST_OBJECT_V2 or LIST_LARGE_NUM_OBJECTS allowed, illegal param: " + funcName.name());
        }
    }

    @Override
    public List<ObjectSummary> listObjectsV2(String bucketName, String prefix, @Nullable Integer maxKeys) {
        return listObjectsV2(bucketName, prefix, maxKeys, PerfMeasurement.FUNC_NAME.LIST_OBJECTS_V2);
    }

    @Override
    public int deleteObjects(String bucketName, String prefixPath) {
        int numDeleted = 0;
        for (ObjectSummary file : listObjectsV2(bucketName, prefixPath, null)) {
            deleteObject(bucketName, file.getKey());
            numDeleted++;
        }
        return numDeleted;
    }

    @Override
    public String getBucketLocation(String bucketName) {
        try {
            GetBucketLocationResponse response = timed(PerfMeasurement.FUNC_NAME.GET_BUCKET_LOCATION,
                    () -> this.s3Client.getBucketLocation(r -> r.bucket(bucketName)));
            String location = response.locationConstraintAsString();
            if (location == null || location.isEmpty() || "US".equals(location)) {
                // For backward compatibility reasons, AWS returns an empty location or "US" for us-east-1.
                return "us-east-1";
            }
            if ("EU".equals(location)) {
                return "eu-west-1";
            }
            return location.toLowerCase(Locale.ROOT);
        } catch (S3Exception ex) {
            if (isWrongRegionError(ex)) {
                String correctRegion = recoverBucketRegion(bucketName);
                if (correctRegion != null) {
                    return correctRegion.toLowerCase(Locale.ROOT);
                }
            }
            throw toApiException(ex);
        }
    }

    @Override
    public String getBucketRegionThroughMetadata(String bucketName) {
        try {
            HeadBucketResponse response = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT_METADATA,
                    () -> this.s3Client.headBucket(HeadBucketRequest.builder().bucket(bucketName).build()));
            String region = response.sdkHttpResponse().firstMatchingHeader(BUCKET_REGION_HEADER_NAME).orElse(null);
            return region == null ? null : region.toLowerCase(Locale.ROOT);
        } catch (S3Exception ex) {
            String correctRegion = regionFromErrorHeaders(ex);
            if (correctRegion != null) {
                return correctRegion.toLowerCase(Locale.ROOT);
            }
            throw toApiException(ex);
        }
    }

    @Override
    public S3CompatObject getObject(String bucketName, String key, @Nullable Long start, @Nullable Long end) {
        GetObjectRequest.Builder request = GetObjectRequest.builder()
                .bucket(bucketName)
                .key(key)
                .overrideConfiguration(o -> o.apiCallTimeout(Duration.ofMillis(TIME_OUT)));
        if (start != null) {
            request.range("bytes=" + start + "-" + (end == null ? "" : end));
        }
        ResponseInputStream<GetObjectResponse> response = null;
        try {
            response = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT, () -> this.s3Client.getObject(request.build()));
            GetObjectResponse r = response.response();
            return new S3CompatObject(stripQuotes(r.eTag()), r.contentLength(), r.versionId(), bucketName, key, r.contentRange());
        } catch (S3Exception ex) {
            throw toApiException(ex);
        } finally {
            if (response != null) {
                // Only the response headers are of interest, do not download the content.
                response.abort();
            }
        }
    }

    @Override
    public RemoteObjectMetadata getObjectMetadata(String bucketName, String key, @Nullable String versionId) {
        HeadObjectRequest request = HeadObjectRequest.builder().bucket(bucketName).key(key).versionId(versionId).build();
        try {
            HeadObjectResponse r = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT_METADATA, () -> this.s3Client.headObject(request));
            Map<String, String> rawHeaders = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            r.sdkHttpResponse().headers().forEach((k, v) -> {
                if (!v.isEmpty()) {
                    rawHeaders.put(k, v.get(0));
                }
            });
            return new RemoteObjectMetadata(
                    r.contentLength() == null ? 0 : r.contentLength(),
                    stripQuotes(r.eTag()),
                    r.versionId(),
                    r.lastModified() == null ? null : Date.from(r.lastModified()),
                    r.metadata(),
                    rawHeaders);
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    /** Upload the object, without any verification. */
    private PutResult doPutObject(WriteObjectSpec writeObjectSpec) {
        PutObjectRequest.Builder request = PutObjectRequest.builder()
                .bucket(writeObjectSpec.getBucketName())
                .key(writeObjectSpec.getFilePath())
                .contentLength(writeObjectSpec.getContentLengthToWrite());
        if (writeObjectSpec.getAdditionalBlobMetadata() != null) {
            request.metadata(writeObjectSpec.getAdditionalBlobMetadata());
        }
        if (writeObjectSpec.getClientTimeoutInMs() != null && writeObjectSpec.getClientTimeoutInMs() > 0) {
            request.overrideConfiguration(o -> o.apiCallTimeout(Duration.ofMillis(writeObjectSpec.getClientTimeoutInMs())));
        }
        RequestBody body = RequestBody.fromContentProvider(
                ContentStreamProvider.fromInputStreamSupplier(() -> {
                    try {
                        return writeObjectSpec.getInputStream();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }),
                writeObjectSpec.getContentLengthToWrite(),
                "application/octet-stream");
        try {
            PutObjectResponse response = this.s3Client.putObject(request.build(), body);
            return new PutResult(response.versionId(), stripQuotes(response.eTag()));
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public List<ObjectSummary> listObjectsV2(String bucketName, String prefix, @Nullable Integer maxKeys, PerfMeasurement.FUNC_NAME funcName) {
        checkListFunc(funcName);
        ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                .bucket(bucketName)
                .prefix(prefix)
                .encodingType(EncodingType.URL)
                .optionalObjectAttributes(OptionalObjectAttributes.RESTORE_STATUS);
        if (maxKeys != null) {
            request.maxKeys(maxKeys);
        }
        try {
            return timed(funcName, () -> {
                List<ObjectSummary> summaries = new ArrayList<>();
                ListObjectsV2Response response;
                String continuationToken = null;
                do {
                    final String token = continuationToken;
                    // The SDK decodes the URL encoded keys of the response.
                    response = this.s3Client.listObjectsV2(request.continuationToken(token).build());
                    response.contents().forEach(o -> summaries.add(new ObjectSummary(o.key(), o.size() == null ? 0 : o.size(), stripQuotes(o.eTag()))));
                    continuationToken = response.nextContinuationToken();
                } while (Boolean.TRUE.equals(response.isTruncated()) && continuationToken != null);
                return summaries;
            });
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public List<VersionSummary> listVersions(String bucketName, String key, boolean useUrlEncoding, @Nullable Integer maxKey) {
        ListObjectVersionsRequest.Builder request = ListObjectVersionsRequest.builder().bucket(bucketName).prefix(key);
        if (useUrlEncoding) {
            request.encodingType(EncodingType.URL);
        }
        if (maxKey != null) {
            request.maxKeys(maxKey);
        }
        try {
            return timed(PerfMeasurement.FUNC_NAME.LIST_VERSIONS, () -> {
                List<VersionSummary> versions = new ArrayList<>();
                ListObjectVersionsResponse response;
                do {
                    response = this.s3Client.listObjectVersions(request.build());
                    response.versions().forEach(v -> versions.add(new VersionSummary(v.key(), v.versionId(), stripQuotes(v.eTag()), v.size() == null ? 0 : v.size())));
                    // Delete markers are part of the result: they have versions too, and must be deleted to empty a prefix.
                    response.deleteMarkers().forEach(m -> versions.add(new VersionSummary(m.key(), m.versionId(), null, 0)));
                    request.keyMarker(response.nextKeyMarker()).versionIdMarker(response.nextVersionIdMarker());
                } while (Boolean.TRUE.equals(response.isTruncated()));
                return versions;
            });
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public void deleteObject(String bucketName, String fileKey) {
        try {
            timed(PerfMeasurement.FUNC_NAME.DELETE_OBJECT, () -> this.s3Client.deleteObject(DeleteObjectRequest.builder().bucket(bucketName).key(fileKey).build()));
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public int deleteObjects(String bucketName, List<DeleteRemoteObjectSpec> toDeleteList) {
        if (toDeleteList.isEmpty()) {
            return 0;
        }
        List<ObjectIdentifier> identifiers = toDeleteList.stream()
                .map(o -> ObjectIdentifier.builder().key(o.getFileName()).versionId(o.getObjectVersionId()).build())
                .collect(Collectors.toList());
        DeleteObjectsRequest request = DeleteObjectsRequest.builder()
                .bucket(bucketName)
                .delete(Delete.builder().objects(identifiers).build())
                .build();
        try {
            DeleteObjectsResponse response = timed(PerfMeasurement.FUNC_NAME.DELETE_OBJECTS, () -> this.s3Client.deleteObjects(request));
            if (response.hasErrors() && !response.errors().isEmpty()) {
                throw new S3CompatApiException(200, response.errors().get(0).code(),
                        "DeleteObjects failed for " + response.errors().size() + " objects, first: " + response.errors().get(0), null);
            }
            return response.deleted().size();
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public void copyObject(String sourceBucket, String sourceKey, @Nullable String sourceFileVersionId, String dstBucket, String destKey) {
        CopyObjectRequest request = CopyObjectRequest.builder()
                .sourceBucket(sourceBucket)
                .sourceKey(sourceKey)
                .sourceVersionId(sourceFileVersionId)
                .destinationBucket(dstBucket)
                .destinationKey(destKey)
                .build();
        try {
            timed(PerfMeasurement.FUNC_NAME.COPY_OBJECT, () -> this.s3Client.copyObject(request));
        } catch (S3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public synchronized void setRegion(@Nullable String newRegion) {
        this.region = RegionResolver.resolve(newRegion, endpoint);
        S3Client old = this.s3Client;
        this.s3Client = createS3Client();
        old.close();
    }

    @Override
    public String generatePresignedUrl(String bucketName, String key, int expiryTimeInSec, @Nullable String contentType) {
        int lifetimeInSecs = expiryTimeInSec < 0 ? DEFAULT_PRESIGNED_URL_LIFETIME_SECS : expiryTimeInSec;
        GetObjectRequest.Builder getRequest = GetObjectRequest.builder().bucket(bucketName).key(key);
        if (contentType != null && !contentType.isEmpty()) {
            // Sign the Content-Type header.
            getRequest.overrideConfiguration(o -> o.putHeader("Content-Type", contentType));
        }
        GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
                .signatureDuration(Duration.ofSeconds(lifetimeInSecs))
                .getObjectRequest(getRequest.build())
                .build();
        // Same region, credentials, endpoint and addressing style as the client.
        try (S3Presigner presigner = S3Presigner.builder()
                .region(Region.of(region))
                .endpointOverride(URI.create(RegionResolver.toEndpointUri(endpoint)))
                .credentialsProvider(credentialsProvider())
                .serviceConfiguration(serviceConfiguration())
                .build()) {
            return presigner.presignGetObject(presignRequest).url().toString();
        }
    }

    @Override
    public void close() {
        this.s3Client.close();
    }
}
