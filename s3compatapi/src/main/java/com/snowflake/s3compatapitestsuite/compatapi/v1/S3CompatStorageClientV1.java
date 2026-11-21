/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi.v1;

import com.amazonaws.AmazonServiceException;
import com.amazonaws.ClientConfiguration;
import com.amazonaws.HttpMethod;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.regions.Region;
import com.amazonaws.regions.RegionUtils;
import com.amazonaws.services.s3.AmazonS3Client;
import com.amazonaws.services.s3.S3ClientOptions;
import com.amazonaws.services.s3.model.AmazonS3Exception;
import com.amazonaws.services.s3.model.CopyObjectRequest;
import com.amazonaws.services.s3.model.DeleteObjectsRequest;
import com.amazonaws.services.s3.model.DeleteObjectsResult;
import com.amazonaws.services.s3.model.GeneratePresignedUrlRequest;
import com.amazonaws.services.s3.model.GetObjectMetadataRequest;
import com.amazonaws.services.s3.model.GetObjectRequest;
import com.amazonaws.services.s3.model.ListObjectsV2Request;
import com.amazonaws.services.s3.model.ListObjectsV2Result;
import com.amazonaws.services.s3.model.ListVersionsRequest;
import com.amazonaws.services.s3.model.ObjectMetadata;
import com.amazonaws.services.s3.model.PutObjectRequest;
import com.amazonaws.services.s3.model.PutObjectResult;
import com.amazonaws.services.s3.model.S3Object;
import com.amazonaws.services.s3.model.S3ObjectSummary;
import com.amazonaws.services.s3.model.S3VersionSummary;
import com.amazonaws.services.s3.model.VersionListing;
import com.snowflake.s3compatapitestsuite.compatapi.AbstractStorageClient;
import com.snowflake.s3compatapitestsuite.compatapi.DeleteRemoteObjectSpec;
import com.snowflake.s3compatapitestsuite.compatapi.ObjectSummary;
import com.snowflake.s3compatapitestsuite.compatapi.PutResult;
import com.snowflake.s3compatapitestsuite.compatapi.RemoteObjectMetadata;
import com.snowflake.s3compatapitestsuite.compatapi.RegionResolver;
import com.snowflake.s3compatapitestsuite.compatapi.S3CompatApiException;
import com.snowflake.s3compatapitestsuite.compatapi.S3CompatCredentials;
import com.snowflake.s3compatapitestsuite.compatapi.S3CompatObject;
import com.snowflake.s3compatapitestsuite.compatapi.VersionSummary;
import com.snowflake.s3compatapitestsuite.compatapi.WriteObjectSpec;
import com.snowflake.s3compatapitestsuite.perf.PerfMeasurement;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * S3Compat storage client on top of the AWS SDK for Java v1.
 */
public class S3CompatStorageClientV1 extends AbstractStorageClient {
    private static final String ENCODING = "UTF-8";

    private final AmazonS3Client s3Client;

    /**
     * Constructor for a s3 compat storage client.
     * @param credentials Static credentials, null for anonymous requests.
     * @param region The region the client targeting. Unknown regions are resolved from the endpoint, see
     *               {@link RegionResolver}. Null means no region override.
     * @param endpoint Endpoint the client would make requests to.
     * @param pathStyleAccess Use path style access instead of virtual host style access.
     */
    public S3CompatStorageClientV1(
            @Nullable S3CompatCredentials credentials,
            @Nullable String region,
            String endpoint,
            boolean pathStyleAccess) {
        this.s3Client = createS3Client(region, credentials, endpoint, pathStyleAccess);
    }

    private static AmazonS3Client createS3Client(
            final @Nullable String region,
            final @Nullable S3CompatCredentials credentials,
            final String endpoint,
            boolean pathStyleAccess) {
        ClientConfiguration clientCfg = new ClientConfiguration();
        clientCfg.withSignerOverride("AWSS3V4SignerType");
        clientCfg.setMaxErrorRetry(MAX_ERROR_RETRY);
        clientCfg.withSocketTimeout(TIME_OUT);
        clientCfg.withTcpKeepAlive(true);
        AmazonS3Client s3Client;
        if (credentials == null) {
            s3Client = new AmazonS3Client((com.amazonaws.auth.AWSCredentials) null, clientCfg);
        } else {
            s3Client = new AmazonS3Client(new BasicAWSCredentials(credentials.getAccessKey(), credentials.getSecretKey()), clientCfg);
        }
        if (region != null) {
            String resolvedRegion = RegionResolver.resolve(region, endpoint);
            s3Client.setSignerRegionOverride(resolvedRegion);
            // Regions SDK v1 does not know (such as "auto") are only used for signing.
            Region knownRegion = RegionUtils.getRegion(resolvedRegion);
            if (knownRegion != null) {
                s3Client.setRegion(knownRegion);
            }
        }
        s3Client.setEndpoint(RegionResolver.toEndpointUri(endpoint));
        s3Client.setS3ClientOptions(S3ClientOptions.builder().setPathStyleAccess(pathStyleAccess).build());
        return s3Client;
    }

    private static S3CompatApiException toApiException(AmazonServiceException ex) {
        return new S3CompatApiException(ex.getStatusCode(), ex.getErrorCode(), ex.getMessage(), ex);
    }

    @Override
    public String getBucketLocation(String bucketName) {
        String regionRes;
        try {
            regionRes = timed(PerfMeasurement.FUNC_NAME.GET_BUCKET_LOCATION, () -> this.s3Client.getBucketLocation(bucketName));
            if ("US".equals(regionRes)) {
                // For backward compatibility reasons, AWS returns "US" for the standard region in
                // us-east-1.
                regionRes = "us-east-1";
            }
        } catch (AmazonS3Exception ex) {
            if (ex.getAdditionalDetails() != null) {
                String correctRegion = ex.getAdditionalDetails().get("Region");
                if (correctRegion != null) {
                    return correctRegion.toLowerCase();
                }
            }
            throw toApiException(ex);
        }
        return regionRes.toLowerCase();
    }

    @Override
    public String getBucketRegionThroughMetadata(String bucketName) {
        GetObjectMetadataRequest objectMetadataRequest = new GetObjectMetadataRequest(bucketName, "");
        try {
            ObjectMetadata om = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT_METADATA, () -> this.s3Client.getObjectMetadata(objectMetadataRequest));
            Object region = om.getRawMetadata().get(BUCKET_REGION_HEADER_NAME);
            if (region != null) {
                return region.toString().toLowerCase();
            }
        } catch (AmazonS3Exception ex) {
            if (ex.getAdditionalDetails() != null) {
                String correctRegion = ex.getAdditionalDetails().get(BUCKET_REGION_HEADER_NAME);
                if (correctRegion != null) {
                    return correctRegion.toLowerCase();
                }
            }
            throw toApiException(ex);
        }
        return null;
    }

    @Override
    public S3CompatObject getObject(String bucketName, String key, @Nullable Long start, @Nullable Long end) {
        S3Object res = null;
        try {
            GetObjectRequest request = new GetObjectRequest(bucketName, key);
            if (start != null) {
                request.setRange(start);
            }
            if (start != null && end != null) {
                request.setRange(start, end);
            }
            request.setSdkClientExecutionTimeout(TIME_OUT);
            res = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT, () -> this.s3Client.getObject(request));
            ObjectMetadata om = res.getObjectMetadata();
            String contentRange = om.getContentRange() != null ? om.getRawMetadataValue("Content-Range").toString() : null;
            return new S3CompatObject(om.getETag(), om.getContentLength(), om.getVersionId(), res.getBucketName(), res.getKey(), contentRange);
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        } finally {
            if (res != null) {
                try {
                    res.close();
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
    }

    @Override
    public RemoteObjectMetadata getObjectMetadata(String bucketName, String key, @Nullable String versionId) {
        GetObjectMetadataRequest objectMetadataRequest = new GetObjectMetadataRequest(bucketName, key);
        if (versionId != null) {
            objectMetadataRequest.setVersionId(versionId);
        }
        try {
            ObjectMetadata om = timed(PerfMeasurement.FUNC_NAME.GET_OBJECT_METADATA, () -> this.s3Client.getObjectMetadata(objectMetadataRequest));
            Map<String, String> rawHeaders = new HashMap<>();
            om.getRawMetadata().forEach((k, v) -> rawHeaders.put(k, String.valueOf(v)));
            return new RemoteObjectMetadata(om.getContentLength(), om.getETag(), om.getVersionId(), om.getLastModified(), om.getUserMetadata(), rawHeaders);
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    protected PutResult doPutObject(WriteObjectSpec writeObjectSpec) {
        ObjectMetadata meta = new ObjectMetadata();
        meta.setContentLength(writeObjectSpec.getContentLengthToWrite());
        if (writeObjectSpec.getAdditionalBlobMetadata() != null) {
            if (meta.getUserMetadata() == null) {
                meta.setUserMetadata(new TreeMap<>());
            }
            writeObjectSpec.getAdditionalBlobMetadata().forEach((key, value) -> meta.getUserMetadata().put(key, value));
        }
        try {
            PutObjectRequest request =
                    new PutObjectRequest(writeObjectSpec.getBucketName(), writeObjectSpec.getFilePath(), writeObjectSpec.getInputStream(), meta);
            if (writeObjectSpec.getClientTimeoutInMs() != null && writeObjectSpec.getClientTimeoutInMs() > 0) {
                request.setSdkClientExecutionTimeout(writeObjectSpec.getClientTimeoutInMs());
            }
            PutObjectResult putResult = this.s3Client.putObject(request);
            return new PutResult(putResult.getVersionId(), putResult.getETag());
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        } catch (IOException e) {
            throw new RuntimeException("Fail to putObject:" + writeObjectSpec.getFilePath(), e);
        }
    }

    @Override
    public List<ObjectSummary> listObjectsV2(String bucketName, String prefix, @Nullable Integer maxKeys, PerfMeasurement.FUNC_NAME funcName) {
        checkListFunc(funcName);
        ListObjectsV2Request listV2Req = new ListObjectsV2Request();
        listV2Req = listV2Req.withBucketName(bucketName);
        listV2Req = listV2Req.withPrefix(prefix);
        if (maxKeys != null) {
            listV2Req.withMaxKeys(maxKeys);
        }
        try {
            final ListObjectsV2Request req = listV2Req;
            return timed(funcName, () -> {
                try {
                    ListObjectsV2Result listV2Res = this.s3Client.listObjectsV2(req);
                    List<ObjectSummary> summaries = fromV2ObjectListing(listV2Res, req);
                    while (listV2Res.getNextContinuationToken() != null && listV2Res.isTruncated()) {
                        listV2Res = this.s3Client.listObjectsV2(req);
                        summaries.addAll(fromV2ObjectListing(listV2Res, req));
                    }
                    return summaries;
                } catch (UnsupportedEncodingException ex) {
                    throw new RuntimeException(ex);
                }
            });
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    private @NotNull List<ObjectSummary> fromV2ObjectListing(@NotNull ListObjectsV2Result listRes,
                                                             @NotNull ListObjectsV2Request listReq)
            throws UnsupportedEncodingException {
        String encodingType = listRes.getEncodingType();
        List<S3ObjectSummary> s3Summaries = listRes.getObjectSummaries();
        String continuationToken = listRes.getNextContinuationToken();
        if (null != continuationToken) {
            listReq.setContinuationToken(continuationToken);
        }
        if (encodingType != null) {
            // Some special logic if we are URL Encoded.
            // First, validate that it is actually url encoding.
            if (!"url".equals(encodingType)) {
                throw new IllegalArgumentException("Unexpected encoding type: " + encodingType);
            }
            for (S3ObjectSummary s3Obj : s3Summaries) {
                s3Obj.setKey(URLDecoder.decode(s3Obj.getKey(), ENCODING));
            }
        }
        List<ObjectSummary> res = new ArrayList<>(s3Summaries.size());
        for (S3ObjectSummary s : s3Summaries) {
            res.add(new ObjectSummary(s.getKey(), s.getSize(), s.getETag()));
        }
        return res;
    }

    @Override
    public List<VersionSummary> listVersions(String bucketName, String key, boolean useUrlEncoding, @Nullable Integer maxKey) {
        try {
            ListVersionsRequest listVersionsReq = new ListVersionsRequest();
            listVersionsReq.withBucketName(bucketName);
            listVersionsReq.withPrefix(key);
            if (useUrlEncoding) {
                listVersionsReq.withEncodingType("url");
            }
            if (maxKey != null) {
                listVersionsReq.withMaxResults(maxKey);
            }
            return timed(PerfMeasurement.FUNC_NAME.LIST_VERSIONS, () -> {
                try {
                    List<VersionSummary> versions = new ArrayList<>();
                    VersionListing vl = this.s3Client.listVersions(listVersionsReq);
                    versions.addAll(fromListVersions(vl));
                    while (vl.isTruncated()) {
                        vl = this.s3Client.listNextBatchOfVersions(vl);
                        versions.addAll(fromListVersions(vl));
                    }
                    return versions;
                } catch (UnsupportedEncodingException e) {
                    throw new RuntimeException(e);
                }
            });
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    private @NotNull List<VersionSummary> fromListVersions(@NotNull VersionListing vl) throws UnsupportedEncodingException {
        String encodingType = vl.getEncodingType();
        List<S3VersionSummary> s3Summaries = vl.getVersionSummaries();
        if (encodingType != null) {
            // Some special logic if we are URL Encoded.
            // First, validate that it is actually url encoding.
            if (!"url".equals(encodingType)) {
                throw new IllegalArgumentException("Unexpected encoding type: " + encodingType);
            }
            for (S3VersionSummary version : s3Summaries) {
                version.setKey(URLDecoder.decode(version.getKey(), ENCODING));
            }
            String prefix = vl.getPrefix();
            if (prefix != null) {
                vl.setPrefix(URLDecoder.decode(prefix, ENCODING));
            }
            String urlEncodedNextKeyMarker = vl.getNextKeyMarker();
            if (null != urlEncodedNextKeyMarker) {
                vl.setNextKeyMarker(URLDecoder.decode(urlEncodedNextKeyMarker, ENCODING));
            }
        }
        List<VersionSummary> res = new ArrayList<>(s3Summaries.size());
        for (S3VersionSummary v : s3Summaries) {
            res.add(new VersionSummary(v.getKey(), v.getVersionId(), v.getETag(), v.getSize()));
        }
        return res;
    }

    @Override
    public void deleteObject(String bucketName, String fileKey) {
        try {
            timed(PerfMeasurement.FUNC_NAME.DELETE_OBJECT, () -> {
                this.s3Client.deleteObject(bucketName, fileKey);
                return null;
            });
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public int deleteObjects(String bucketName, List<DeleteRemoteObjectSpec> toDeleteList) {
        if (toDeleteList.isEmpty()) {
            return 0;
        }
        List<DeleteObjectsRequest.KeyVersion> kvList = new ArrayList<>(toDeleteList.size());
        for (DeleteRemoteObjectSpec objectSpec : toDeleteList) {
            kvList.add(new DeleteObjectsRequest.KeyVersion(objectSpec.getFileName(), objectSpec.getObjectVersionId()));
        }
        try {
            DeleteObjectsRequest dor = new DeleteObjectsRequest(bucketName);
            dor.setKeys(kvList);
            DeleteObjectsResult result = timed(PerfMeasurement.FUNC_NAME.DELETE_OBJECTS, () -> this.s3Client.deleteObjects(dor));
            return result.getDeletedObjects().size();
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public void copyObject(String sourceBucket, String sourceKey, @Nullable String sourceFileVersionId, String dstBucket, String destKey) {
        CopyObjectRequest cpReq;
        if (sourceFileVersionId != null) {
            cpReq = new CopyObjectRequest(sourceBucket, sourceKey, sourceFileVersionId, dstBucket, destKey);
        } else {
            cpReq = new CopyObjectRequest(sourceBucket, sourceKey, dstBucket, destKey);
        }
        try {
            timed(PerfMeasurement.FUNC_NAME.COPY_OBJECT, () -> this.s3Client.copyObject(cpReq));
        } catch (AmazonS3Exception ex) {
            throw toApiException(ex);
        }
    }

    @Override
    public void setRegion(@Nullable String region) {
        Region knownRegion = RegionUtils.getRegion(region);
        if (knownRegion != null) {
            this.s3Client.setRegion(knownRegion);
        }
        this.s3Client.setSignerRegionOverride(region);
    }

    @Override
    public String generatePresignedUrl(String bucketName, String key, int expiryTimeInSec, @Nullable String contentType) {
        int lifetimeInSecs = expiryTimeInSec < 0 ? DEFAULT_PRESIGNED_URL_LIFETIME_SECS : expiryTimeInSec;
        Date expiration = new Date(System.currentTimeMillis() + lifetimeInSecs * 1000L);
        GeneratePresignedUrlRequest presignedUrlRequest = new GeneratePresignedUrlRequest(bucketName, key);
        presignedUrlRequest.withExpiration(expiration).withMethod(HttpMethod.GET);
        if (contentType != null && !contentType.isEmpty()) {
            presignedUrlRequest.withContentType(contentType);
        }
        return this.s3Client.generatePresignedUrl(presignedUrlRequest).toString();
    }

    @Override
    public void close() {
        this.s3Client.shutdown();
    }
}
