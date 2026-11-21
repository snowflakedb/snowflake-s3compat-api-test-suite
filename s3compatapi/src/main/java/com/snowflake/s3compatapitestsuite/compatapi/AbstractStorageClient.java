/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.perf.PerfMeasurement;
import com.snowflake.s3compatapitestsuite.perf.PerfMeasurementRecorder;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.List;
import java.util.function.Supplier;

/**
 * Behavior shared by the SDK v1 and SDK v2 clients: perf measurement and the read-after-write
 * verification of put object.
 */
public abstract class AbstractStorageClient implements StorageClient {
    private static final Logger logger = LogManager.getLogger(AbstractStorageClient.class);

    /** Socket / API call timeout, in MS. */
    protected static final int TIME_OUT = 300_000;
    /** Max number of attempts of one request is derived from this. */
    protected static final int MAX_ERROR_RETRY = 5;
    protected static final String BUCKET_REGION_HEADER_NAME = "x-amz-bucket-region";
    protected static final int DEFAULT_PRESIGNED_URL_LIFETIME_SECS = 3600;

    private boolean measurementPerformance = false;
    private PerfMeasurementRecorder perfMeasurement;

    /** Run an API call, recording its elapsed time if perf measurement is on for {@code funcName}. */
    protected <T> T timed(PerfMeasurement.FUNC_NAME funcName, Supplier<T> call) {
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

    /** Upload the object, without any verification. */
    protected abstract PutResult doPutObject(WriteObjectSpec writeObjectSpec);

    protected static void checkListFunc(PerfMeasurement.FUNC_NAME funcName) {
        if (!(funcName == PerfMeasurement.FUNC_NAME.LIST_OBJECTS_V2 || funcName == PerfMeasurement.FUNC_NAME.LIST_LARGE_NUM_OBJECTS)) {
            throw new IllegalArgumentException("Only LIST_OBJECT_V2 or LIST_LARGE_NUM_OBJECTS allowed, illegal param: " + funcName.name());
        }
    }

    @Override
    public List<ObjectSummary> listObjectsV2(String bucketName, String prefix, Integer maxKeys) {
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
}
