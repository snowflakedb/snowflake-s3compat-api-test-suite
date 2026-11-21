/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * SDK neutral view of an error response returned by the S3-compatible service. Both the v1
 * (AmazonS3Exception) and v2 (S3Exception) clients convert service errors to this type, so the tests
 * can assert on the HTTP status and S3 error code regardless of the SDK in use.
 */
public class S3CompatApiException extends RuntimeException {
    private final int statusCode;
    private final String errorCode;

    public S3CompatApiException(int statusCode, String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.statusCode = statusCode;
        this.errorCode = errorCode;
    }

    public int getStatusCode() {
        return statusCode;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
