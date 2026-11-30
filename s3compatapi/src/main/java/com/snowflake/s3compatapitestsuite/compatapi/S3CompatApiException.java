/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

/**
 * An error response returned by the S3-compatible service: the HTTP status and the S3 error code. The client converts
 * the SDK's service exceptions to this type, so the tests only deal with the status and the code.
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
