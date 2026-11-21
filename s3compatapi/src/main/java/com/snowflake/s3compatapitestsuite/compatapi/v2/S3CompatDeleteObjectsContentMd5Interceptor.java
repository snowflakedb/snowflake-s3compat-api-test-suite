/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi.v2;

import software.amazon.awssdk.core.SdkRequest;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.Header;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.utils.Md5Utils;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/**
 * Adds Content-MD5 to S3 DeleteObjects requests so strict S3-compatible providers accept them. AWS SDK
 * v2.30+ replaced the legacy MD5 header with a CRC32 checksum, which many providers do not understand,
 * and the SDK does not allow requesting MD5 explicitly. Snowflake does the same for its S3COMPAT locations.
 */
public final class S3CompatDeleteObjectsContentMd5Interceptor implements ExecutionInterceptor {

    @Override
    public SdkHttpRequest modifyHttpRequest(Context.ModifyHttpRequest context, ExecutionAttributes executionAttributes) {
        SdkRequest sdkRequest = context.request();
        SdkHttpRequest httpRequest = context.httpRequest();
        if (!(sdkRequest instanceof DeleteObjectsRequest)
                || httpRequest.firstMatchingHeader(Header.CONTENT_MD5).isPresent()
                || !context.requestBody().isPresent()) {
            return httpRequest;
        }
        // The body is bounded: DeleteObjects takes at most 1000 keys per request.
        try (InputStream body = context.requestBody().get().contentStreamProvider().newStream()) {
            String md5 = Md5Utils.md5AsBase64(body);
            return httpRequest.copy(b -> b.putHeader(Header.CONTENT_MD5, md5));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
