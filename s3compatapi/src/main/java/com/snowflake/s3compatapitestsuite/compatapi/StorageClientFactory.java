/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.EnvConstants;
import com.snowflake.s3compatapitestsuite.compatapi.v1.S3CompatStorageClientV1;
import com.snowflake.s3compatapitestsuite.compatapi.v2.S3CompatStorageClientV2;
import org.jetbrains.annotations.Nullable;

/**
 * Creates the storage client for the configured AWS SDK, see {@link EnvConstants#SDK_VERSION}. The SDK
 * specific classes are only loaded when selected.
 */
public final class StorageClientFactory {
    private StorageClientFactory() {
    }

    /**
     * Create a client using the SDK, endpoint and addressing style from {@link EnvConstants}.
     * @param credentials Static credentials, null for anonymous requests.
     * @param region Region the client targets, null to let the client pick the default for the endpoint.
     */
    public static StorageClient create(@Nullable S3CompatCredentials credentials, @Nullable String region) {
        return create(EnvConstants.SDK_VERSION, credentials, region, EnvConstants.ENDPOINT, EnvConstants.PATH_STYLE_ACCESS);
    }

    public static StorageClient create(
            SdkVersion sdkVersion,
            @Nullable S3CompatCredentials credentials,
            @Nullable String region,
            String endpoint,
            boolean pathStyleAccess) {
        switch (sdkVersion) {
            case V1:
                return new S3CompatStorageClientV1(credentials, region, endpoint, pathStyleAccess);
            case V2:
                return new S3CompatStorageClientV2(credentials, region, endpoint, pathStyleAccess);
            default:
                throw new IllegalArgumentException("Unsupported SDK version " + sdkVersion);
        }
    }
}
