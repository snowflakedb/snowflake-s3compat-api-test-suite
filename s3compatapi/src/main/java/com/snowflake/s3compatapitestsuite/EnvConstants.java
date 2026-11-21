/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite;

import com.google.common.base.Strings;
import com.snowflake.s3compatapitestsuite.compatapi.RegionResolver;
import com.snowflake.s3compatapitestsuite.compatapi.SdkVersion;
import com.snowflake.s3compatapitestsuite.options.CliOptions;

import java.util.Map;

public class EnvConstants {
    /**
     * A non-existing bucket.
     */
    public static final String NOT_EXISTING_BUCKET = "sf-non-existing-bucket";
    /**
     * A prefix under region {@value  BUCKET_AT_REGION_1}
     */
    public static final String PREFIX_FOR_BUCKET_AT_REG_1 = "test-suite/ops";
    /**
     * A local file for testing.
     */
    public static final String LOCAL_FILE_PATH_1 = "src/main/resources/test1.txt";
    /**
     * A second local file for testing.
     */
    public static final String LOCAL_FILE_PATH_2 = "src/main/resources/test2.json";
    /**
     * A third file name for testing.
     */
    public static final String LARGE_FILE_NAME = "src/main/resources/largeFile.txt";

    /** A prefix under under bucket {@value  BUCKET_AT_REGION_1}*/
    public static final String PERFSTAT_PREFIX = "test-suite/perfstat";
    /**
     * *************************************************************************************************
     * *********** Below values are read from environment variables or system properties (-D). ********
     *    [variables]                    [description]
     *  END_POINT                  (required) End point that can route to the provided bucket.
     *  BUCKET_NAME_1              (required) The bucket name, locate at REGION_1. Versioning is optional.
     *  S3COMPAT_ACCESS_KEY        (required) Access key to used to authenticate the request to above bucket.
     *  S3COMPAT_SECRET_KEY        (required) Secret key to used to authenticate the request to above bucket.
     *  REGION_1                   Region for the first bucket, like us-east-1. When blank or unknown, it is
     *                             derived from the end point: "auto" for Cloudflare R2, "us-west-2" otherwise.
     *  REGION_2                   Region that is different than REGION_1, like us-west-2. Defaults to
     *                             "us-east-1" ("us-west-2" if REGION_1 is us-east-1).
     *  NOT_ACCESSIBLE_BUCKET      A bucket that is not accessible by the provided keys, at REGION_1. The
     *                             negative tests for it are skipped when it is not provided.
     *  PREFIX_FOR_PAGE_LISTING    The prefix for testing listing large num of objects, at BUCKET_NAME_1, it
     *                             needs to have over 1000 objects. When not provided, the test suite creates
     *                             (and removes) those objects itself.
     *  PAGE_LISTING_TOTAL_SIZE    The total size of objects on the above prefix: PREFIX_FOR_PAGE_LISTING.
     *                             Required when PREFIX_FOR_PAGE_LISTING is provided.
     *  S3COMPAT_SDK_VERSION       AWS SDK to test with: v2 (default) or v1.
     *  PATH_STYLE_ACCESS          true to use path style access, default false (virtual host style).
     * *************************************************************************************************
     */
    /**
     * An endpoint the client will make requests to. eg: "s3.amazonaws.com"
     */
    public static String ENDPOINT = "";
    /**
     * A region that a bucket locates, and it should correspond to s3 region. eg: "us-east-1"
     */
    public static String REGION_1 = "";
    /**
     * False when REGION_1 was not provided or is unknown, so {@value REGION_1} is only a default signing region
     * derived from the end point and not necessarily the region the service reports for the bucket.
     */
    public static boolean REGION_1_SPECIFIED = false;
    /**
     * Another region that is different from region {@value  REGION_1}. eg: "us-west-2"
     */
    public static String REGION_2 = "";
    /**
     * A bucket locates at region {@value  REGION_1}.
     */
    public static String BUCKET_AT_REGION_1 = "";
    /**
     * Access key for {@value BUCKET_AT_REGION_1}
     */
    public static String ACCESS_KEY = "";
    /**
     * Secret key for {@value BUCKET_AT_REGION_1}
     */
    public static String SECRET_KEY = "";
    /**
     * A bucket locates at region {@value  REGION_1} but the provided credentials do not have access to.
     * Empty if not provided.
     */
    public static String BUCKET_EXISTS_BUT_NOT_ACCESSIBLE = "";
    /**
     * A prefix under bucket {@value  BUCKET_AT_REGION_1} which should contain over 1000 files, this is for page listing tests.
     * Empty if not provided, then the page listing test creates the files itself.
     */
    public static String PREFIX_FOR_PAGE_LISTING_AT_REG_1 = "";
    /**
     * The total number of files under prefix {@value  PREFIX_FOR_PAGE_LISTING_AT_REG_1}, it must > 1000
     */
    public static int PAGE_LISTING_TOTAL_SIZE = 0;
    /**
     * The AWS SDK used by the clients.
     */
    public static SdkVersion SDK_VERSION = SdkVersion.DEFAULT;
    /**
     * Use path style access instead of virtual host style access.
     */
    public static boolean PATH_STYLE_ACCESS = false;

    /**
     * Environment variables.
     */
    public static Map<String, String> env = System.getenv();

    /**
     * Read the necessary variables to enable tests.
     */
    public static void setUpParameterValues() {
        CliOptions options = new CliOptions();
        ENDPOINT = getConstantValue(CliOptions.S3COMPAT_OPTIONS.END_POINT, options);
        BUCKET_AT_REGION_1 = getConstantValue(CliOptions.S3COMPAT_OPTIONS.BUCKET_1, options);
        ACCESS_KEY = getConstantValue(CliOptions.S3COMPAT_OPTIONS.S3COMPAT_ACCESS_KEY, options);
        SECRET_KEY = getConstantValue(CliOptions.S3COMPAT_OPTIONS.S3COMPAT_SECRET_KEY, options);
        String region1 = getOptionalValue(CliOptions.S3COMPAT_OPTIONS.REGION_1, options);
        REGION_1_SPECIFIED = !RegionResolver.isUnknown(region1);
        REGION_1 = RegionResolver.resolve(region1, ENDPOINT).toLowerCase();
        String region2 = getOptionalValue(CliOptions.S3COMPAT_OPTIONS.REGION_2, options);
        if (RegionResolver.isUnknown(region2)) {
            region2 = "us-east-1".equals(REGION_1) ? "us-west-2" : "us-east-1";
        }
        REGION_2 = region2.toLowerCase();
        BUCKET_EXISTS_BUT_NOT_ACCESSIBLE = getOptionalValue(CliOptions.S3COMPAT_OPTIONS.BUCKET_EXISTS_BUT_NOT_ACCESSIBLE, options);
        PREFIX_FOR_PAGE_LISTING_AT_REG_1 = getOptionalValue(CliOptions.S3COMPAT_OPTIONS.PREFIX_FOR_PAGE_LISTING, options);
        if (PREFIX_FOR_PAGE_LISTING_AT_REG_1.isEmpty()) {
            PAGE_LISTING_TOTAL_SIZE = 0;
        } else {
            PAGE_LISTING_TOTAL_SIZE = Integer.parseInt(getConstantValue(CliOptions.S3COMPAT_OPTIONS.PAGE_LISTING_TOTAL_SIZE, options));
        }
        SDK_VERSION = SdkVersion.parse(getOptionalValue(CliOptions.S3COMPAT_OPTIONS.S3COMPAT_SDK_VERSION, options));
        PATH_STYLE_ACCESS = Boolean.parseBoolean(getOptionalValue(CliOptions.S3COMPAT_OPTIONS.PATH_STYLE_ACCESS, options));
    }

    /**
     * Get the value of the option for testing. Return the environment variable, otherwise return the system property.
     *
     * @param opt        The option name.
     * @param cliOptions Command line options
     * @return The value for the option
     * @throws RuntimeException if the option is not set
     */
    public static String getConstantValue(CliOptions.S3COMPAT_OPTIONS opt, CliOptions cliOptions) {
        String value = getOptionalValue(opt, cliOptions);
        if (Strings.isNullOrEmpty(value)) {
            cliOptions.outputOptionsInfo();
            throw new RuntimeException("Please provide environment variable " + opt.getOptionName());
        }
        return value;
    }

    /**
     * Same as {@link #getConstantValue}, but returns an empty string when the option is not set.
     */
    public static String getOptionalValue(CliOptions.S3COMPAT_OPTIONS opt, CliOptions cliOptions) {
        String optionName = opt.getOptionName();
        String value = env.get(optionName);
        if (Strings.isNullOrEmpty(value)) {
            value = cliOptions.getOptionValue(opt);
        }
        return Strings.isNullOrEmpty(value) ? "" : value.trim();
    }
}
