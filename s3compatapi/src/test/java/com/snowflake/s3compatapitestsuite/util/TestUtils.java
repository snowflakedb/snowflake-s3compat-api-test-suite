/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.util;

import com.snowflake.s3compatapitestsuite.compatapi.S3CompatApiException;
import org.junit.jupiter.api.Assertions;

import java.util.Arrays;

public class TestUtils {
    /**
     * Expect exception from function call
     * @param cbt The function call that would throw exception
     * @param expectedStatusCode Expected status code from the exception
     * @param expectedErrorCode Expected error code from the exception. Several acceptable codes can be given
     *                          separated by '|'; this is for HEAD requests, which have no response body, so
     *                          the error code is made up by the SDK.
     * @param expectedMsg Expected error message.
     * @throws Exception
     */
    public static void functionCallThrowsException(CodeBlockThrows cbt, Integer expectedStatusCode, String expectedErrorCode, String expectedMsg) throws Exception {
        try {
            cbt.invoke();
        } catch (S3CompatApiException ex) {
            Assertions.assertEquals(expectedStatusCode, ex.getStatusCode());
            // A HEAD response has no body: the SDK may not provide an error code, then only the status is verified.
            if (ex.getErrorCode() != null) {
                Assertions.assertTrue(Arrays.asList(expectedErrorCode.split("\\|")).contains(ex.getErrorCode()),
                        "Expected error code " + expectedErrorCode + " but got " + ex.getErrorCode());
            }
            // error message does not need to exactly like aws response
            // Assertions.assertEquals(expectedMsg, ex.getErrorMessage());
            return;
        } catch (Exception ex) {
            Assertions.fail("Expected an S3CompatApiException, but got " + ex, ex);
        }
        // Should be un-reachable
        throw new Exception("Expected an S3CompatApiException, but no exception caught.");
    }

    /**
     * Expect a client error from function call, for the authentication / authorization negative cases and the lookup of a missing bucket. AWS S3 answers 403, other services may
     * answer with another 4xx status code (for example 401 or 400); per the Readme, troubleshooting item 2,
     * that is accepted as long as the service returns a reasonable error. The call still fails if there is no
     * error, if the status is not a 4xx (so 2xx, 3xx, 5xx fail), or if the failure is not an error response of
     * the service (timeouts, connection errors...).
     *
     * @param cbt The function call that would throw exception
     * @param expectedStatusCode Status code AWS S3 returns, for example 403
     * @param expectedErrorCode Error code AWS S3 returns, for example "InvalidAccessKeyId"
     * @param expectedMsg Expected error message, not verified.
     */
    public static void functionCallThrowsAuthException(CodeBlockThrows cbt, Integer expectedStatusCode, String expectedErrorCode, String expectedMsg) throws Exception {
        try {
            cbt.invoke();
        } catch (S3CompatApiException ex) {
            assertClientErrorStatus(expectedStatusCode, expectedErrorCode, ex.getStatusCode(), ex.getErrorCode());
            return;
        } catch (Exception ex) {
            Assertions.fail("Expected an S3CompatApiException, but got " + ex, ex);
        }
        throw new Exception("Expected an S3CompatApiException, but no exception caught.");
    }

    /**
     * Check the status of a negative case answered by the service: exactly the expected status is fine, any
     * other 4xx is accepted with a log line, anything else fails. The error code is only compared when the SDK
     * provides one (a HEAD response has no body).
     */
    public static void assertClientErrorStatus(Integer expectedStatusCode, String expectedErrorCode, int actualStatusCode, String actualErrorCode) {
        if (expectedStatusCode == actualStatusCode && (expectedErrorCode == null || actualErrorCode == null || Arrays.asList(expectedErrorCode.split("\\|")).contains(actualErrorCode))) {
            return;
        }
        Assertions.assertTrue(actualStatusCode >= 400 && actualStatusCode < 500,
                "negative case: expected a 4xx error like " + expectedStatusCode + " " + expectedErrorCode
                        + ", got " + actualStatusCode + " " + actualErrorCode);
        System.out.println("negative case: expected " + expectedStatusCode + " " + expectedErrorCode + ", got "
                + actualStatusCode + " " + actualErrorCode + " (accepted per Readme troubleshooting 2)");
    }

    /**
     * Expect an error response with the given status (404) and error code, or else a 400. A service can reject the
     * wrong signing region (400) before it checks whether the bucket exists (404). No other status is accepted.
     *
     * @param cbt The function call that would throw exception
     * @param expectedStatusCode Expected status code, 404
     * @param expectedErrorCode Expected error code for the expected status code, see {@link #functionCallThrowsException}
     * @param expectedMsg Expected error message, not verified.
     */
    public static void functionCallThrowsExceptionOrBadRequest(CodeBlockThrows cbt, Integer expectedStatusCode, String expectedErrorCode, String expectedMsg) throws Exception {
        try {
            cbt.invoke();
        } catch (S3CompatApiException ex) {
            if (ex.getStatusCode() == 400) {
                System.out.println("negative case: expected " + expectedStatusCode + " " + expectedErrorCode + ", got "
                        + ex.getStatusCode() + " " + ex.getErrorCode() + " (accepted)");
                return;
            }
            Assertions.assertEquals(expectedStatusCode, ex.getStatusCode());
            if (ex.getErrorCode() != null) {
                Assertions.assertTrue(Arrays.asList(expectedErrorCode.split("\\|")).contains(ex.getErrorCode()),
                        "Expected error code " + expectedErrorCode + " but got " + ex.getErrorCode());
            }
            return;
        } catch (Exception ex) {
            Assertions.fail("Expected an S3CompatApiException, but got " + ex, ex);
        }
        throw new Exception("Expected an S3CompatApiException, but no exception caught.");
    }

    /**
     * Expect a region lookup for a bucket that does not exist, or whose name is invalid, to either fail with a 4xx
     * service error or return a non-empty region. The HEAD request of the lookup gets an error, but the follow-up
     * requests of the lookup may still report a region, for example "expecting 'us-east-1'" from the global endpoint of
     * a service when the lookup is signed with another region; the error then surfaces on the next real request.
     * Fails on an empty region, a status that is not a 4xx (so 3xx and 5xx fail) or a failure that is not an
     * error response of the service (timeouts, connection errors...).
     *
     * @param what What is looked up, for the log.
     * @param lookup The region lookup.
     */
    public static void lookupThrowsClientErrorOrReturnsRegion(String what, java.util.function.Supplier<String> lookup) {
        String region;
        try {
            region = lookup.get();
        } catch (S3CompatApiException ex) {
            Assertions.assertTrue(ex.getStatusCode() >= 400 && ex.getStatusCode() < 500,
                    what + ": expected a 4xx error or a region, the lookup threw " + ex.getStatusCode() + " " + ex.getErrorCode());
            System.out.println(what + ": lookup threw " + ex.getStatusCode() + " " + ex.getErrorCode());
            return;
        }
        Assertions.assertTrue(region != null && !region.isEmpty(),
                what + ": expected a 4xx error or a region, the lookup returned an empty region");
        System.out.println(what + ": lookup returned region " + region);
    }

    /**
     * Operations tested.
     */
    public enum OPERATIONS {
        GET_BUCKET_REGION,
        GET_OBJECT,
        GET_OBJECT_METADATA,
        PUT_OBJECT,
        LIST_OBJECTS,
        LIST_OBJECTS_V2,
        LIST_VERSIONS,
        LIST_NEXT_BATCH_OF_VERSIONS,
        DELETE_OBJECT,
        DELETE_OBJECTS,
        COPY_OBJECT,
        SET_REGION,
        GENERATE_PRESIGNED_URL;
    }
}
