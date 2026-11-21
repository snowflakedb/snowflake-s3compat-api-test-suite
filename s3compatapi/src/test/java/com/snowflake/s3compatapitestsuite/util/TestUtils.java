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
     *                          the error code is made up by the SDK and differs between SDK v1 and v2.
     * @param expectedMsg Expected error message.
     * @throws Exception
     */
    public static void functionCallThrowsException(CodeBlockThrows cbt, Integer expectedStatusCode, String expectedErrorCode, String expectedMsg) throws Exception {
        try {
            cbt.invoke();
        } catch (S3CompatApiException ex) {
            Assertions.assertEquals(expectedStatusCode, ex.getStatusCode());
            Assertions.assertTrue(Arrays.asList(expectedErrorCode.split("\\|")).contains(ex.getErrorCode()),
                    "Expected error code " + expectedErrorCode + " but got " + ex.getErrorCode());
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
     * Operations tested.
     */
    public enum OPERATIONS {
        GET_BUCKET_LOCATION,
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
