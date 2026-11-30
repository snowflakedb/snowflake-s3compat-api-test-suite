/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.EnvConstants;
import com.snowflake.s3compatapitestsuite.util.TestUtils;

import org.junit.jupiter.api.*;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Test s3compat api calls needed for Snowflake.
 * See the Readme for the environment variables to provide.
 */
class S3CompatApiTest {
    /**
     * A client signed with the default region ("auto" for Cloudflare R2 endpoints, "us-west-2" otherwise), used to look up the
     * region of a bucket.
     */
    private static StorageClient clientWithDefaultRegion;
    /** A client created with region TestConstants.region1 provided. */
    private static StorageClient clientWithRegion1;
    /** A client created with region TestConstants.region2 provided. */
    private static StorageClient clientWithRegion2;
    /** A client created with an invalid access key id. */
    private static StorageClient clientWithInvalidKeyId;
    /** A client created with an invalid secret key id. */
    private static StorageClient clientWithInvalidSecret;
    /** A client created without providing any credentials. */
    private static StorageClient clientWithNoCredentials;
    /** Valid credentials. */
    private static S3CompatCredentials credentials;
    /** Objects for the page listing tests, created on first use. */
    private static PageListingFixture pageListingFixture;
    /** The client that created the page listing objects, it outlives the clients of the single tests. */
    private static StorageClient pageListingClient;
    /** A prefix will be updated for each test. */
    private static String prefix = "";
    @BeforeEach
    public void setupBase() throws RuntimeException{
        EnvConstants.setUpParameterValues();
        credentials = new S3CompatCredentials(EnvConstants.ACCESS_KEY, EnvConstants.SECRET_KEY);
        S3CompatCredentials wrongKeyId = new S3CompatCredentials(nonExistingAccessKeyId(credentials.getAccessKey()), credentials.getSecretKey());
        S3CompatCredentials wrongSecret = new S3CompatCredentials(credentials.getAccessKey(), "invalid_key_id");
        clientWithRegion1 = new S3CompatStorageClient(credentials, EnvConstants.REGION_1);
        clientWithRegion2 = new S3CompatStorageClient(credentials, EnvConstants.REGION_2);
        clientWithDefaultRegion = new S3CompatStorageClient(credentials, null);
        clientWithInvalidKeyId = new S3CompatStorageClient(wrongKeyId, EnvConstants.REGION_1);
        clientWithInvalidSecret = new S3CompatStorageClient(wrongSecret, EnvConstants.REGION_1);
        clientWithNoCredentials = new S3CompatStorageClient(null, EnvConstants.REGION_1);
    }
    /**
     * An access key id that does not exist but looks like a real one (same length and characters), as some
     * services validate the format of the access key id before looking it up.
     */
    static String nonExistingAccessKeyId(String accessKeyId) {
        char last = accessKeyId.charAt(accessKeyId.length() - 1);
        char other;
        if (Character.isDigit(last)) {
            other = (char) ('0' + (last - '0' + 1) % 10);
        } else if (Character.isUpperCase(last)) {
            other = (char) ('A' + (last - 'A' + 1) % 26);
        } else if (Character.isLowerCase(last)) {
            other = (char) ('a' + (last - 'a' + 1) % 26);
        } else {
            other = 'X';
        }
        return accessKeyId.substring(0, accessKeyId.length() - 1) + other;
    }
    @AfterEach
    public void closeClients() {
        for (StorageClient client : Arrays.asList(clientWithRegion1, clientWithRegion2, clientWithDefaultRegion,
                clientWithInvalidKeyId, clientWithInvalidSecret, clientWithNoCredentials)) {
            client.close();
        }
    }
    @AfterAll
    public static void tearDown() {
        // Delete all versions of files that we uploaded to each prefix during each test.
        try (StorageClient client = new S3CompatStorageClient(credentials, EnvConstants.REGION_1)) {
            if (pageListingFixture != null) {
                pageListingFixture.close();
                pageListingClient.close();
            }
            for (TestUtils.OPERATIONS op : TestUtils.OPERATIONS.values()) {
                updatePrefixForTestCase(op);
                deleteAllUnder(client, prefix);
                // Destination of the copy object test.
                deleteAllUnder(client, "dst1_" + prefix);
            }
        } catch (Exception e) {
            System.out.println("S3Compat API Test Cleanup fail. " + e);
            e.printStackTrace();
        }
    }
    /** Delete all the objects, including all versions if the service supports listing versions, under a prefix. */
    private static void deleteAllUnder(StorageClient client, String prefixToDelete) {
        List<DeleteRemoteObjectSpec> toDeleteList = new ArrayList<>();
        try {
            for (VersionSummary v : client.listVersions(EnvConstants.BUCKET_AT_REGION_1, prefixToDelete, true /* useEncodeUrl*/, null /* maxKey */)) {
                toDeleteList.add(new DeleteRemoteObjectSpec(v.getKey(), v.getVersionId()));
            }
        } catch (Exception e) {
            // in case listVersions is not supported, delete the current objects.
            toDeleteList.clear();
            for (ObjectSummary o : client.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, prefixToDelete, null /* maxKeys */)) {
                toDeleteList.add(new DeleteRemoteObjectSpec(o.getKey()));
            }
        }
        for (int from = 0; from < toDeleteList.size(); from += 1000) {
            client.deleteObjects(EnvConstants.BUCKET_AT_REGION_1, toDeleteList.subList(from, Math.min(from + 1000, toDeleteList.size())));
        }
    }
    /** The negative tests on a bucket that exists but is not accessible need one, see NOT_ACCESSIBLE_BUCKET. */
    private static boolean hasNotAccessibleBucket() {
        if (EnvConstants.BUCKET_EXISTS_BUT_NOT_ACCESSIBLE.isEmpty()) {
            System.out.println("WARNING: NOT_ACCESSIBLE_BUCKET is not provided, skipping the checks on a bucket that is not accessible.");
            return false;
        }
        return true;
    }
    @Test
    void getBucketLocation() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.GET_BUCKET_LOCATION);
        // positive tests:
        if (EnvConstants.REGION_1_SPECIFIED) {
            if (!clientWithRegion1.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1).equals(EnvConstants.REGION_1)) {
                // If getting bucket region through metadata request fails, see
                // Troubleshooting section in Readme.md.
                Assertions.assertEquals(EnvConstants.REGION_1, clientWithRegion1.getBucketRegionThroughMetadata(EnvConstants.BUCKET_AT_REGION_1));
            }
            if (!clientWithDefaultRegion.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1).equals(EnvConstants.REGION_1)) {
                Assertions.assertEquals(EnvConstants.REGION_1, clientWithRegion2.getBucketRegionThroughMetadata(EnvConstants.BUCKET_AT_REGION_1));
            }
            if (!clientWithRegion2.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1).equals(EnvConstants.REGION_1)) {
                Assertions.assertEquals(EnvConstants.REGION_1, clientWithDefaultRegion.getBucketRegionThroughMetadata(EnvConstants.BUCKET_AT_REGION_1));
            }
        } else {
            // REGION_1 is unknown: there is no expected region to compare to, the clients signed with the default
            // region for the endpoint. The service must report the region of the bucket, and that region must
            // be usable to sign requests.
            String reportedRegion = clientWithRegion1.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1);
            if (reportedRegion == null || reportedRegion.isEmpty()) {
                reportedRegion = clientWithRegion1.getBucketRegionThroughMetadata(EnvConstants.BUCKET_AT_REGION_1);
            }
            Assertions.assertTrue(reportedRegion != null && !reportedRegion.isEmpty(),
                    "The service reported no region for the bucket, neither through getBucketLocation nor through x-amz-bucket-region");
            try (StorageClient clientWithReportedRegion = new S3CompatStorageClient(credentials, reportedRegion)) {
                Assertions.assertNotNull(clientWithReportedRegion.getBucketRegionThroughMetadata(EnvConstants.BUCKET_AT_REGION_1),
                        "Requests signed with the region reported by the service, " + reportedRegion + ", are not accepted");
            }
        }
        // Negative test: bucket does not exist. The default region may not be the region of the service, then it
        // answers with a region error instead of NoSuchBucket: any 4xx is accepted.
        TestUtils.functionCallThrowsAuthException(() -> clientWithDefaultRegion.getBucketLocation(EnvConstants.NOT_EXISTING_BUCKET),
                404 /* expectedStatusCode */,
                "NoSuchBucket" /* expectedErrorCode */,
                "The specified bucket does not exist" /* expectedErrorMsg */);
        // Negative test: invalid access key
        TestUtils.functionCallThrowsAuthException(() -> clientWithInvalidKeyId.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1),
                403 /* expectedStatusCode */,
                "InvalidAccessKeyId" /* expectedErrorCode */,
                "The AWS Access Key Id you provided does not exist in our records." /* expectedErrorMsg */);
        // Negative test: invalid secret key
        TestUtils.functionCallThrowsAuthException(() -> clientWithInvalidSecret.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1),
                403 /* expectedStatusCode */,
                "SignatureDoesNotMatch" /* expectedErrorCode */,
                "The request signature we calculated does not match the signature you provided. Check your key and signing method." /* expectedErrorMsg */);
        // Negative test: no credentials provided, access denied.
        TestUtils.functionCallThrowsAuthException(() -> clientWithNoCredentials.getBucketLocation(EnvConstants.BUCKET_AT_REGION_1),
                403 /* expectedStatusCode */,
                "AccessDenied" /* expectedErrorCode */,
                "Access Denied");
        // Negative test: get bucket location for an existing but not accessible bucket name.
        if (hasNotAccessibleBucket()) {
            TestUtils.functionCallThrowsAuthException(() -> clientWithRegion1.getBucketLocation(EnvConstants.BUCKET_EXISTS_BUT_NOT_ACCESSIBLE),
                    403 /* expectedStatusCode */,
                    "AccessDenied" /* expectedErrorCode */,
                    "Access Denied");
        }
        // Negative test: invalid bucket name.
        TestUtils.functionCallThrowsException(() -> clientWithRegion1.getBucketLocation("invalid bucket name"),
                400 /* expectedStatusCode */,
                "InvalidBucketName" /* expectedErrorCode */,
                "The specified bucket is not valid.");
    }
    @Test
    void putObject() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.PUT_OBJECT);
        // Positive test: put a file successfully
        clientWithRegion1.putObject(EnvConstants.BUCKET_AT_REGION_1, prefix, EnvConstants.LOCAL_FILE_PATH_1);
        // Positive test: put a file with user metadata
        testPutObjectWithUserMetadata();
        // Negative test: put object on a non-existing bucket
        TestUtils.functionCallThrowsException(() -> clientWithRegion2.putObject(EnvConstants.NOT_EXISTING_BUCKET, prefix, EnvConstants.LOCAL_FILE_PATH_1),
                404 /* expectedStatusCode */,
                "NoSuchBucket" /* expectedErrorCode */ ,
                "The specified bucket does not exist" /* expectedRegionFromExceptionMsg */);
        // Negative test: put object by providing invalid access key id
        TestUtils.functionCallThrowsAuthException(() -> clientWithInvalidKeyId.putObject(EnvConstants.BUCKET_AT_REGION_1, prefix, EnvConstants.LOCAL_FILE_PATH_1),
                403 /* expectedStatusCode */,
                "InvalidAccessKeyId" /* expectedErrorCode */,
                "The AWS Access Key Id you provided does not exist in our records." /* expectedErrorMsg */);
        // Negative test: put object by providing invalid secret key
        TestUtils.functionCallThrowsAuthException(() -> clientWithInvalidSecret.putObject(EnvConstants.BUCKET_AT_REGION_1, prefix, EnvConstants.LOCAL_FILE_PATH_1),
                403 /* expectedStatusCode */,
                "SignatureDoesNotMatch" /* expectedErrorCode */,
                "The request signature we calculated does not match the signature you provided. Check your key and signing method." /* expectedErrorMsg */);
        // Negative test: put object to an existing but not accessible bucket.
        if (hasNotAccessibleBucket()) {
            TestUtils.functionCallThrowsAuthException(() -> clientWithRegion1.putObject(EnvConstants.BUCKET_EXISTS_BUT_NOT_ACCESSIBLE, prefix, EnvConstants.LOCAL_FILE_PATH_1),
                    403 /* expectedStatusCode */,
                    "AccessDenied" /* expectedErrorCode */,
                    "Access Denied");
        }
    }
    private void testPutObjectWithUserMetadata() throws IOException {
        updatePrefixForTestCase(TestUtils.OPERATIONS.PUT_OBJECT);
        Map<String, String> addiontalMetadata = new TreeMap<>();
        addiontalMetadata.putIfAbsent("user", "sf");
        File file = new File(EnvConstants.LOCAL_FILE_PATH_2);
        String filePath = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_2;
        WriteObjectSpec writeObjectSpec = new WriteObjectSpec(
                EnvConstants.BUCKET_AT_REGION_1 /* bucketName*/,
                filePath /* filePath */,
                () -> new FileInputStream(file) /* contentsSupplier */,
                file.length() /* contentLength */,
                null /* clientTimeoutInMs */,
                addiontalMetadata);
        PutResult res = clientWithRegion1.putObject(writeObjectSpec);
        // verify tha the object is successfully put
        RemoteObjectMetadata metadata = clientWithRegion1.getObjectMetadata(EnvConstants.BUCKET_AT_REGION_1, filePath, res.getVersionId());
        Assertions.assertNotNull(metadata.getObjectUserMetadata());
        Assertions.assertEquals(addiontalMetadata.get("user"), metadata.getObjectUserMetadata().get("user"));
        Assertions.assertEquals(file.length(), metadata.getObjectContentLength());
    }
    /**
     * Put a file with the size of 5GB, the maximum size of a single put request. It takes a while, to skip it
     * exclude the "large-object" tag: -Ds3compat.excludedGroups=large-object
     */
    @Test
    @Tag("large-object")
    void putObjectUpTo5GB() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.PUT_OBJECT);
        long size_5GB = 5368709120L;
        File file = new File(EnvConstants.LARGE_FILE_NAME);
        try {
            file.createNewFile();
            try (RandomAccessFile raf = new RandomAccessFile(file, "rw")) {
                raf.setLength(size_5GB);
            }
            String filePath = prefix + "/" + EnvConstants.LARGE_FILE_NAME;
            // Put the object, should success without error.
            clientWithRegion1.putObject(EnvConstants.BUCKET_AT_REGION_1, filePath, EnvConstants.LARGE_FILE_NAME);
            // Verify that the object is successfully put
            RemoteObjectMetadata metadata = getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, filePath);
            Assertions.assertEquals(size_5GB, metadata.getObjectContentLength());
        } finally {
            file.delete();
        }
    }
    @Test
    void getObject() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.GET_OBJECT);
        // Upload a file to ensure we can get it later
        uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        String filePath = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        File file = new File(EnvConstants.LOCAL_FILE_PATH_1);
        S3CompatObject object = clientWithRegion1.getObject(EnvConstants.BUCKET_AT_REGION_1, filePath);
        Assertions.assertEquals(file.length(), object.getContentLength());
        Assertions.assertEquals(EnvConstants.BUCKET_AT_REGION_1, object.getBucketName());
        Assertions.assertEquals(filePath, object.getKey());
        // Test getObject range
        long start = 0;
        long end = 8;
        S3CompatObject object1 = clientWithRegion1.getObject(EnvConstants.BUCKET_AT_REGION_1, filePath, start, end);
        Assertions.assertEquals(object1.getContentLength(), end - start + 1);
        String contentRange = object1.getContentRange();
        String expectedContentRange = String.format("bytes %d-%d/%d", start, end, file.length());
        Assertions.assertEquals(expectedContentRange, contentRange, "Content range does not match, expected content range: " + expectedContentRange + ", but got: " + contentRange);
        // Negative test: get a file that does not exist
        TestUtils.functionCallThrowsException(() -> clientWithRegion1.getObject(EnvConstants.BUCKET_AT_REGION_1, "notExisting" + filePath),
                404 /* expectedStatusCode */,
                "NoSuchKey" /* expectedErrorCode */,
                "The specified key does not exist." /* expectedErrorMsg */);
        // Negative test: get a file without providing credential.
        TestUtils.functionCallThrowsAuthException(() -> clientWithNoCredentials.getObject(EnvConstants.BUCKET_AT_REGION_1, filePath),
                403 /* expectedStatusCode */,
                "AccessDenied" /* expectedErrorCode */,
                "Access Denied");
        // Negative test: get a file at an existing but not accessible bucket.
        if (hasNotAccessibleBucket()) {
            TestUtils.functionCallThrowsAuthException(() -> clientWithRegion1.getObject(EnvConstants.BUCKET_EXISTS_BUT_NOT_ACCESSIBLE, filePath),
                    403 /* expectedStatusCode */,
                    "AccessDenied" /* expectedErrorCode */,
                    "Access Denied");
        }
    }
    @Test
    void getObjectMetadata() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.GET_OBJECT_METADATA);
        // Put an object to remote location for testing
        PutResult putObjectResult1 = uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        File file = new File(EnvConstants.LOCAL_FILE_PATH_1);
        String filePath = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        // Test getObjectMetadata without provide a version id
        RemoteObjectMetadata mt1 = getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, filePath);
        Assertions.assertEquals(file.length(), mt1.getObjectContentLength());
        Assertions.assertNotNull(mt1.getObjectLastModified());
        Assertions.assertEquals(putObjectResult1.getVersionId(), mt1.getObjectVersionId());
        // Test getObjectMetadata by provide a version id
        RemoteObjectMetadata mt2 = clientWithRegion1.getObjectMetadata(EnvConstants.BUCKET_AT_REGION_1, filePath, putObjectResult1.getVersionId());
        Assertions.assertEquals(putObjectResult1.getVersionId(), mt2.getObjectVersionId());
        TimeUnit.MILLISECONDS.sleep(1000);
        // Put the file to the remote location to overwrite
        PutResult putObjectResult2 = uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        RemoteObjectMetadata mt3 = getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, filePath);
        // Etag the same
        Assertions.assertEquals(mt3.getObjectETag(), mt2.getObjectETag());
        Assertions.assertTrue(mt1.getObjectLastModified().compareTo(mt3.getObjectLastModified()) < 0 );
        // Negative test: get metadata for a non-existing file
        TestUtils.functionCallThrowsException(() -> getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, "not-existing" + filePath),
                404 /* expectedStatusCode */,
                // A HEAD response has no body, the error code is made up by the SDK, "NotFound" or "NoSuchKey" depending on its version.
                "NotFound|NoSuchKey" /* expectedErrorCode */,
                "Not Found" /* expectedRegionFromExceptionMsg */);
    }
    private RemoteObjectMetadata getObjectMetadata(StorageClient client, String bucketName, String key) {
        return client.getObjectMetadata(bucketName, key, null /* versionId*/);
    }
    @Test
    void listObjectsV2() {
        updatePrefixForTestCase(TestUtils.OPERATIONS.LIST_OBJECTS_V2);
        // Upload files to make sure listing as expected.
        List<String> filesToUpload = Arrays.asList(EnvConstants.LOCAL_FILE_PATH_1, EnvConstants.LOCAL_FILE_PATH_2);
        for (String file: filesToUpload) {
            uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, file);
        }
        Assertions.assertEquals(filesToUpload.size(), clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, prefix, null /* maxKeys */).size());
        testPageListing();
    }
    void testPageListing() {
        if (pageListingFixture == null) {
            pageListingClient = new S3CompatStorageClient(credentials, EnvConstants.REGION_1);
            pageListingFixture = PageListingFixture.prepare(pageListingClient);
        }
        // page listing, should have more than 1000 files on the location to trigger default page listing
        if (pageListingFixture.getTotalSize() <= 1000) {
            Assertions.fail("Expect to list over 1000 files.");
        }
        Assertions.assertEquals(pageListingFixture.getTotalSize(), clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, pageListingFixture.getPrefix(), null /* maxKeys */).size());
        // Test list with max keys specified
        int maxKeys = 300;
        Assertions.assertEquals(pageListingFixture.getTotalSize(), clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, pageListingFixture.getPrefix(), maxKeys).size());
    }

    void listVersions() throws IOException {
        updatePrefixForTestCase(TestUtils.OPERATIONS.LIST_VERSIONS);
        // Upload files to make sure listing as expected.
        uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        List<VersionSummary> summaries1 =  clientWithRegion1.listVersions(EnvConstants.BUCKET_AT_REGION_1, prefix + '/' + EnvConstants.LOCAL_FILE_PATH_1, true /* useUrlEncoding */, /* maxKey */ null);
        List<VersionSummary> summaries2 = clientWithRegion1.listVersions(EnvConstants.BUCKET_AT_REGION_1, prefix + '/' + EnvConstants.LOCAL_FILE_PATH_1, false /* useUrlEncoding */, /* maxKey */ null);
        for (int i = 0; i < summaries1.size(); i++) {
            VersionSummary v1 = summaries1.get(i);
            VersionSummary v2 = summaries2.get(i);
            Assertions.assertEquals(v1.getKey(), v2.getKey());
            Assertions.assertEquals(v1.getVersionId(), v2.getVersionId());
            Assertions.assertEquals(v1.getETag(), v2.getETag());
            Assertions.assertEquals(v1.getSize(), v2.getSize());
        }
    }

    void listNextBatchOfVersions() throws IOException {
        updatePrefixForTestCase(TestUtils.OPERATIONS.LIST_VERSIONS);
        // upload same file multiple times, to generate different versions
        File file = new File(EnvConstants.LOCAL_FILE_PATH_2);
        // % is used to trigger url encoding.
        String filePath = prefix + "/foo%_foo%/" + EnvConstants.LOCAL_FILE_PATH_2;
        WriteObjectSpec writeObjectSpec = new WriteObjectSpec(
                EnvConstants.BUCKET_AT_REGION_1 /* bucketName*/,
                filePath /* filePath */,
                () -> new FileInputStream(file) /* contentsSupplier */,
                file.length() /* contentLength */,
                null /* clientTimeoutInMs */,
                null /* additional metadata*/);
        int numVersions = 10;
        for (int i = 0; i < numVersions; i++) {
            clientWithRegion1.putObject(writeObjectSpec);
        }
        // set max result of list request to 2
        List<VersionSummary> summaries =  clientWithRegion1.listVersions(EnvConstants.BUCKET_AT_REGION_1, filePath, true /* useUrlEncoding */, /* maxKey */ 2);
        List<VersionSummary> summaries2 =  clientWithRegion1.listVersions(EnvConstants.BUCKET_AT_REGION_1, filePath, false /* useUrlEncoding */, /* maxKey */ 2);
        Assertions.assertEquals(numVersions, summaries.size());
        Assertions.assertEquals(numVersions, summaries2.size());
        for (int i = 0; i < numVersions; i++) {
            VersionSummary v1 = summaries.get(i);
            VersionSummary v2 = summaries2.get(i);
            Assertions.assertEquals(v1.getKey(), v2.getKey());
            Assertions.assertEquals(v1.getVersionId(), v2.getVersionId());
            Assertions.assertEquals(v1.getETag(), v2.getETag());
            Assertions.assertEquals(v1.getSize(), v2.getSize());
        }
    }
    @Test
    void deleteObject() throws IOException {
        updatePrefixForTestCase(TestUtils.OPERATIONS.DELETE_OBJECT);
        // Upload a file to make sure to delete the target.
        uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        String key = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        Assertions.assertEquals(1, clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, key, null /* maxKeys */).size());
        clientWithRegion1.deleteObject(EnvConstants.BUCKET_AT_REGION_1, key);
        Assertions.assertTrue(clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, key, null /* maxKeys */).isEmpty());
    }
    @Test
    void deleteObjects() throws Exception {
        updatePrefixForTestCase(TestUtils.OPERATIONS.DELETE_OBJECTS);
        // Put files into the location for testing delete
        List<String> files = Arrays.asList(EnvConstants.LOCAL_FILE_PATH_1, EnvConstants.LOCAL_FILE_PATH_2);
        for (String file: files) {
            uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, file);
        }
        String key1 = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        String key2 = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_2;
        // Ensure files uploaded to  the location for testing.
        Assertions.assertEquals(files.size(), clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, prefix, null /* maxKeys */).size());
        List<DeleteRemoteObjectSpec> toDelete = new ArrayList<>();
        // To delete an object without providing version id
        toDelete.add(new DeleteRemoteObjectSpec(key1));
        // To delete an object by providing version id
        toDelete.add(new DeleteRemoteObjectSpec(key2, getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, key2 ).getObjectVersionId()));
        Assertions.assertEquals(toDelete.size(), clientWithRegion1.deleteObjects(EnvConstants.BUCKET_AT_REGION_1, toDelete));
        // Listing should return 0 at the prefix since files have been deleted.
        Assertions.assertEquals(0, clientWithRegion1.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, prefix, null /* maxKeys */).size());
    }
    @Test
    void copyObject() throws IOException {
        updatePrefixForTestCase(TestUtils.OPERATIONS.COPY_OBJECT);
        // put a file at the location for copy
        uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        String sourceFileName = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        String dstFileName = "dst1_" + sourceFileName;
        // Copy without providing version id
        clientWithRegion1.copyObject(EnvConstants.BUCKET_AT_REGION_1, sourceFileName, null, EnvConstants.BUCKET_AT_REGION_1, dstFileName );
        RemoteObjectMetadata dstMt1 = getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, dstFileName);
        RemoteObjectMetadata source = getObjectMetadata(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, sourceFileName);
        Assertions.assertEquals(source.getObjectContentLength(), dstMt1.getObjectContentLength());
        Assertions.assertEquals(source.getObjectETag(), dstMt1.getObjectETag());
    }
    @Test
    void generatePresignedUrl() {
        updatePrefixForTestCase(TestUtils.OPERATIONS.GENERATE_PRESIGNED_URL);
        // Upload a file to ensure a file to get pre-signed url
        uploadAnObjectToTestingLocation(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, EnvConstants.LOCAL_FILE_PATH_1);
        String filePath = prefix + "/" + EnvConstants.LOCAL_FILE_PATH_1;
        try {
            // Test valid presigned url
            String validPresignedUrl1 = generatePresignedUrl(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, filePath);
            URL presignedUrl1 = new URL(validPresignedUrl1);
            HttpURLConnection c = (HttpURLConnection) presignedUrl1.openConnection();
            Assertions.assertEquals(200, c.getResponseCode());
        } catch (IOException e) {
            Assertions.fail("Unexpected failure for using presigned url: " + e);
        }
        // Expired presigned url
        testForbiddenPresignedUrl(clientWithRegion1, EnvConstants.BUCKET_AT_REGION_1, filePath, 1 /* expiryTime */);
        // Url presigned with invalid key id
        testForbiddenPresignedUrl(clientWithInvalidKeyId, EnvConstants.BUCKET_AT_REGION_1, filePath, null /* expiryTime */);
        // Url presigned with invalid secret key
        testForbiddenPresignedUrl(clientWithInvalidSecret, EnvConstants.BUCKET_AT_REGION_1, filePath, null /* expiryTime */);
    }
    private void testForbiddenPresignedUrl(StorageClient client, String bucketName, String filePath, Integer expiryTime) {
        String forbiddenUrlStr;
        try {
            if (expiryTime == null) {
                forbiddenUrlStr = generatePresignedUrl(client, bucketName, filePath);
            } else {
                forbiddenUrlStr = client.generatePresignedUrl(bucketName, filePath, expiryTime, null /* contentType*/);
                TimeUnit.SECONDS.sleep(expiryTime + 2);
            }
            URL expiredUrl = new URL(forbiddenUrlStr);
            HttpURLConnection c = (HttpURLConnection) expiredUrl.openConnection();
            // AWS S3 answers 403 Forbidden; any other 4xx is accepted, see TestUtils.assertClientErrorStatus.
            int responseCode = c.getResponseCode();
            TestUtils.assertClientErrorStatus(403, "Forbidden", responseCode, c.getResponseMessage());
        } catch (IOException e) {
            Assertions.fail("Unexpected failure: " + e);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }
    /**
     * Generate a pre-signed url using default expiry time, and without providing content type.
     */
    private String generatePresignedUrl(StorageClient client, String bucketName, String key) {
        return client.generatePresignedUrl(bucketName, key, -1 /* expiryTime */, null /* contentType */);
    }
    private static void updatePrefixForTestCase(TestUtils.OPERATIONS operation) {
        prefix = EnvConstants.PREFIX_FOR_BUCKET_AT_REG_1 + "/" + operation + "_TEST";
    }
    /**
     * Upload a file to a remote location with prefix {@value prefix} under a bucket, the prefix is updated for each test.
     */
    private PutResult uploadAnObjectToTestingLocation(StorageClient client, String bucket, String fileName) {
        return client.putObject(bucket, prefix + '/' + fileName, fileName);
    }
}
