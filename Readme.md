## **Snowflake S3Compat API Test Suite**

This test suite tests necessary s3compat APIs and measure simple performance stats.

Prerequisites
=============
This test suite requires Java 11 or higher, and is built using Maven (3.6 or higher). No other setup is needed: the default build only uses Maven Central.

Quick start
===========
```bash
git clone git@github.com:snowflakedb/snowflake-s3compat-api-test-suite.git
cd snowflake-s3compat-api-test-suite

export END_POINT=<your s3 compatible endpoint, eg: s3.example.com>
export BUCKET_NAME_1=<a bucket to test with>
export REGION_1=<region of the bucket>
export S3COMPAT_ACCESS_KEY=<access key>
export S3COMPAT_SECRET_KEY=<secret key>
export REGION_2=<a region that is different than the region of the bucket>
export NOT_ACCESSIBLE_BUCKET=<a bucket that is not accessible by the keys>
export PREFIX_FOR_PAGE_LISTING=<a prefix of the bucket with over 1000 objects>
export PAGE_LISTING_TOTAL_SIZE=<the number of objects under that prefix>

./run-tests.sh
```
That builds the suite and runs every test. `./run-tests.sh --help` lists the options.

How the client is configured
============================
The suite talks to your service with the AWS SDK for Java v2:

| | |
|---|---|
| Endpoint | `END_POINT`, https unless a scheme is given |
| Signing | SigV4 |
| Region | `REGION_1`. The region of a bucket is looked up as described in Troubleshooting item 1. |
| Credentials | Static credentials; anonymous requests when none are given |
| Checksums | The SDK default, a CRC checksum on every request (in a chunked body when uploading), is turned off: checksums are only calculated and validated when the API requires it. Many S3 compatible services reject the default. `DeleteObjects` requests carry a `Content-MD5` header. |
| Uploads | Single `PutObject` request with a known content length (up to 5GB), no multipart upload |
| Timeouts, retries | 300s socket timeout, 10s connect timeout, 5 attempts per request |

Build from Source Code
----------------------
`./run-tests.sh` and `./run-perf.sh` build what they need. To build only:
```bash
mvn clean install -DskipTests
```

Optional: the spf4j UI used to plot the performance stats (see "Visualize the performance stats") is not part of the default build because
its dependency spf4j-ui is only available from GitHub Packages, which requires authentication.
See [GitHub Maven registry](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-apache-maven-registry).
Add the block below to your ~/.m2/settings.xml file (a scoped "read:packages" token is sufficient), then build with the `perf-ui` profile:
```
<server>
  <id>github</id>
  <username>your github username</username>
  <password>your github access token</password>
</server>
```
```bash
mvn -Pperf-ui clean install -DskipTests
```

Variables needed for running tests
=================================
```
         [variables]                    [description]
       END_POINT                  (required) End point that can route operations to the provided bucket.
       BUCKET_NAME_1              (required) The bucket name for testing, locate at REGION_1. Bucket versioning is optional.
       S3COMPAT_ACCESS_KEY        (required) Access key to used to acess to the above bucket.
       S3COMPAT_SECRET_KEY        (required) Secret key to used to access to the above bucket.
       REGION_1                   (required) Region for the above bucket, like us-east-1.
       REGION_2                   (required) Region that is different than REGION_1, like us-west-2.
       NOT_ACCESSIBLE_BUCKET      (required) A bucket that is not accessible by the provided keys, at REGION_1.
       PREFIX_FOR_PAGE_LISTING    (required) The prefix for testing listing large num of objects, at BUCKET_NAME_1, it needs to have over 1000 objects. The tests only read it.
       PAGE_LISTING_TOTAL_SIZE    (required) The total size of objects on the above prefix: PREFIX_FOR_PAGE_LISTING.
```
example to set environment variables:
```bash
export REGION_1=<region_1_for_bucket_1>

```

The test suite accept environment variables or Java system properties (-D...), the environment variable wins.

Usage
=====

Test APIs
-------------------
Run all the tests using already setup environment variables
```bash
./run-tests.sh
```
Note that running all tests may take more than 2 min as one putObject test is uploading a file of 5GB.
Skip it with
```bash
./run-tests.sh --skip-large
```
(the test is tagged `large-object`; with Maven, `-Ds3compat.excludedGroups=large-object`).

Test a specific API, eg: test getObject
```bash
./run-tests.sh --test getObject
```
The same with Maven, from the root of the repo:
```bash
mvn -pl s3compatapi test -Dtest=S3CompatApiTest#getObject
mvn -pl s3compatapi test -Dtest=S3CompatApiTest
```

Test using CLI variables (if environment variables not set setup yet)
```bash
mvn -pl s3compatapi test -Dtest=S3CompatApiTest -DREGION_1=us-east-1 -DREGION_2=us-west-2 -D...
mvn -pl s3compatapi test -Dtest=S3CompatApiTest#getObject -DREGION_1=us-east-1 -DREGION_2=us-west-2 -D...
```

Collect performance stats
--------------------------
Collect perf stats by default: all APIs run 20 times
```bash
./run-perf.sh
```
Collect perf stats by passing arguments: 

-a: list of APIs separated by comma; -t: how times to run the APIs.
```bash
./run-perf.sh -a getObject,putObject -t 10
```
Above command indicates to collect perf stats for 10 times of getObject and putObject.
(`./run-perf.sh` builds the jar and runs `java -jar target/snowflake-s3compat-api-tests-1.0-SNAPSHOT.jar` from the `s3compatapi` folder.)

Visualize the performance stats
-------------------------------
(use below ui to open the generated .tsdb2 file; it needs the `perf-ui` build described above)
```bash
java -jar spf4jui/target/dependency-jars/spf4j-ui-8.9.5.jar
```
Open the .tsdb2 file, choose one of the API data generated, click Plot to see the charts.

Perf data is generated and stored in .tsdb2 as binary;

Perf data is also stored in .txt file for other processing if necessary.

## List of S3Compat APIs
Below is the list of APIs called in this repo:
```
getBucketRegion (HEAD bucket and its x-amz-bucket-region header, with a GetObject fallback)
getObject (include read with content range)
getObjectMetadata
putObject
listObjectsV2
deleteObject
deleteObjects
copyObject
generatePresignedUrl
```

## Changes from the previous version
The suite now uses the AWS SDK for Java v2 instead of v1. If you used an earlier version:
1. The `getBucketLocation` test is replaced by `getBucketRegion`, which looks up the region with HEAD bucket (see Troubleshooting item 1). Run it with `-Dtest=S3CompatApiTest#getBucketRegion`.
2. The perf API `getBucketLocation` is now `getBucketRegion`. `-a getBucketLocation` still works and measures `getBucketRegion`.
3. The 5GB upload is no longer part of the `putObject` test. It is its own test, `putObjectUpTo5GB`, which runs in a full run and can be skipped with `./run-tests.sh --skip-large`.
4. The spf4j UI is only built with the `perf-ui` profile: `mvn -Pperf-ui clean install -DskipTests` (see "Build from Source Code").
5. Code that builds on the suite's Java classes needs updating. The `S3CompatStorageClient` constructors, the `StorageClient` interface and the result types no longer use AWS SDK v1 classes. For example, credentials are passed as `S3CompatCredentials`, and versions are listed as `VersionSummary`.

## Public documentation
If all of your APIs pass the tests in this repo, please refer to our public documentations about using this feature on Snowflake deployments.

[Working With Amazon S3-compatible Storage](https://docs.snowflake.com/en/user-guide/data-load-s3-compatible-storage)

[Using On-Premises Data in Place with Snowflake](https://www.snowflake.com/blog/external-tables-on-prem/)

## Docker
In situations where no Java development environment is available, the test suite has been dockerized for ease of access. The container image can be built and ran using these commands (be sure to 
haev the applicable m2 settings (check dist) and environment variables set (again, check dist):

```
DOCKER_BUILDKIT=1 docker build -t s3compat-api-test-suite --secret id=m2settings,src=/Users/username/.m2/settings.xml .
docker run --rm -it --env-file ./.env s3compat-api-test-suite
```


## Troubleshooting
We expect the storage vendors provide S3-compatible APIs, which should work like S3 APIs. We have observed there are still differences between storage vendors.
Below are some troubleshooting tips. When your tests fail, please refer to the source code to see what are the test cases.
1. getBucketRegion tests fail

   The region is required for SigV4, so the suite looks up the region of a bucket in this order:
   1. A HEAD bucket request. The region comes from the "x-amz-bucket-region" header of the response; an empty value or "US" means us-east-1.
   2. If the HEAD bucket request fails, with any status, the region comes from the "x-amz-bucket-region" header of the error response, or else from its "Location" header (a regional endpoint).
   3. If the error response has neither header, a 404 or a 400 InvalidBucketName fails the lookup. A 403, or a 400 without an error code, moves on to step 4.
   4. A GetObject request on a dummy key. A success, 403 or 404 means the signing region is correct. A 301 gives the region from the headers of the error response, and a 400 gives it from the error message, for example "expecting 'us-east-1'".

   So a request signed with another region has to be answered with an error that names the right region, in a header or in the error message.
   For a bucket that does not exist, or an invalid bucket name, the lookup may fail with a 4xx or return a region. A service can reject the signing region before it checks the bucket, so the error only shows up on the next real request. Both outcomes are accepted, and the test prints which one happened.
   If you confirm that your service ignores the region in the SigV4 from the request, then you can ignore the test failures for getBucketRegion. If your service requires SigV4, then your service should support HEAD bucket responding with the "x-amz-bucket-region" header.
2. negative tests fail

   For some negative test cases, AWS S3 returns 404 or 403, while your APIs return 400 or other error codes, so your test fails as the error code is different from what the test case expects.
   This should be fine as long as your APIs return reasonable error codes and messages for those negative cases.
   The authentication and authorization negative cases (invalid access key, invalid secret, anonymous request, not accessible bucket, expired or wrongly signed presigned url) accept any 4xx response and print a line like `negative case: expected 403 InvalidAccessKeyId, got 401 Unauthorized (accepted per Readme troubleshooting 2)`; a 2xx, 3xx or 5xx response, or a failure that is not an error response (timeout, connection error), still fails the test.
   A put to a bucket that does not exist, signed with REGION_2, accepts a 404 or a 400, because a service can reject the signing region before it checks the bucket.

3. Content range response header

   If a file size is 100, and we read the file with range between 10 and 19 (inclusive), a s3 expected get object with range response should have Content-Range header, and the format should be like "bytes 10-19/100". The last part should be 100 (the full file size) instead of part of the file size. If your service does not support this header, the test will fail. Please make sure your service supports this header with correct format.
4. After you finish the tests, please do verify your endpoint has a valid SSL certificate. Construct a host style URL in this format: https://<your_bucket>.<your_endpoint>, and then paste it in your browser, click the padlock icon in the address bar (left side), then click Connection or Certificate. 

   If you have valid SSL certificate, you should see something like below indicating "Certificate is valid"

   ![](s3compatapi/src/main/resources/validSSL.png)

   If you do not have a valid SSL certificate, you will see something like "This site can’t be reached" or "Your connection to this site is not secure".
   
   ![](s3compatapi/src/main/resources/invalidSSL.png)

   Please do make sure you have a valid SSL cert for your endpoint before you run any queries on Snowflake platform.

## Support
Feel free to file an issue or submit a PR here for general cases. For official support, contact Snowflake support at: https://community.snowflake.com/s/article/How-To-Submit-a-Support-Case-in-Snowflake-Lodge


