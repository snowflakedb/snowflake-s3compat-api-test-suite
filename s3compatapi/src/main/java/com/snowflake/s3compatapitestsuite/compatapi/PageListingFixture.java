/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.compatapi;

import com.snowflake.s3compatapitestsuite.EnvConstants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * A prefix holding more than 1000 objects, for the page listing tests.
 *
 * <p>If PREFIX_FOR_PAGE_LISTING / PAGE_LISTING_TOTAL_SIZE are provided, that prefix is used as is and left
 * untouched. Otherwise a unique prefix is populated with small objects, and removed by {@link #close()}.
 */
public final class PageListingFixture implements AutoCloseable {
    private static final Logger logger = LogManager.getLogger(PageListingFixture.class);
    /** More than the default page size (1000) of a list request. */
    static final int NUM_OBJECTS_TO_CREATE = 1005;
    private static final int UPLOAD_THREADS = 16;

    private final StorageClient client;
    private final String prefix;
    private final int totalSize;
    private final boolean created;

    private PageListingFixture(StorageClient client, String prefix, int totalSize, boolean created) {
        this.client = client;
        this.prefix = prefix;
        this.totalSize = totalSize;
        this.created = created;
    }

    /**
     * Use the provided prefix, or create the objects for a new one.
     * @param client A client with write access to {@link EnvConstants#BUCKET_AT_REGION_1}.
     */
    public static PageListingFixture prepare(StorageClient client) {
        if (!EnvConstants.PREFIX_FOR_PAGE_LISTING_AT_REG_1.isEmpty()) {
            return new PageListingFixture(client, EnvConstants.PREFIX_FOR_PAGE_LISTING_AT_REG_1, EnvConstants.PAGE_LISTING_TOTAL_SIZE, false);
        }
        String prefix = EnvConstants.PREFIX_FOR_BUCKET_AT_REG_1 + "/PAGE_LISTING_" + UUID.randomUUID() + "/";
        logger.info("PREFIX_FOR_PAGE_LISTING not provided, creating {} objects under {}", NUM_OBJECTS_TO_CREATE, prefix);
        byte[] content = "page listing".getBytes(StandardCharsets.UTF_8);
        ExecutorService executor = Executors.newFixedThreadPool(UPLOAD_THREADS);
        try {
            List<Future<?>> uploads = new ArrayList<>();
            for (int i = 0; i < NUM_OBJECTS_TO_CREATE; i++) {
                final String key = prefix + "object_" + i;
                uploads.add(executor.submit(() -> {
                    try {
                        client.putObject(new WriteObjectSpec(
                                EnvConstants.BUCKET_AT_REGION_1, key, () -> new ByteArrayInputStream(content), content.length, null, null));
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }));
            }
            for (Future<?> upload : uploads) {
                upload.get();
            }
        } catch (Exception e) {
            new PageListingFixture(client, prefix, NUM_OBJECTS_TO_CREATE, true).close();
            throw new RuntimeException("Unable to create the objects for the page listing tests", e);
        } finally {
            executor.shutdown();
        }
        return new PageListingFixture(client, prefix, NUM_OBJECTS_TO_CREATE, true);
    }

    public String getPrefix() {
        return prefix;
    }

    /** The number of objects under {@link #getPrefix()}. */
    public int getTotalSize() {
        return totalSize;
    }

    /** Remove the objects if this fixture created them. */
    @Override
    public void close() {
        if (!created) {
            return;
        }
        try {
            // Remove all versions (and delete markers) if the service supports listing them, so that nothing is left behind.
            List<DeleteRemoteObjectSpec> toDelete = new ArrayList<>();
            try {
                for (VersionSummary v : client.listVersions(EnvConstants.BUCKET_AT_REGION_1, prefix, true, null)) {
                    toDelete.add(new DeleteRemoteObjectSpec(v.getKey(), v.getVersionId()));
                }
            } catch (Exception e) {
                toDelete.clear();
                for (ObjectSummary o : client.listObjectsV2(EnvConstants.BUCKET_AT_REGION_1, prefix, null)) {
                    toDelete.add(new DeleteRemoteObjectSpec(o.getKey()));
                }
            }
            for (int from = 0; from < toDelete.size(); from += 1000) {
                client.deleteObjects(EnvConstants.BUCKET_AT_REGION_1, toDelete.subList(from, Math.min(from + 1000, toDelete.size())));
            }
        } catch (Exception e) {
            logger.warn("Failed to remove the page listing objects under {}: {}", prefix, e.toString());
        }
    }
}
