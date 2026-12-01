/**
 * Copyright (c) 2022 Snowflake Inc. All rights reserved.
 */
package com.snowflake.s3compatapitestsuite.perf;

/**
 * Collect performance stats.
 */
public class PerfStatsApp {
    public static void main(String[] args) {
        Spf4jConfig.initialize();
        try {
            new PerfMeasurement().startPerfMeasurement(args);
        } catch (Throwable t) {
            t.printStackTrace();
            // Exit explicitly, the non daemon threads of the perf recorder would keep the JVM alive.
            System.exit(1);
        }
        System.exit(0);
    }
}
