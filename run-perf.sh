#!/usr/bin/env bash
# Collects performance stats of the S3Compat APIs.
#
#   ./run-perf.sh [-a <api1,api2,...>] [-t <times>]
#
#   -a            APIs to measure, default all. e.g. getObject,putObject
#   -t            How many times each API runs, default 20.
#
# The target service is configured through environment variables, see the Readme.
# The results are written to s3compatapi/s3compatapi-performance-monitoring.{tsdb2,txt}.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

perf_args=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) sed -n '2,9p' "$0"; exit 0 ;;
    *) perf_args+=("$1"); shift ;;
  esac
done

mvn -B -q -pl s3compatapi package -DskipTests
cd s3compatapi
echo "Collecting performance stats"
exec java -jar target/snowflake-s3compat-api-tests-1.0-SNAPSHOT.jar ${perf_args[@]+"${perf_args[@]}"}
