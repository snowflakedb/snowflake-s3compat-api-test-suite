#!/usr/bin/env bash
# Collects performance stats of the S3Compat APIs.
#
#   ./run-perf.sh [--sdk v1|v2] [-a <api1,api2,...>] [-t <times>]
#
#   --sdk v1|v2   AWS Java SDK to measure with. Default: $S3COMPAT_SDK_VERSION, or v2.
#   -a            APIs to measure, default all. e.g. getObject,putObject
#   -t            How many times each API runs, default 20.
#
# The target service is configured through environment variables, see the Readme.
# The results are written to s3compatapi/s3compatapi-performance-monitoring.{tsdb2,txt}.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

sdk="${S3COMPAT_SDK_VERSION:-v2}"
perf_args=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --sdk) sdk="${2:?--sdk needs v1 or v2}"; shift 2 ;;
    -h|--help) sed -n '2,11p' "$0"; exit 0 ;;
    *) perf_args+=("$1"); shift ;;
  esac
done

case "$sdk" in
  v1|v2) ;;
  *) echo "Unsupported SDK '$sdk', use v1 or v2." >&2; exit 2 ;;
esac

mvn -B -q -pl s3compatapi package -DskipTests
cd s3compatapi
echo "Collecting performance stats with AWS SDK ${sdk}"
S3COMPAT_SDK_VERSION="$sdk" exec java -jar target/snowflake-s3compat-api-tests-1.0-SNAPSHOT.jar ${perf_args[@]+"${perf_args[@]}"}
