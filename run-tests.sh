#!/usr/bin/env bash
# Runs the S3Compat API test suite.
#
#   ./run-tests.sh [--skip-large] [--test <testMethod>] [-- <extra mvn args>]
#
#   --skip-large    Skip the test that uploads a 5GB object.
#   --test <name>   Run a single test method, e.g. getObject.
#
# The target service is configured through environment variables, see the Readme.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

excluded_groups=""
test_selector="S3CompatApiTest"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-large) excluded_groups="large-object"; shift ;;
    --test) test_selector="S3CompatApiTest#${2:?--test needs a test method}"; shift 2 ;;
    --) shift; break ;;
    -h|--help) sed -n '2,9p' "$0"; exit 0 ;;
    *) echo "Unknown argument: $1 (see --help)" >&2; exit 2 ;;
  esac
done

missing=()
for var in END_POINT BUCKET_NAME_1 S3COMPAT_ACCESS_KEY S3COMPAT_SECRET_KEY; do
  if [[ -z "${!var:-}" ]]; then
    # Variables can also be given as -D<name>=<value> maven arguments.
    if [[ " $* " != *" -D${var}="* ]]; then
      missing+=("$var")
    fi
  fi
done
if [[ ${#missing[@]} -gt 0 ]]; then
  echo "Missing required environment variables: ${missing[*]}" >&2
  echo "See the 'Variables needed for running tests' section of the Readme." >&2
  exit 2
fi

echo "Running ${test_selector}${excluded_groups:+ (excluding tests tagged ${excluded_groups})}"
exec mvn -B -pl s3compatapi test \
  -Dtest="${test_selector}" \
  -Ds3compat.excludedGroups="${excluded_groups}" \
  "$@"
