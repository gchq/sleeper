#!/usr/bin/env bash
# Copyright 2022-2026 Crown Copyright
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Generates a single-file HTML report of tests that use the system test DSL, from the Allure results they wrote.
# This uses the Allure 3 report generator, which needs Node.js 22.18 or later.

set -e
unset CDPATH

HISTORY_FILE=""
INSTANCE_IDS_FILE=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --history)
      HISTORY_FILE=$2
      shift 2
      ;;
    --instance-ids)
      INSTANCE_IDS_FILE=$2
      shift 2
      ;;
    *)
      break
      ;;
  esac
done

if [ "$#" -lt 2 ]; then
  echo "Usage: $0 [--history <history-file>] [--instance-ids <instance-ids-file>] <report-output-dir> <allure-results-dir>..."
  echo "Options in [square brackets] are optional. You can pass more than one Allure results directory."
  exit 1
fi

THIS_DIR=$(cd "$(dirname "$0")" && pwd)
source "$THIS_DIR/../../functions/sedInPlace.sh"

OUTPUT_DIR=$1
shift
# The report generator runs from this directory, so we pass it absolute paths
RESULTS_DIRS=()
for RESULTS_DIR in "$@"; do
  RESULTS_DIRS+=("$(cd "$RESULTS_DIR" && pwd)")
done
SLEEPER_REPORT_INSTANCE_IDS=""
if [ -f "$INSTANCE_IDS_FILE" ]; then
  SLEEPER_REPORT_INSTANCE_IDS=$(tr '\n' ' ' < "$INSTANCE_IDS_FILE")
fi
SLEEPER_REPORT_HISTORY_FILE=""
if [ -n "$HISTORY_FILE" ]; then
  mkdir -p "$(dirname "$HISTORY_FILE")"
  SLEEPER_REPORT_HISTORY_FILE=$(cd "$(dirname "$HISTORY_FILE")" && pwd)/$(basename "$HISTORY_FILE")
fi
export SLEEPER_REPORT_INSTANCE_IDS SLEEPER_REPORT_HISTORY_FILE

# The report generator writes other files we don't need next to the report, and can clear the directory it writes to.
# We generate in a temporary directory and only keep the report.
GENERATE_DIR=$(mktemp -d)
trap 'rm -rf "$GENERATE_DIR"' EXIT

# Install the version of the report generator set in package.json, which Dependabot keeps up to date
npm ci --prefix "$THIS_DIR" --ignore-scripts --no-audit --no-fund
npm run --prefix "$THIS_DIR" report -- "${RESULTS_DIRS[@]}" --output "$GENERATE_DIR"

# The report adds two script elements for Google Analytics, one after the other:
#   <script async src="https://www.googletagmanager.com/..."></script>
#   <script>
#       window.dataLayer = ...
#   </script>
# We use a sed range to delete this. The range starts at that first line, and ignores the first </script> because it's
# on the same line. This relies on that specific layout, so we check that it worked.
GENERATED_FILE="$GENERATE_DIR/index.html"
sed_in_place '/googletagmanager\.com/,/<\/script>/d' "$GENERATED_FILE"
if grep -qE 'googletagmanager|gtag\(' "$GENERATED_FILE"; then
  echo "Failed to remove Google Analytics from report: $GENERATED_FILE" >&2
  exit 1
fi

mkdir -p "$OUTPUT_DIR"
REPORT_FILE="$OUTPUT_DIR/index.html"
mv "$GENERATED_FILE" "$REPORT_FILE"
echo "Generated report: $REPORT_FILE"
