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

if [ "$#" -lt 2 ]; then
  echo "Usage: $0 <report-output-dir> <allure-results-dir> <optional-more-allure-results-dirs...>"
  exit 1
fi

THIS_DIR=$(cd "$(dirname "$0")" && pwd)
source "$THIS_DIR/../../functions/sedInPlace.sh"
ALLURE_VERSION=3.33.0

OUTPUT_DIR=$1
shift

npx --yes "allure@$ALLURE_VERSION" generate "$@" \
  --config "$THIS_DIR/allurerc.mjs" \
  --output "$OUTPUT_DIR" \
  --clean

# The report adds two script elements for Google Analytics, one after the other:
#   <script async src="https://www.googletagmanager.com/..."></script>
#   <script>
#       window.dataLayer = ...
#   </script>
# We use a sed range to delete this. The range starts at that first line, and ignores the first </script> because it's
# on the same line. This relies on that specific layout, so we check that it worked.
REPORT_FILE="$OUTPUT_DIR/index.html"
sed_in_place '/googletagmanager\.com/,/<\/script>/d' "$REPORT_FILE"
if grep -qE 'googletagmanager|gtag\(' "$REPORT_FILE"; then
  echo "Failed to remove Google Analytics from report: $REPORT_FILE" >&2
  exit 1
fi

echo "Generated report: $REPORT_FILE"
