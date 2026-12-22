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

set -e
unset CDPATH

if [ "$#" -lt 3 ]; then
  echo "Usage: $0 <shortId> <vpc> <csv-list-of-subnets> <optional-maven-params>"
  exit 1
fi

THIS_DIR=$(cd "$(dirname "$0")" && pwd)
SCRIPTS_DIR=$(cd "$THIS_DIR" && cd ../.. && pwd)
MAVEN_DIR=$(cd "$SCRIPTS_DIR" && cd ../java && pwd)

SHORT_ID="$1"
VPC="$2"
SUBNETS="$3"
shift 3

source "$SCRIPTS_DIR/functions/timeUtils.sh"
START_TIME=$(record_time)

PROPERTIES_FILE="$THIS_DIR/system-test-instance.properties"
if [ ! -f "$PROPERTIES_FILE" ]; then
   cp "$PROPERTIES_FILE.template" "$PROPERTIES_FILE"
fi

# Create an output directory for this run. The latest run is linked so that other scripts can find its output, e.g. the
# nightly tests.
OUTPUT_BASE_DIR="$THIS_DIR/output"
OUTPUT_DIR="$OUTPUT_BASE_DIR/$(recorded_time_str "$START_TIME" "%Y%m%d-%H%M%S")"
mkdir -p "$OUTPUT_DIR"
ln -sfn "$OUTPUT_DIR" "$OUTPUT_BASE_DIR/latest"

"$SCRIPTS_DIR/build/buildPython.sh"

pushd "$MAVEN_DIR"

EXIT_CODE=0
./mvnw verify -PsystemTest -Drust.skip=true \
  -Dsleeper.system.test.short.id="$SHORT_ID" \
  -Dsleeper.system.test.vpc.id="$VPC" \
  -Dsleeper.system.test.subnet.ids="$SUBNETS" \
  -Dsleeper.system.test.standalone.properties.template="$PROPERTIES_FILE" \
  -Dsleeper.system.test.instance.properties.overrides="$PROPERTIES_FILE" \
  -Dsleeper.system.test.output.dir="$OUTPUT_DIR" \
  "$@" || EXIT_CODE=$?

popd

"$THIS_DIR/generateReport.sh" --history "$OUTPUT_BASE_DIR/history.jsonl" --instance-ids "$OUTPUT_DIR/instanceIds.txt" \
  "$OUTPUT_DIR" "$OUTPUT_DIR/allure-results" \
  || echo "Failed generating Allure report"

FINISH_TIME=$(record_time)
echo "-------------------------------------------------------------------------------"
echo "Finished tests"
echo "-------------------------------------------------------------------------------"
echo "Started at $(recorded_time_str "$START_TIME")"
echo "Finished at $(recorded_time_str "$FINISH_TIME")"
echo "Took $(elapsed_time_str "$START_TIME" "$FINISH_TIME")"

exit $EXIT_CODE
