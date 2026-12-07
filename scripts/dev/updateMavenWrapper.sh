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

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 <maven-version>"
    exit 1
fi

MAVEN_VERSION=$1
THIS_DIR=$(cd "$(dirname "$0")" && pwd)
PROJECT_ROOT=$(cd "$THIS_DIR" && cd ../.. && pwd)
MAVEN_DIR="$PROJECT_ROOT/java"
DOWNLOAD_URL="https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$MAVEN_VERSION/apache-maven-$MAVEN_VERSION-bin.zip"

sha_sum() {
    if command -v sha256sum >/dev/null 2>&1; then
        "sha${1}sum" "$2"
    else
        shasum -a "$1" "$2"
    fi
}

TEMP_DIR=$(mktemp -d)
trap 'rm -rf "$TEMP_DIR"' EXIT
ZIP_FILE="$TEMP_DIR/apache-maven-bin.zip"

# Maven Central publishes a SHA-512 checksum for the distribution, but the Maven wrapper needs a SHA-256 checksum.
# Download the distribution, check it against the published SHA-512 checksum, then compute its SHA-256 checksum.
echo "Downloading $DOWNLOAD_URL"
curl --fail --silent --show-error --location -o "$ZIP_FILE" "$DOWNLOAD_URL"
EXPECTED_SHA512=$(curl --fail --silent --show-error --location "$DOWNLOAD_URL.sha512" | awk '{print $1}')
ACTUAL_SHA512=$(sha_sum 512 "$ZIP_FILE" | awk '{print $1}')
if [ "$EXPECTED_SHA512" != "$ACTUAL_SHA512" ]; then
    echo "SHA-512 checksum of downloaded file does not match published checksum"
    echo "Expected: $EXPECTED_SHA512"
    echo "Actual: $ACTUAL_SHA512"
    exit 1
fi
SHA256=$(sha_sum 256 "$ZIP_FILE" | awk '{print $1}')
echo "SHA-256 checksum: $SHA256"

pushd "$MAVEN_DIR"
./mvnw -N wrapper:wrapper -Dmaven="$MAVEN_VERSION" -Dtype=only-script -DdistributionSha256Sum="$SHA256"
popd
