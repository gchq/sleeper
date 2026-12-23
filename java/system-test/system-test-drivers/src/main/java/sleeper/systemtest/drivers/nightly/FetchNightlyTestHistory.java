/*
 * Copyright 2022-2026 Crown Copyright
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package sleeper.systemtest.drivers.nightly;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static sleeper.configuration.utils.AwsV2ClientHelper.buildAwsV2Client;
import static sleeper.systemtest.drivers.nightly.NightlyTestAllureFiles.HISTORY_FILE_NAME;

/**
 * Fetches the history of test results across nightly runs into the output directory of a run, before the test report is
 * generated. The history is held at the root of the results bucket, next to the summary files. The report generator
 * appends the run to it, and afterwards it's uploaded back to the bucket with the rest of the test output.
 */
public class FetchNightlyTestHistory {

    private static final Logger LOGGER = LoggerFactory.getLogger(FetchNightlyTestHistory.class);

    private FetchNightlyTestHistory() {
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            throw new IllegalArgumentException("Usage: <results-bucket> <output-directory>");
        }
        String bucketName = args[0];
        Path output = Path.of(args[1]);
        try (S3Client s3Client = buildAwsV2Client(S3Client.builder())) {
            fetchFromS3(s3Client, bucketName, output);
        }
    }

    /**
     * Downloads the history file from the root of the results bucket into an output directory, if it exists.
     *
     * @param  s3Client        the S3 client
     * @param  bucketName      the results bucket
     * @param  outputDirectory the output directory for the run
     * @throws IOException     if the output directory could not be prepared
     */
    public static void fetchFromS3(S3Client s3Client, String bucketName, Path outputDirectory) throws IOException {
        Path file = outputDirectory.resolve(HISTORY_FILE_NAME);
        Files.createDirectories(outputDirectory);
        Files.deleteIfExists(file);
        LOGGER.info("Fetching test history from S3 bucket {} to {}", bucketName, file);
        try {
            s3Client.getObject(request -> request.bucket(bucketName).key(HISTORY_FILE_NAME), file);
            LOGGER.info("Fetched test history");
        } catch (NoSuchKeyException e) {
            LOGGER.info("Found no test history");
        }
    }
}
