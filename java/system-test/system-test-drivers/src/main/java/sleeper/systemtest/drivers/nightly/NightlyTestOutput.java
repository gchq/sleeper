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

import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class NightlyTestOutput {

    private static final PathMatcher LOG_FILE_MATCHER = FileSystems.getDefault().getPathMatcher("glob:**.log");
    private static final PathMatcher STATUS_FILE_MATCHER = FileSystems.getDefault().getPathMatcher("glob:**.status");
    private static final PathMatcher SITE_FILE_MATCHER = FileSystems.getDefault().getPathMatcher("glob:**-site.zip");

    private final List<TestResult> tests;
    private final NightlyTestAllureFiles allureFiles;

    public NightlyTestOutput(List<TestResult> tests, NightlyTestAllureFiles allureFiles) {
        this.tests = Objects.requireNonNull(tests, "tests must not be null");
        this.allureFiles = Objects.requireNonNull(allureFiles, "allureFiles must not be null");
    }

    public void uploadToS3(S3Client s3Client, String bucketName, NightlyTestTimestamp timestamp) {
        NightlyTestUploader.builder()
                .s3Client(s3Client)
                .bucketName(bucketName)
                .timestamp(timestamp)
                .build().upload(this);
    }

    /**
     * Streams the files to upload to the results bucket.
     *
     * @return the files
     */
    public Stream<NightlyTestUploadFile> uploads() {
        return Stream.concat(
                tests.stream().flatMap(TestResult::uploads),
                allureFiles.uploads());
    }

    public List<TestResult> getTests() {
        return tests;
    }

    public NightlyTestAllureFiles getAllureFiles() {
        return allureFiles;
    }

    public static NightlyTestOutput from(Path directory) throws IOException {
        List<Path> logFiles = new ArrayList<>();
        List<Path> statusFiles = new ArrayList<>();
        List<Path> siteFiles = new ArrayList<>();
        forEachFileIn(directory, file -> {
            if (LOG_FILE_MATCHER.matches(file)) {
                logFiles.add(file);
            } else if (STATUS_FILE_MATCHER.matches(file)) {
                statusFiles.add(file);
            } else if (SITE_FILE_MATCHER.matches(file)) {
                siteFiles.add(file);
            }
        });
        List<TestResult> tests = readTests(directory, logFiles, statusFiles, siteFiles);
        return new NightlyTestOutput(tests, NightlyTestAllureFiles.from(directory));
    }

    private static void forEachFileIn(Path directory, Consumer<Path> action) throws IOException {
        try (Stream<Path> entriesInDirectory = Files.list(directory)) {
            entriesInDirectory.filter(Files::isRegularFile).forEach(action);
        }
    }

    private static List<TestResult> readTests(
            Path directory, List<Path> logFiles, List<Path> statusFiles, List<Path> siteFiles) throws IOException {
        Map<String, TestResult.Builder> resultByTestName = new HashMap<>();
        for (Path logFile : logFiles) {
            getResultBuilder(readTestName(logFile), resultByTestName)
                    .logFile(logFile);
        }
        for (Path statusFile : statusFiles) {
            readStatusFile(statusFile, getResultBuilder(readTestName(statusFile), resultByTestName));
        }
        for (Path siteFile : siteFiles) {
            getResultBuilder(readSiteTestName(siteFile), resultByTestName)
                    .siteFile(siteFile);
        }
        loadReportFiles(directory, resultByTestName);
        return resultByTestName.values().stream()
                .map(TestResult.Builder::build)
                .sorted(Comparator.comparing(TestResult::getTestName))
                .collect(Collectors.toList());
    }

    private static void loadReportFiles(Path directory, Map<String, TestResult.Builder> resultByTestName) throws IOException {
        for (Map.Entry<String, TestResult.Builder> testEntry : resultByTestName.entrySet()) {
            Path testDirectory = directory.resolve(testEntry.getKey());
            if (!Files.isDirectory(testDirectory)) {
                continue;
            }
            TestResult.Builder result = testEntry.getValue();
            try (Stream<Path> files = Files.list(testDirectory)) {
                result.outputFiles(files.filter(NightlyTestOutput::isTestOutputFile)
                        .collect(Collectors.toUnmodifiableList()));
            }
        }
    }

    private static boolean isTestOutputFile(Path file) {
        // A test suite may also have its own Allure report, separate from the one across all the tests
        return LOG_FILE_MATCHER.matches(file)
                || file.endsWith(NightlyTestAllureFiles.REPORT_FILE_NAME);
    }

    private static TestResult.Builder getResultBuilder(
            String testName, Map<String, TestResult.Builder> resultByTestName) {
        return resultByTestName.computeIfAbsent(testName,
                name -> TestResult.builder().testName(name));
    }

    private static void readStatusFile(Path statusFile, TestResult.Builder builder) throws IOException {
        String[] parts = Files.readString(statusFile).split(" ");
        if (parts.length > 0) {
            builder.exitCode(Integer.parseInt(parts[0]));
        }
        if (parts.length > 1) {
            builder.shortId(parts[1]);
        }
    }

    @SuppressFBWarnings("NP_NULL_ON_SOME_PATH_FROM_RETURN_VALUE")
    private static String readTestName(Path file) {
        String fullFilename = file.getFileName().toString();
        return fullFilename.substring(0, fullFilename.indexOf('.'));
    }

    @SuppressFBWarnings("NP_NULL_ON_SOME_PATH_FROM_RETURN_VALUE")
    private static String readSiteTestName(Path file) {
        String fullFilename = file.getFileName().toString();
        return fullFilename.substring(0, fullFilename.lastIndexOf('-'));
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) {
            return true;
        }
        if (object == null || getClass() != object.getClass()) {
            return false;
        }
        NightlyTestOutput that = (NightlyTestOutput) object;
        return Objects.equals(tests, that.tests)
                && Objects.equals(allureFiles, that.allureFiles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tests, allureFiles);
    }

    @Override
    public String toString() {
        return "NightlyTestOutput{" +
                "tests=" + tests +
                ", allureFiles=" + allureFiles +
                '}';
    }
}
