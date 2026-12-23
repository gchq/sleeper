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

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.systemtest.drivers.nightly.NightlyTestUploadFile.fileInBucketRoot;
import static sleeper.systemtest.drivers.nightly.NightlyTestUploadFile.fileInS3RelativeDir;
import static sleeper.systemtest.drivers.nightly.NightlyTestUploadFile.fileInUploadDir;

class NightlyTestOutputFileSystemIT {
    @TempDir
    private Path tempDir;

    @Nested
    @DisplayName("Find log files")
    class FindLogFiles {
        @Test
        void shouldFindLogFile() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("bulkImportPerformance.log"), "test");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir).uploads())
                    .containsExactly(fileInUploadDir(tempDir.resolve("bulkImportPerformance.log")));
        }

        @Test
        void shouldIgnoreDirectories() throws Exception {
            // Given
            Files.createDirectory(tempDir.resolve("testDir.log"));

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir).uploads())
                    .isEmpty();
        }

        @Test
        void shouldIncludeTwoLogFiles() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("bulkImportPerformance.log"), "test");
            Files.writeString(tempDir.resolve("bulkImportPerformance.tearDown.log"), "test tear down");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("bulkImportPerformance.log")),
                    fileInUploadDir(tempDir.resolve("bulkImportPerformance.tearDown.log")));
            assertThat(output.getTests())
                    .extracting(TestResult::getTestName)
                    .containsExactly("bulkImportPerformance");
        }
    }

    @Nested
    @DisplayName("Find nested report log files")
    class FindNestedReportLogFiles {

        @Test
        void shouldIncludeReportLogFileInsideTestDirectory() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("maven.log"), "test");
            Files.createDirectory(tempDir.resolve("maven"));
            Files.writeString(tempDir.resolve("maven/IngestBatcherIT.shouldCreateTwoJobs.report.log"), "test");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("maven.log")),
                    fileInS3RelativeDir("maven", tempDir.resolve("maven/IngestBatcherIT.shouldCreateTwoJobs.report.log")));
            assertThat(output.getTests())
                    .extracting(TestResult::getTestName)
                    .containsExactly("maven");
        }

        @Test
        void shouldIgnoreNonReportLogFileInsideTestDirectory() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("maven.log"), "test");
            Files.createDirectory(tempDir.resolve("maven"));
            Files.writeString(tempDir.resolve("maven/IngestBatcherIT.shouldCreateTwoJobs.report.other"), "test");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("maven.log")));
            assertThat(output.getTests())
                    .extracting(TestResult::getTestName)
                    .containsExactly("maven");
        }
    }

    @Nested
    @DisplayName("Read status files")
    class ReadStatusFiles {

        @Test
        void shouldReadStatusFiles() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("bulkImportPerformance.status"), "0 bulk-import-instance");
            Files.writeString(tempDir.resolve("compactionPerformance.status"), "1 compaction-instance");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir))
                    .isEqualTo(NightlyTestOutputTestHelper.outputWithTests(List.of(
                            TestResult.builder().testName("bulkImportPerformance")
                                    .shortId("bulk-import-instance").exitCode(0).build(),
                            TestResult.builder().testName("compactionPerformance")
                                    .shortId("compaction-instance").exitCode(1).build())));
        }

        @Test
        void shouldReadStatusFilesWithCodeOnly() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("bulkImportPerformance.status"), "0");
            Files.writeString(tempDir.resolve("compactionPerformance.status"), "1");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir))
                    .isEqualTo(NightlyTestOutputTestHelper.outputWithTests(List.of(
                            TestResult.builder().testName("bulkImportPerformance").exitCode(0).build(),
                            TestResult.builder().testName("compactionPerformance").exitCode(1).build())));
        }

        @Test
        void shouldIgnoreDirectories() throws Exception {
            // Given
            Files.createDirectory(tempDir.resolve("testDir.status"));

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir))
                    .isEqualTo(NightlyTestOutputTestHelper.emptyOutput());
        }

        @Test
        void shouldDefaultStatusCodeTo1WhenStatusFileNotPresent() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("bulkImportPerformance.log"), "test");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir).getTests())
                    .extracting(TestResult::getExitCode)
                    .containsExactly(1);
        }
    }

    @Nested
    @DisplayName("Read Maven site files")
    class ReadSiteFiles {

        @Test
        void shouldReadSiteFiles() throws Exception {
            // Given
            Path siteFile1 = tempDir.resolve("bulkImportPerformance-site.zip");
            Path siteFile2 = tempDir.resolve("compactionPerformance-site.zip");
            Files.writeString(siteFile1, "");
            Files.writeString(siteFile2, "");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir))
                    .isEqualTo(NightlyTestOutputTestHelper.outputWithTests(List.of(
                            TestResult.builder().testName("bulkImportPerformance")
                                    .siteFile(siteFile1).build(),
                            TestResult.builder().testName("compactionPerformance")
                                    .siteFile(siteFile2).build())));
        }
    }

    @Nested
    @DisplayName("Read Allure files generated across all tests")
    class ReadAllureFiles {

        @Test
        void shouldUploadReportIntoRunFolder() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("quick.log"), "test");
            Files.writeString(tempDir.resolve("index.html"), "<html></html>");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("quick.log")),
                    fileInUploadDir(tempDir.resolve("index.html")));
            assertThat(output.getTests())
                    .extracting(TestResult::getTestName)
                    .containsExactly("quick");
        }

        @Test
        void shouldUploadHistoryToBucketRoot() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("index.html"), "<html></html>");
            Files.writeString(tempDir.resolve("history.jsonl"), "{}");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("index.html")),
                    fileInBucketRoot(tempDir.resolve("history.jsonl")));
            assertThat(output.getTests()).isEmpty();
        }

        @Test
        void shouldFindNoAllureFilesWhenReportWasNotGenerated() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("quick.log"), "test");

            // When / Then
            assertThat(NightlyTestOutput.from(tempDir).getAllureFiles()).isEqualTo(NightlyTestAllureFiles.none());
        }

        @Test
        void shouldUploadReportForOneTestSuiteIntoItsDirectory() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("quick.log"), "test");
            Files.createDirectory(tempDir.resolve("quick"));
            Files.writeString(tempDir.resolve("quick/index.html"), "<html></html>");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("quick.log")),
                    fileInS3RelativeDir("quick", tempDir.resolve("quick/index.html")));
            assertThat(output.getAllureFiles()).isEqualTo(NightlyTestAllureFiles.none());
        }

        @Test
        void shouldIgnoreHistoryInsideTestDirectory() throws Exception {
            // Given
            Files.writeString(tempDir.resolve("quick.log"), "test");
            Files.createDirectory(tempDir.resolve("quick"));
            Files.writeString(tempDir.resolve("quick/history.jsonl"), "{}");

            // When
            NightlyTestOutput output = NightlyTestOutput.from(tempDir);

            // Then
            assertThat(output.uploads()).containsExactly(
                    fileInUploadDir(tempDir.resolve("quick.log")));
        }
    }

    @Test
    void shouldIgnoreFileWithUnrecognisedExtension() throws Exception {
        // Given
        Files.writeString(tempDir.resolve("bulkImportPerformance.test"), "test");

        // When / Then
        assertThat(NightlyTestOutput.from(tempDir))
                .isEqualTo(NightlyTestOutputTestHelper.emptyOutput());
    }

}
