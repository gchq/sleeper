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
package sleeper.clients.report;

import org.approvaltests.Approvals;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.clients.report.CompactionJobStatusReport.Arguments;
import sleeper.clients.report.compaction.job.JsonCompactionJobStatusReporter;
import sleeper.clients.report.compaction.job.StandardCompactionJobStatusReporter;
import sleeper.clients.report.compaction.job.TableWidthMode;
import sleeper.clients.report.job.query.AllJobsQuery;
import sleeper.clients.report.job.query.DetailedJobsQuery;
import sleeper.clients.report.job.query.JobQuery;
import sleeper.clients.report.job.query.RangeJobsQuery;
import sleeper.clients.report.job.query.UnfinishedJobsQuery;
import sleeper.clients.testutil.TestConsoleInput;
import sleeper.clients.testutil.ToStringConsoleOutput;
import sleeper.core.util.cli.CommandArgumentReader;
import sleeper.core.util.cli.CommandArgumentsException;

import java.text.ParseException;
import java.time.Instant;
import java.util.List;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static sleeper.core.testutils.ApprovalTestsHelper.namedApprovalFile;

public class CompactionJobStatusReportTest {

    private final ToStringConsoleOutput output = new ToStringConsoleOutput();
    private final TestConsoleInput input = new TestConsoleInput(output.consoleOut());

    @Nested
    class ParseArguments {

        @Test
        void shouldReadDefaultsWhenOnlyRequiredArgsGiven() {
            // When
            Arguments args = readArguments("my-instance", "my-table", "--all");

            // Then
            assertThat(args.instanceId()).isEqualTo("my-instance");
            assertThat(args.tableName()).isEqualTo("my-table");
            assertThat(args.reporter()).isInstanceOf(StandardCompactionJobStatusReporter.class)
                    .extracting("tableWidthMode").isEqualTo(TableWidthMode.AUTO);
        }

        @Test
        void shouldReadReportTypeJson() {
            // When
            Arguments args = readArguments("json-instance", "json-table", "--format", "json", "--all");

            // Then
            assertThat(args.reporter()).isInstanceOf(JsonCompactionJobStatusReporter.class);
        }

        @Test
        void shouldReadFixedTableWidths() {
            // When
            Arguments args = readArguments("my-instance", "my-table", "--table-widths", "fixed", "--all");

            // Then
            assertThat(args.reporter()).isInstanceOf(StandardCompactionJobStatusReporter.class)
                    .extracting("tableWidthMode").isEqualTo(TableWidthMode.FIXED);
        }

        @Test
        void shouldReadAutoTableWidths() {
            // When
            Arguments args = readArguments("my-instance", "my-table", "--table-widths", "AUTO", "--all");

            // Then
            assertThat(args.reporter()).isInstanceOf(StandardCompactionJobStatusReporter.class)
                    .extracting("tableWidthMode").isEqualTo(TableWidthMode.AUTO);
        }

        @Test
        void shouldIgnoreTableWidthsForJsonFormat() {
            // When
            Arguments args = readArguments("my-instance", "my-table", "--format", "json", "--table-widths", "fixed", "--all");

            // Then
            assertThat(args.reporter()).isInstanceOf(JsonCompactionJobStatusReporter.class);
        }
    }

    @Nested
    @DisplayName("All jobs query")
    class AllJobs {

        @Test
        void shouldQueryAllJobs() {
            // When / Then
            assertThat(queryFromArguments("all-job-instance", "all-job-table", "--all"))
                    .usingRecursiveComparison()
                    .isEqualTo(new AllJobsQuery());
        }

        @Test
        void shouldQueryAllJobsWithShortFlag() {
            // When / Then
            assertThat(queryFromArguments("all-job-instance", "all-job-table", "-a"))
                    .usingRecursiveComparison()
                    .isEqualTo(new AllJobsQuery());
        }
    }

    @Nested
    @DisplayName("Job details query")
    class JobDetails {

        @Test
        void shouldQueryJobWithGivenId() {
            // When / Then
            assertThat(queryFromArguments("detailed-job-instance", "detailed-job-table", "--detailed", "6545"))
                    .usingRecursiveComparison()
                    .isEqualTo(new DetailedJobsQuery(List.of("6545")));
        }

        @Test
        void shouldQueryDetailedJobWithShortFlag() {
            // When / Then
            assertThat(queryFromArguments("detailed-job-instance", "detailed-job-table", "-d", "23"))
                    .usingRecursiveComparison()
                    .isEqualTo(new DetailedJobsQuery(List.of("23")));
        }

        @Test
        void shouldQueryDetailedJobWithIdAttachedToShortOption() {
            // When / Then
            assertThat(queryFromArguments("detailed-job-instance", "detailed-job-table", "-d23"))
                    .usingRecursiveComparison()
                    .isEqualTo(new DetailedJobsQuery(List.of("23")));
        }

        @Test
        void shouldQueryJobWithIdThatLooksLikeAnOption() {
            // When / Then
            assertThat(queryFromArguments("detailed-job-instance", "detailed-job-table", "-d", "-a"))
                    .usingRecursiveComparison()
                    .isEqualTo(new DetailedJobsQuery(List.of("-a")));
        }

        @Test
        void shouldQueryEachJobWhenSeveralIdsGivenSeparatedByCommas() {
            // When / Then
            assertThat(queryFromArguments("detailed-job-instance", "detailed-job-table", "--detailed", "6545,8102"))
                    .usingRecursiveComparison()
                    .isEqualTo(new DetailedJobsQuery(List.of("6545", "8102")));
        }

        @Test
        void shouldRejectDetailedReportWithEmptyJobId() {
            // When / Then
            assertThatThrownBy(() -> readArguments("detail-fail-instance", "detail-fail-table", "--detailed="))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Expected a value for option: detailed");
        }

        @Test
        void shouldRejectDetailedReportWithoutJobId() {
            // When / Then
            assertThatThrownBy(() -> readArguments("detail-fail-instance", "detail-fail-table", "-d"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Expected an argument for option: detailed");
        }
    }

    @Nested
    @DisplayName("Time range query")
    class TimeRange {

        @Test
        void shouldQueryJobsInGivenPeriod() {
            // When / Then
            assertThat(queryFromArguments("range-job-instance", "range-job-table",
                    "--start-time", "20201010093000", "--end-time", "20211008150000"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2020-10-10T09:30:00Z"), Instant.parse("2021-10-08T15:00:00Z")));
        }

        @Test
        void shouldQueryJobsInGivenPeriodWhenRecentFlagAlsoSet() {
            // When / Then
            assertThat(queryFromArguments("range-job-instance", "range-job-table",
                    "--recent", "--start-time", "20201114120101", "--end-time", "20210407150000"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2020-11-14T12:01:01Z"), Instant.parse("2021-04-07T15:00:00Z")));
        }

        @Test
        void shouldQueryJobsInLastFourHoursWhenRecentSetWithNoTimes() {
            // Given
            Instant now = Instant.parse("2024-05-01T12:00:00Z");
            RangeJobsQuery expectedQuery = new RangeJobsQuery(
                    Instant.parse("2024-05-01T08:00:00Z"), now);

            // When / Then
            assertThat(queryFromArgumentsAtTime(now, "range-default-instance", "range-default-table", "-r"))
                    .usingRecursiveComparison()
                    .isEqualTo(expectedQuery);
            assertThat(queryFromArgumentsAtTime(now, "range-default-instance", "range-default-table", "--recent"))
                    .usingRecursiveComparison()
                    .isEqualTo(expectedQuery);
        }

        @Test
        void shouldQueryJobsInDefaultPeriodWhenRecentSetToTrue() {
            // Given
            Instant now = Instant.parse("2024-05-01T12:00:00Z");

            // When / Then
            assertThat(queryFromArgumentsAtTime(now, "range-instance", "range-table", "--recent=true"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2024-05-01T08:00:00Z"), now));
        }

        @Test
        void shouldQueryJobsWithStartTimeButNoEndTime() {
            // When / Then
            assertThat(queryFromArgumentsAtTime(
                    Instant.parse("2024-05-01T10:00:00Z"),
                    "range-instance", "range-table", "--start-time", "20240501080000"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2024-05-01T08:00:00Z"),
                            Instant.parse("2024-05-01T10:00:00Z")));
        }

        @Test
        void shouldQueryJobsWithEndTimeButNoStartTime() {
            // When / Then
            assertThat(queryFromArguments(
                    "range-instance", "range-table", "--end-time", "20240501080000"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2024-05-01T04:00:00Z"),
                            Instant.parse("2024-05-01T08:00:00Z")));
        }

        @Test
        void shouldQueryJobsWithFutureStartTimeAndNoEndTime() {
            // When / Then
            assertThat(queryFromArgumentsAtTime(
                    Instant.parse("2019-12-25T00:00:00Z"),
                    "range-fail-instance", "range-fail-table", "-r",
                    "--start-time", "20200101120000"))
                    .usingRecursiveComparison()
                    .isEqualTo(new RangeJobsQuery(
                            Instant.parse("2020-01-01T12:00:00Z"),
                            Instant.parse("2020-01-01T12:00:00Z")));
        }

        @Test
        void shouldRejectRangeReportWithInvalidDateFormatStartTime() {
            // When / Then
            assertThatThrownBy(() -> queryFromArguments("range-fail-instance", "range-fail-table", "-r",
                    "--start-time", "asdad", "--end-time", "20150411084545"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasCauseInstanceOf(ParseException.class)
                    .hasMessage("start-time parameter doesn't match expected format: yyyyMMddHHmmss");
        }

        @Test
        void shouldRejectRangeReportWithInvalidDateFormatEndTime() {
            // When / Then
            assertThatThrownBy(() -> queryFromArguments("range-fail-instance", "range-fail-table", "-r",
                    "--start-time", "20170404152121", "--end-time", "gdsd"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasCauseInstanceOf(ParseException.class)
                    .hasMessage("end-time parameter doesn't match expected format: yyyyMMddHHmmss");
        }

        @Test
        void shouldRejectRangeReportWithEndTimeBeforeStartTime() {
            // When / Then
            assertThatThrownBy(() -> queryFromArguments("range-fail-instance", "range-fail-table", "-r",
                    "--start-time", "20200101120000", "--end-time", "19700101120000"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasCauseInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Range end is before range start. Range start: 2020-01-01T12:00:00Z, range end: 1970-01-01T12:00:00Z");
        }
    }

    @Nested
    @DisplayName("Unfinished jobs query")
    class UnfinishedJobs {

        @Test
        void shouldQueryUnfinishedJobs() {
            // When / Then
            assertThat(queryFromArguments("unfinished-job-instance", "unfinished-job-table", "--unfinished"))
                    .usingRecursiveComparison()
                    .isEqualTo(new UnfinishedJobsQuery());
        }

        @Test
        void shouldQueryUnfinishedJobsWithShortFlag() {
            // When / Then
            assertThat(queryFromArguments("unfinished-job-instance", "unfinished-job-table", "-u"))
                    .usingRecursiveComparison()
                    .isEqualTo(new UnfinishedJobsQuery());
        }
    }

    @Nested
    @DisplayName("Prompt for query type")
    class Prompt {

        @Test
        void shouldPromptForQueryTypeWhenNoFlagSet() {
            // When / Then
            assertThat(queryFromArgumentsWithInput("a\n", "prompt-instance", "prompt-table"))
                    .usingRecursiveComparison()
                    .isEqualTo(new AllJobsQuery());
        }

        @Test
        void shouldPromptForQueryTypeWhenRecentFlagSetToFalse() {
            // When / Then
            assertThat(queryFromArgumentsWithInput("a\n", "range-instance", "range-table", "--recent=false"))
                    .usingRecursiveComparison()
                    .isEqualTo(new AllJobsQuery());
        }
    }

    // Will change as part of work for https://github.com/gchq/sleeper/issues/8061
    @Nested
    @DisplayName("Cannot combine range flags with other types")
    class CombineRangeWithOthers {

        @Test
        void shouldRejectAllQueryWithTimeFlagsSet() {
            // When / Then
            assertThatThrownBy(() -> readArguments("all-time-instance", "all-time-table", "--all",
                    "--start-time", "20220417053218",
                    "--end-time", "20241122120001"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: ALL, RANGE");
        }

        @Test
        void shouldRejectDetailedQueryWithTimeFlagsSet() {
            // When / Then
            assertThatThrownBy(() -> readArguments("detailed-time-instance", "detailed-time-table", "--detailed", "84916",
                    "--start-time", "20251112140000",
                    "--end-time", "20260101152929"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: DETAILED, RANGE");
        }

        @Test
        void shouldRejectRejectedQuery() {
            // When / Then
            assertThatThrownBy(() -> readArguments("detailed-time-instance", "detailed-time-table", "--rejected"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Expected 2 positional arguments, found 3: [detailed-time-instance, detailed-time-table, --rejected]");
        }

        @Test
        void shouldRejectUnfinishedQueryWithTimeFlagsSet() {
            // When / Then
            assertThatThrownBy(() -> readArguments("detailed-time-instance", "detailed-time-table", "--unfinished",
                    "--start-time", "20260901180000",
                    "--end-time", "20260902175959"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: RANGE, UNFINISHED");
        }
    }

    @Nested
    class HelpText {

        @Test
        void shouldOutputHelpText() {
            // When / Then
            Approvals.verify(CompactionJobStatusReport.USAGE.createHelpText(),
                    namedApprovalFile("CompactionJobStatusReportHelpText"));
        }
    }

    @Nested
    class ArgumentsValidation {

        @Test
        void shouldRejectUnknownReportType() {
            // When / Then
            assertThatThrownBy(() -> readArguments("my-instance", "my-table", "--format", "BAD-REPORT"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Output format not supported: BAD-REPORT. Valid formats: JSON, STANDARD");
        }

        @Test
        void shouldRejectUnknownTableWidthsMode() {
            // When / Then
            assertThatThrownBy(() -> readArguments("my-instance", "my-table", "--table-widths", "wide", "--all"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Table widths mode not supported: wide. Valid modes: AUTO, FIXED");
        }

        @Test
        void shouldRejectMultipleFlagsSet() {
            // When / Then
            assertThatThrownBy(() -> readArguments("multiple-flag-instance", "multiple-flag-table", "--all", "--unfinished"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: ALL, UNFINISHED");
        }

        @Test
        void shouldRejectMultipleFlagsSetAsCombinedShortFlags() {
            // When / Then
            assertThatThrownBy(() -> readArguments("multiple-flag-instance", "multiple-flag-table", "-au"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: ALL, UNFINISHED");
        }

        @Test
        void shouldListEveryQueryTypeSetInTheOrderTheyAppearInTheUsage() {
            // When / Then
            assertThatThrownBy(() -> queryFromArgumentsAtTime(
                    Instant.parse("2026-10-05T14:56:00Z"),
                    "multiple-flag-instance", "multiple-flag-table", "-aur"))
                    .isInstanceOf(CommandArgumentsException.class)
                    .hasNoCause()
                    .hasMessage("Cannot combine query types. Options have been set for the following types: ALL, RANGE, UNFINISHED");
        }
    }

    private JobQuery queryFromArguments(String... args) {
        return readArguments(args).query();
    }

    private JobQuery queryFromArgumentsAtTime(Instant now, String... args) {
        return readArguments(() -> now, args).query();
    }

    private JobQuery queryFromArgumentsWithInput(String inputLines, String... args) {
        input.enterNextPrompts(inputLines.lines().toArray(String[]::new));
        return readArguments(args).query();
    }

    private Arguments readArguments(String... args) {
        return readArguments(() -> {
            throw new IllegalStateException("Unexpected time query");
        }, args);
    }

    private Arguments readArguments(Supplier<Instant> timeSupplier, String... args) {
        return CompactionJobStatusReport.readArguments(
                CommandArgumentReader.parse(CompactionJobStatusReport.USAGE, args),
                timeSupplier, input.consoleIn());
    }
}
