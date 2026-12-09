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

import com.google.gson.Gson;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;

import sleeper.clients.util.ClientsGsonConfig;
import sleeper.clients.util.tablewriter.AutoSizeTableWriter;
import sleeper.clients.util.tablewriter.TableField;
import sleeper.clients.util.tablewriter.TableWriterFactory;
import sleeper.systemtest.drivers.nightly.failures.LastRunFailedException;
import sleeper.systemtest.drivers.nightly.failures.NoRecentRunException;
import sleeper.systemtest.drivers.nightly.failures.TestFailedAndNotRepeatedException;
import sleeper.systemtest.drivers.nightly.failures.TestFailureException;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.stream.Collectors.joining;

@SuppressFBWarnings("URF_UNREAD_FIELD") // Fields are read by GSON
public class NightlyTestSummaryTable {
    private static final Logger LOGGER = LoggerFactory.getLogger(NightlyTestSummaryTable.class);

    private static final Gson GSON = ClientsGsonConfig.standardBuilder().create();

    private final LinkedList<Execution> executions = new LinkedList<>();

    private NightlyTestSummaryTable() {
    }

    public static NightlyTestSummaryTable empty() {
        return new NightlyTestSummaryTable();
    }

    public static NightlyTestSummaryTable fromJson(String json) {
        return GSON.fromJson(json, NightlyTestSummaryTable.class);
    }

    public static NightlyTestSummaryTable fromS3(S3Client s3Client, String bucketName) {
        LOGGER.info("Loading existing test summary from S3");
        if (doesObjectExist(s3Client, bucketName, "summary.json")) {
            String json = s3Client.getObject(
                    request -> request.bucket(bucketName).key("summary.json"),
                    ResponseTransformer.toBytes())
                    .asUtf8String();
            NightlyTestSummaryTable summary = fromJson(json);
            LOGGER.info("Found test summary with {} executions", summary.executions.size());
            return summary;
        } else {
            LOGGER.info("Found no test summary");
            return empty();
        }
    }

    public void saveToS3(S3Client s3Client, String bucketName) {
        LOGGER.info("Saving test summary with {} executions to S3 bucket: {}", executions.size(), bucketName);
        s3Client.putObject(
                request -> request.bucket(bucketName).key("summary.json"),
                RequestBody.fromString(toJson()));
        s3Client.putObject(
                request -> request.bucket(bucketName).key("summary.txt"),
                RequestBody.fromString(toTableString()));
        LOGGER.info("Saved test summary to S3");
    }

    public NightlyTestSummaryTable add(
            NightlyTestTimestamp timestamp, NightlyTestOutput output) {
        executions.addFirst(execution(timestamp, output));
        return this;
    }

    public void checkPassedRecentlyOrExit() {
        try {
            checkPassedRecently(Instant.now());
        } catch (TestFailureException e) {
            LOGGER.error(e.getMessage());
            System.exit(1);
        }
    }

    public void checkPassedRecently(Instant now) throws TestFailureException {
        if (executions.isEmpty()) {
            throw new NoRecentRunException();
        }
        Execution lastRun = getLastRun();
        if (lastRun.getStartTime().isBefore(now.minus(Duration.ofDays(1)))) {
            throw new NoRecentRunException(lastRun.getStartTime());
        }
        if (lastRun.isAnyTestFailed()) {
            throw new LastRunFailedException(lastRun);
        }
        checkNoTestsFailedAndNotRepeated(now);
        LOGGER.info("All tests passed, last run started at {}", lastRun.getStartTime());
    }

    public String toJson() {
        return GSON.toJson(this);
    }

    public String toTableString() {
        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        PrintStream printStream = new PrintStream(outputStream, false, StandardCharsets.UTF_8);
        printTableString(printStream);
        return outputStream.toString(StandardCharsets.UTF_8);
    }

    private void printTableString(PrintStream printStream) {
        TableWriterFactory.Builder tableDefinitionBuilder = TableWriterFactory.builder();

        TableField startTimeField = tableDefinitionBuilder.addField("START_TIME");
        Map<String, TableField> fieldByTestName = addTestFieldsToTable(tableDefinitionBuilder);

        AutoSizeTableWriter.Builder tableBuilder = tableDefinitionBuilder.build().autoSizeTableBuilder();

        addDataToTable(startTimeField, fieldByTestName, tableBuilder);

        tableBuilder.build().write(printStream);
    }

    private Map<String, TableField> addTestFieldsToTable(TableWriterFactory.Builder tableDefinitionBuilder) {
        return executions.stream()
                .flatMap(execution -> execution.tests.stream())
                .map(test -> test.name).distinct()
                .collect(Collectors.toMap(name -> name, tableDefinitionBuilder::addField));
    }

    private void addDataToTable(
            TableField startTimeField, Map<String, TableField> fieldByTestName, AutoSizeTableWriter.Builder tableBuilder) {
        executions.forEach(execution -> tableBuilder.row(rowBuilder -> {
            rowBuilder.value(startTimeField, execution.startTime);
            execution.tests.forEach(test -> rowBuilder.value(fieldByTestName.get(test.name), getTestStatus(test.exitCode)));
        }));
    }

    private String getTestStatus(Integer exitCode) {
        if (exitCode == 0) {
            return "PASSED";
        } else {
            return "FAILED";
        }
    }

    private Execution getLastRun() {
        return executions.getFirst();
    }

    private void checkNoTestsFailedAndNotRepeated(Instant now) throws TestFailureException {
        Set<String> passed = new HashSet<>();
        Instant maxStartTimeToCheck = now.minus(Duration.ofDays(7));
        for (Execution execution : executions) {
            if (execution.getStartTime().isBefore(maxStartTimeToCheck)) {
                break;
            }
            List<Test> failed = new ArrayList<>();
            for (Test test : execution.getTests()) {
                if (passed.contains(test.getName())) {
                    continue;
                }
                if (test.isFailed()) {
                    failed.add(test);
                } else {
                    passed.add(test.getName());
                }
            }
            if (!failed.isEmpty()) {
                throw new TestFailedAndNotRepeatedException(execution, failed);
            }
        }
    }

    private static boolean doesObjectExist(S3Client s3Client, String bucketName, String objectKey) {
        try {
            s3Client.headObject(request -> request.bucket(bucketName).key(objectKey));
            return true;
        } catch (NoSuchKeyException e) {
            return false;
        }
    }

    private static Execution execution(NightlyTestTimestamp timestamp, NightlyTestOutput output) {
        return new Execution(timestamp.toInstant(), tests(output.getTests()));
    }

    private static List<Test> tests(List<TestResult> testResults) {
        return testResults.stream()
                .map(result -> new Test(result.getTestName(), result.getExitCode(), result.getShortId()))
                .sorted(Comparator.comparing(o -> o.name))
                .collect(Collectors.toList());
    }

    @SuppressFBWarnings("URF_UNREAD_FIELD") // Fields are read by GSON
    public static class Execution {

        private final Instant startTime;
        private final List<Test> tests;

        public Execution(Instant startTime, List<Test> tests) {
            this.startTime = startTime;
            this.tests = tests;
        }

        public Instant getStartTime() {
            return startTime;
        }

        public List<Test> getTests() {
            return tests;
        }

        public String describeFailedTests() {
            return Test.describe(tests.stream().filter(Test::isFailed));
        }

        public boolean isAnyTestFailed() {
            return tests.stream().anyMatch(Test::isFailed);
        }
    }

    @SuppressFBWarnings("UWF_NULL_FIELD") // instanceId may be set by GSON with old data
    public static class Test {

        private final String name;
        private final Integer exitCode;
        private final String instanceId; // This is kept in order to read old data with GSON. It contained the short ID.
        private final String shortId;

        public Test(String name, Integer exitCode, String shortId) {
            this.name = name;
            this.exitCode = exitCode;
            this.instanceId = null;
            this.shortId = shortId;
        }

        public static String describe(List<Test> tests) {
            return describe(tests.stream());
        }

        public static String describe(Stream<Test> tests) {
            return tests.map(Test::getDescription).collect(joining(", "));
        }

        public String getName() {
            return name;
        }

        public String getShortId() {
            if (instanceId != null) {
                return instanceId;
            } else {
                return shortId;
            }
        }

        public String getDescription() {
            return name + " (short ID " + getShortId() + ")";
        }

        public boolean isFailed() {
            return exitCode != 0;
        }
    }
}
