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

package sleeper.systemtest.dsl.steps;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.qameta.allure.Allure;
import io.qameta.allure.AllureLifecycle;
import io.qameta.allure.FileSystemResultsWriter;
import io.qameta.allure.junitplatform.AllureJunitPlatform;
import org.approvaltests.Approvals;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.io.TempDir;
import org.junit.platform.launcher.Launcher;
import org.junit.platform.launcher.core.LauncherConfig;
import org.junit.platform.launcher.core.LauncherFactory;

import sleeper.compaction.core.job.creation.strategy.impl.BasicCompactionStrategy;
import sleeper.core.util.PollWithRetries;
import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.dsl.extension.DslWeavingCheck;
import sleeper.systemtest.dsl.extension.SleeperSystemTestExtension;
import sleeper.systemtest.dsl.instance.SystemTestDeploymentContext;
import sleeper.systemtest.dsl.testutil.InMemorySystemTestDrivers;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectMethod;
import static org.junit.platform.launcher.core.LauncherDiscoveryRequestBuilder.request;
import static sleeper.core.properties.table.TableProperty.COMPACTION_FILES_BATCH_SIZE;
import static sleeper.core.properties.table.TableProperty.COMPACTION_STRATEGY_CLASS;
import static sleeper.core.properties.table.TableProperty.PARTITION_SPLIT_THRESHOLD;
import static sleeper.systemtest.dsl.testutil.InMemoryTestInstance.IN_MEMORY_MAIN;
import static sleeper.systemtest.dsl.testutil.SystemTestParametersTestHelper.UNIT_TEST_PARAMETERS;

public class DslStepRecordingTest {

    private static final String RUN_SCENARIOS_PARAMETER = "sleeper.systemtest.steps.scenarios";

    @TempDir
    private Path resultsDir;

    @BeforeEach
    void checkDslIsWoven() {
        DslWeavingCheck.checkDslIsWoven();
    }

    @Test
    void shouldRecordPassingSequenceOfSteps() throws Exception {
        Approvals.verify(runScenarioPrintSteps("passingSequence"));
    }

    @Test
    void shouldRecordNestedSteps() throws Exception {
        Approvals.verify(runScenarioPrintSteps("nestedSteps"));
    }

    @Test
    void shouldRecordTimedOutWait() throws Exception {
        Approvals.verify(runScenarioPrintSteps("timedOutWait"));
    }

    @Test
    void shouldRecordFailureInNestedStep() throws Exception {
        Approvals.verify(runScenarioPrintSteps("failureInNestedStep"));
    }

    @Test
    void shouldRecordFailingAssertionAfterLastStep() throws Exception {
        Approvals.verify(runScenarioPrintSteps("failingAssertionAfterLastStep"));
    }

    /**
     * Tests that use the DSL, which are run by the tests above. These are skipped when run any other way.
     * <p>
     * Some of these fail and leave work in progress in the in-memory drivers, so each run gets its own drivers rather
     * than sharing them with other in-memory DSL tests.
     */
    @ExtendWith({OnlyRunFromStepRecordingTest.class, IsolatedInMemorySystemTestExtension.class})
    static class Scenarios {

        @BeforeEach
        void setUp(SleeperDsl sleeper) {
            sleeper.connectToInstanceAddOnlineTable(IN_MEMORY_MAIN);
            sleeper.updateTableProperties(Map.of(
                    COMPACTION_STRATEGY_CLASS, BasicCompactionStrategy.class.getName(),
                    COMPACTION_FILES_BATCH_SIZE, "2"));
        }

        @Test
        void passingSequence(SleeperDsl sleeper) {
            sleeper.ingest().direct(null)
                    .numberedRows(LongStream.range(0, 50))
                    .numberedRows(LongStream.range(50, 100));
            sleeper.compaction().createJobs(1).waitForTasks(1).waitForJobs();
        }

        @Test
        void nestedSteps(SleeperDsl sleeper) {
            sleeper.updateTableProperties(Map.of(PARTITION_SPLIT_THRESHOLD, "50"));
            sleeper.ingest().direct(null).numberedRows(LongStream.range(0, 100));
            sleeper.partitioning().split();
            sleeper.compaction().splitFilesAndRunJobs(2);
        }

        @Test
        void timedOutWait(SleeperDsl sleeper) {
            sleeper.ingest().direct(null)
                    .numberedRows(LongStream.range(0, 50))
                    .numberedRows(LongStream.range(50, 100));
            sleeper.compaction().waitForTotalFileReferences(1, PollWithRetries.immediateRetries(2));
        }

        @Test
        void failureInNestedStep(SleeperDsl sleeper) {
            sleeper.updateTableProperties(Map.of(PARTITION_SPLIT_THRESHOLD, "50"));
            sleeper.ingest().direct(null).numberedRows(LongStream.range(0, 100));
            sleeper.partitioning().split();
            sleeper.compaction().splitFilesAndRunJobs(3);
        }

        @Test
        void failingAssertionAfterLastStep(SleeperDsl sleeper) {
            sleeper.ingest().direct(null)
                    .numberedRows(LongStream.range(0, 50))
                    .numberedRows(LongStream.range(50, 100));
            sleeper.compaction().createJobs(1).waitForTasks(1).waitForJobs();
            assertThat(sleeper.tableFiles().references().size())
                    .as("number of file references")
                    .isEqualTo(2);
        }
    }

    /**
     * Sets up the DSL with in-memory drivers that are not shared with other tests.
     */
    static class IsolatedInMemorySystemTestExtension extends SleeperSystemTestExtension {
        IsolatedInMemorySystemTestExtension() {
            super(new SystemTestDeploymentContext(UNIT_TEST_PARAMETERS, new InMemorySystemTestDrivers()));
        }
    }

    /**
     * Skips the scenarios unless they're run by the tests above.
     */
    static class OnlyRunFromStepRecordingTest implements ExecutionCondition {
        @Override
        public ConditionEvaluationResult evaluateExecutionCondition(ExtensionContext context) {
            if (context.getConfigurationParameter(RUN_SCENARIOS_PARAMETER, Boolean::parseBoolean).orElse(false)) {
                return ConditionEvaluationResult.enabled("Run from " + DslStepRecordingTest.class.getSimpleName());
            } else {
                return ConditionEvaluationResult.disabled("Only run from " + DslStepRecordingTest.class.getSimpleName());
            }
        }
    }

    private String runScenarioPrintSteps(String scenario) throws IOException {
        runScenario(scenario);
        List<JsonObject> results = readTestResults();
        assertThat(results).hasSize(1);
        return printTestResult(results.get(0));
    }

    private void runScenario(String scenario) {
        AllureLifecycle lifecycle = new AllureLifecycle(new FileSystemResultsWriter(resultsDir));
        Launcher launcher = LauncherFactory.create(LauncherConfig.builder()
                .enableTestExecutionListenerAutoRegistration(false)
                .addTestExecutionListeners(new AllureJunitPlatform(lifecycle))
                .build());
        AllureLifecycle lifecycleBefore = Allure.getLifecycle();
        Allure.setLifecycle(lifecycle);
        try {
            launcher.execute(request()
                    .selectors(selectMethod(Scenarios.class, scenario, SleeperDsl.class.getName()))
                    .configurationParameter(RUN_SCENARIOS_PARAMETER, "true")
                    .build());
        } finally {
            Allure.setLifecycle(lifecycleBefore);
        }
    }

    private List<JsonObject> readTestResults() throws IOException {
        try (Stream<Path> files = Files.list(resultsDir)) {
            return files.filter(file -> file.getFileName().toString().endsWith("-result.json"))
                    .map(DslStepRecordingTest::readJson)
                    .toList();
        }
    }

    private static JsonObject readJson(Path file) {
        try {
            return JsonParser.parseString(Files.readString(file)).getAsJsonObject();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static String printTestResult(JsonObject test) {
        StringBuilder builder = new StringBuilder();
        builder.append("Steps:\n");
        printSteps(test, 1, builder);
        builder.append("Test ").append(test.get("status").getAsString()).append("\n");
        printFailureMessage(test, 1, builder);
        return builder.toString();
    }

    private static void printSteps(JsonObject parent, int depth, StringBuilder builder) {
        JsonArray steps = parent.getAsJsonArray("steps");
        if (steps == null) {
            return;
        }
        for (JsonElement element : steps) {
            JsonObject step = element.getAsJsonObject();
            builder.append(indent(depth))
                    .append(step.get("name").getAsString())
                    .append(": ").append(step.get("status").getAsString())
                    .append("\n");
            printFailureMessage(step, depth + 1, builder);
            printSteps(step, depth + 1, builder);
        }
    }

    private static void printFailureMessage(JsonObject result, int depth, StringBuilder builder) {
        JsonObject details = result.getAsJsonObject("statusDetails");
        if (details == null || !details.has("message")) {
            return;
        }
        for (String line : details.get("message").getAsString().split("\n")) {
            builder.append(indent(depth)).append("| ").append(line.stripTrailing()).append("\n");
        }
    }

    private static String indent(int depth) {
        return "  ".repeat(depth);
    }
}
