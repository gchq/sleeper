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
package sleeper.clients.report.statestore;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toUnmodifiableList;
import static org.assertj.core.api.Assertions.assertThat;

public class StateStoreCommitterRunsByTableTest {
    private static final String DEFAULT_LOG_STREAM = "test-stream";

    private final List<StateStoreCommitterRun> runs = new ArrayList<>();

    @Test
    void shouldFindRunsOnDifferentTables() {
        // Given
        StateStoreCommitterRun run1 = finishedRunWithCommitsInTables("table-1");
        StateStoreCommitterRun run2 = finishedRunWithCommitsInTables("table-2");

        // When
        Map<String, List<StateStoreCommitterRun>> runsByTableId = indexRunsByTableId();

        // Then
        assertThat(runsByTableId).isEqualTo(Map.of(
                "table-1", List.of(run1),
                "table-2", List.of(run2)));
    }

    @Test
    void shouldFindRunWithMultipleTables() {
        // Given
        StateStoreCommitterLambdaRunStarted start = new StateStoreCommitterLambdaRunStarted(DEFAULT_LOG_STREAM, Instant.now(), Instant.now());
        StateStoreCommitterLambdaRunFinished finish = new StateStoreCommitterLambdaRunFinished(DEFAULT_LOG_STREAM, Instant.now(), Instant.now());
        StateStoreCommitSummary commit1 = commitWithTableId("table-1");
        StateStoreCommitSummary commit2 = commitWithTableId("table-2");
        add(StateStoreCommitterRun.builder()
                .logStream(DEFAULT_LOG_STREAM).start(start).finish(finish)
                .commits(List.of(commit1, commit2))
                .build());

        // When
        Map<String, List<StateStoreCommitterRun>> runsByTableId = indexRunsByTableId();

        // Then
        assertThat(runsByTableId).isEqualTo(Map.of(
                "table-1", List.of(StateStoreCommitterRun.builder()
                        .logStream(DEFAULT_LOG_STREAM).start(start).finish(finish)
                        .commits(List.of(commit1))
                        .build()),
                "table-2", List.of(StateStoreCommitterRun.builder()
                        .logStream(DEFAULT_LOG_STREAM).start(start).finish(finish)
                        .commits(List.of(commit2))
                        .build())));
    }

    @Test
    void shouldFindRunWithSameTableMultipleTimes() {
        // Given
        StateStoreCommitterRun run = finishedRunWithCommitsInTables("test-table", "test-table");

        // When
        Map<String, List<StateStoreCommitterRun>> runsByTableId = indexRunsByTableId();

        // Then
        assertThat(runsByTableId).isEqualTo(Map.of(
                "test-table", List.of(run)));
    }

    @Test
    void shouldFindTableWithMultipleRuns() {
        // Given
        StateStoreCommitterRun run1 = finishedRunWithCommitsInTables("test-table");
        StateStoreCommitterRun run2 = finishedRunWithCommitsInTables("test-table");

        // When
        Map<String, List<StateStoreCommitterRun>> runsByTableId = indexRunsByTableId();

        // Then
        assertThat(runsByTableId).isEqualTo(Map.of(
                "test-table", List.of(run1, run2)));
    }

    private Map<String, List<StateStoreCommitterRun>> indexRunsByTableId() {
        return StateStoreCommitterRuns.indexRunsByTableId(runs);
    }

    private StateStoreCommitterRun finishedRunWithCommitsInTables(String... commitTableIds) {
        return add(StateStoreCommitterRun.builder()
                .logStream(DEFAULT_LOG_STREAM)
                .start(new StateStoreCommitterLambdaRunStarted(DEFAULT_LOG_STREAM, Instant.now(), Instant.now()))
                .finish(new StateStoreCommitterLambdaRunFinished(DEFAULT_LOG_STREAM, Instant.now(), Instant.now()))
                .commits(commitsWithTableIds(commitTableIds))
                .build());
    }

    private List<StateStoreCommitSummary> commitsWithTableIds(String... tableIds) {
        return Stream.of(tableIds)
                .map(this::commitWithTableId)
                .collect(toUnmodifiableList());
    }

    private StateStoreCommitSummary commitWithTableId(String tableId) {
        return new StateStoreCommitSummary(DEFAULT_LOG_STREAM, Instant.now(), tableId, "test-commit", Instant.now());
    }

    private StateStoreCommitterRun add(StateStoreCommitterRun run) {
        runs.add(run);
        return run;
    }

}
