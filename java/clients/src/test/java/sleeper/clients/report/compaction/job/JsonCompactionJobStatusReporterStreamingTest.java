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

package sleeper.clients.report.compaction.job;

import org.junit.jupiter.api.Test;

import sleeper.clients.report.job.query.JobQueryType;
import sleeper.clients.testutil.ToStringConsoleOutput;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

public class JsonCompactionJobStatusReporterStreamingTest extends CompactionJobStatusReporterTestBase {

    @Test
    void shouldWriteEachJobBeforeReadingTheNextJob() {
        // Given
        List<CompactionJobStatus> jobs = mixedJobStatuses();
        ToStringConsoleOutput out = new ToStringConsoleOutput();
        List<String> outputBeforeEachJob = new ArrayList<>();

        // When
        new JsonCompactionJobStatusReporter(out.getPrintStream())
                .report(jobs.stream().peek(job -> outputBeforeEachJob.add(out.toString())), JobQueryType.ALL);

        // Then
        assertThat(outputBeforeEachJob).hasSameSizeAs(jobs);
        for (int i = 1; i < jobs.size(); i++) {
            assertThat(outputBeforeEachJob.get(i))
                    .contains(jobs.get(i - 1).getJobId())
                    .doesNotContain(jobs.get(i).getJobId());
        }
    }
}
