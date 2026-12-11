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

package sleeper.clients.report.job.query;

import sleeper.core.tracker.compaction.job.CompactionJobTracker;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;
import sleeper.core.tracker.ingest.job.IngestJobTracker;
import sleeper.core.tracker.ingest.job.query.IngestJobStatus;
import sleeper.core.util.cli.CommandOption;

import java.util.List;
import java.util.stream.Stream;

/**
 * A query to generate a report on jobs in a job tracker that were rejected as invalid.
 */
public class RejectedJobsQuery implements JobQuery {

    public static final CommandOption COMMAND_OPTION = CommandOption
            .withLongName("rejected").shortName('n')
            .helpText("Reports on all rejected jobs.")
            .build();

    /**
     * Creates a parser for this query type.
     *
     * @return this parser
     */
    public static JobQueryTypeParser parser() {
        return new JobQueryTypeParser(COMMAND_OPTION, RejectedJobsQuery::new);
    }

    @Override
    public Stream<CompactionJobStatus> run(CompactionJobTracker tracker, String tableId) {
        return Stream.empty(); // not implemented
    }

    @Override
    public List<IngestJobStatus> run(IngestJobTracker tracker, String tableId) {
        return tracker.getInvalidJobs();
    }

    @Override
    public JobQueryType getType() {
        return JobQueryType.REJECTED;
    }
}
