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

import com.google.gson.Gson;
import com.google.gson.stream.JsonWriter;

import sleeper.clients.report.job.JsonJobRunSummary;
import sleeper.clients.report.job.JsonJobRunTime;
import sleeper.clients.report.job.query.JobQueryType;
import sleeper.clients.util.ClientsGsonConfig;
import sleeper.core.tracker.compaction.job.query.CompactionJobStatus;
import sleeper.core.tracker.compaction.job.query.CompactionJobUpdateTypeInRun;
import sleeper.core.tracker.job.run.JobRunSummary;
import sleeper.core.tracker.job.run.JobRunTime;
import sleeper.core.tracker.job.run.JobRuns;

import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.util.stream.Stream;

import static sleeper.clients.report.job.JsonJobRunReporter.jobRunsJsonSerializer;

/**
 * Creates reports in JSON format on the status of compaction jobs.
 */
public class JsonCompactionJobStatusReporter implements CompactionJobStatusReporter {
    private final Gson gson = ClientsGsonConfig.standardBuilder()
            .registerTypeAdapter(JobRunSummary.class, JsonJobRunSummary.serializer())
            .registerTypeAdapter(JobRunTime.class, JsonJobRunTime.serializer())
            .registerTypeAdapter(JobRuns.class, jobRunsJsonSerializer(CompactionJobUpdateTypeInRun::typeOfUpdateInRun))
            .create();
    private final PrintStream out;

    public JsonCompactionJobStatusReporter() {
        this(System.out);
    }

    public JsonCompactionJobStatusReporter(PrintStream out) {
        this.out = out;
    }

    /**
     * Writes a JSON array of the jobs. Each job is written to the output as it is read from the stream, so that all
     * jobs are not held in memory at once.
     *
     * @param jobStatuses the status of each job retrieved from the job tracker
     * @param queryType   the type of query made for the report
     */
    @Override
    public void report(Stream<CompactionJobStatus> jobStatuses, JobQueryType queryType) {
        try {
            JsonWriter jsonWriter = gson.newJsonWriter(new PrintStreamWriter(out));
            jsonWriter.beginArray();
            jobStatuses.forEach(job -> gson.toJson(job, CompactionJobStatus.class, jsonWriter));
            jsonWriter.endArray();
            jsonWriter.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        out.println();
    }

    /**
     * Writes characters directly to a print stream without buffering. The print stream is not closed when this writer
     * is closed.
     */
    private static class PrintStreamWriter extends Writer {
        private final PrintStream out;

        PrintStreamWriter(PrintStream out) {
            this.out = out;
        }

        @Override
        public void write(char[] buffer, int offset, int length) {
            out.print(new String(buffer, offset, length));
        }

        @Override
        public void write(String string) {
            out.print(string);
        }

        @Override
        public void flush() {
            out.flush();
        }

        @Override
        public void close() {
            out.flush();
        }
    }
}
