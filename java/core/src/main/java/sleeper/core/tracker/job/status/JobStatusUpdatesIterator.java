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
package sleeper.core.tracker.job.status;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Iterates through the status updates for each job, from status update records where all records for each job are
 * consecutive. Gathers consecutive records with the same job ID, reading ahead by one record to find the end of each
 * job.
 */
class JobStatusUpdatesIterator implements Iterator<JobStatusUpdates> {
    private final Iterator<JobStatusUpdateRecord> records;
    private JobStatusUpdateRecord nextRecord;

    JobStatusUpdatesIterator(Iterator<JobStatusUpdateRecord> records) {
        this.records = records;
    }

    @Override
    public boolean hasNext() {
        return nextRecord != null || records.hasNext();
    }

    @Override
    public JobStatusUpdates next() {
        JobStatusUpdateRecord firstRecord = nextRecord != null ? nextRecord : records.next();
        nextRecord = null;
        String jobId = firstRecord.getJobId();
        List<JobStatusUpdateRecord> jobRecords = new ArrayList<>();
        jobRecords.add(firstRecord);
        while (records.hasNext()) {
            JobStatusUpdateRecord record = records.next();
            if (jobId.equals(record.getJobId())) {
                jobRecords.add(record);
            } else {
                nextRecord = record;
                break;
            }
        }
        return JobStatusUpdates.from(jobId, jobRecords);
    }
}
