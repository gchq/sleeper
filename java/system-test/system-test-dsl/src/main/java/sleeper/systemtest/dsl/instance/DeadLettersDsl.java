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
package sleeper.systemtest.dsl.instance;

import io.qameta.allure.Step;

import java.time.Duration;
import java.util.List;

import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.COMPACTION_COMMIT_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.COMPACTION_JOB_CREATION_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.GARBAGE_COLLECTOR_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.TABLE_METRICS_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.TRANSACTION_LOG_SNAPSHOT_CREATION_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.TRANSACTION_LOG_SNAPSHOT_DELETION_DLQ_URL;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.TRANSACTION_LOG_TRANSACTION_DELETION_DLQ_URL;

public class DeadLettersDsl {

    private final DeadLettersDriver driver;

    public DeadLettersDsl(DeadLettersDriver driver) {
        this.driver = driver;
    }

    @Step("Drain {expectedMessages} message(s) from the compaction commit dead letter queue")
    public List<String> drainCompactionCommitDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, COMPACTION_COMMIT_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the compaction job creation dead letter queue")
    public List<String> drainCompactionCreationTriggerDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, COMPACTION_JOB_CREATION_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the garbage collection dead letter queue")
    public List<String> drainGarbageCollectionTriggerDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, GARBAGE_COLLECTOR_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the snapshot creation dead letter queue")
    public List<String> drainSnapshotCreationTriggerDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, TRANSACTION_LOG_SNAPSHOT_CREATION_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the snapshot deletion dead letter queue")
    public List<String> drainSnapshotDeletionTriggerDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, TRANSACTION_LOG_SNAPSHOT_DELETION_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the transaction deletion dead letter queue")
    public List<String> drainTransactionDeletionTriggerDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, TRANSACTION_LOG_TRANSACTION_DELETION_DLQ_URL);
    }

    @Step("Drain {expectedMessages} message(s) from the table metrics dead letter queue")
    public List<String> drainTableMetricsDLQForWholeInstance(int expectedMessages, Duration initialWait) {
        return driver.drainQueueForWholeInstance(expectedMessages, initialWait, TABLE_METRICS_DLQ_URL);
    }

}
