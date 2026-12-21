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
package sleeper.splitter.lambda;

import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse.BatchItemFailure;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.amazonaws.services.lambda.runtime.events.SQSEvent.SQSMessage;
import org.junit.jupiter.api.Test;

import sleeper.core.partition.PartitionTree;
import sleeper.core.properties.PropertiesReloader;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.testutils.FixedTablePropertiesProvider;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.FileReferenceFactory;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.StateStoreProvider;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogsPerTable;
import sleeper.splitter.core.find.FindPartitionsToSplit;
import sleeper.splitter.core.find.SplitPartitionJobDefinition;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.PARTITION_SPLIT_THRESHOLD;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;

public class FindPartitionsToSplitLambdaTest {

    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, createSchemaWithKey("key"));
    private final InMemoryTransactionLogsPerTable transactionLogs = new InMemoryTransactionLogsPerTable();
    private final StateStoreProvider stateStoreProvider = InMemoryTransactionLogStateStore.createProvider(instanceProperties, transactionLogs);
    private final List<SplitPartitionJobDefinition> jobsSent = new ArrayList<>();

    @Test
    void shouldSendJobForPartitionToSplit() {
        // Given
        tableProperties.setNumber(PARTITION_SPLIT_THRESHOLD, 500);
        update(stateStore()).initialise(tableProperties);
        FileReference file = fileFactory().rootFile("file", 600L);
        update(stateStore()).addFile(file);

        // When
        SQSBatchResponse response = invokeForSingleTable();

        // Then
        assertThat(jobsSent).containsExactly(
                new SplitPartitionJobDefinition(tableProperties.get(TABLE_ID),
                        new PartitionTree(stateStore().getAllPartitions()).getRootPartition(),
                        List.of(file.getFilename())));
        assertThat(response.getBatchItemFailures()).isEmpty();
    }

    @Test
    void shouldFailWhenTableIsUnreadable() {
        // Given
        update(stateStore()).initialise(tableProperties);
        transactionLogs.forTable(tableProperties).getFilesLogStore().atStartOfReadTransactions(() -> {
            throw new RuntimeException("The file transaction log is unreadable");
        });

        // When
        SQSBatchResponse response = invokeForSingleTable();

        // Then
        assertThat(jobsSent).isEmpty();
        assertThat(response.getBatchItemFailures()).singleElement()
                .extracting(BatchItemFailure::getItemIdentifier)
                .isEqualTo("test-message");
    }

    @Test
    void shouldIgnoreTableThatWasDeleted() {
        // When
        SQSBatchResponse response = invokeForSingleTable("missing-table");

        // Then
        assertThat(jobsSent).isEmpty();
        assertThat(response.getBatchItemFailures()).isEmpty();
    }

    private SQSBatchResponse invokeForSingleTable() {
        return invokeForSingleTable(tableProperties.get(TABLE_ID));
    }

    private SQSBatchResponse invokeForSingleTable(String tableId) {
        return lambda().handleRequest(event(
                messageForTableWithId(tableId, "test-message")), null);
    }

    private FindPartitionsToSplitLambda lambda() {
        return new FindPartitionsToSplitLambda(new FixedTablePropertiesProvider(tableProperties), PropertiesReloader.neverReload(),
                new FindPartitionsToSplit(instanceProperties, stateStoreProvider, jobsSent::add));
    }

    private SQSEvent event(SQSMessage... messages) {
        SQSEvent event = new SQSEvent();
        event.setRecords(List.of(messages));
        return event;
    }

    private SQSMessage messageForTableWithId(String tableId, String messageId) {
        SQSMessage message = new SQSMessage();
        message.setBody(tableId);
        message.setMessageId(messageId);
        return message;
    }

    private StateStore stateStore() {
        return stateStoreProvider.getStateStore(tableProperties);
    }

    private FileReferenceFactory fileFactory() {
        return FileReferenceFactory.from(instanceProperties, tableProperties, stateStore());
    }
}
