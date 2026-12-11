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
package sleeper.bulkimport.runner.partitions;

import org.junit.jupiter.api.Test;

import sleeper.bulkimport.runner.FakeBulkImportContext;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.BulkImportPartitionsStrategyType;
import sleeper.core.properties.table.TableProperties;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_STRATEGY;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;

class BulkImportPartitionsStrategiesTest {
    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, createSchemaWithKey("key"));

    @Test
    void shouldImportToLeafPartitionsByDefault() {
        assertThat(strategy()).isInstanceOf(LeafPartitionsStrategy.class);
    }

    @Test
    void shouldImportToLeafPartitionsWhenSet() {
        // Given
        tableProperties.setEnum(BULK_IMPORT_PARTITIONS_STRATEGY, BulkImportPartitionsStrategyType.LEAF_PARTITIONS);

        // When / Then
        assertThat(strategy()).isInstanceOf(LeafPartitionsStrategy.class);
    }

    @Test
    void shouldUseLevelByLevelStrategyWhenSet() {
        // Given
        tableProperties.setEnum(BULK_IMPORT_PARTITIONS_STRATEGY, BulkImportPartitionsStrategyType.LEVEL_BY_LEVEL);

        // When / Then
        assertThat(strategy()).isInstanceOf(LevelByLevelPartitionsStrategy.class);
    }

    private BulkImportPartitionsStrategy<FakeBulkImportContext> strategy() {
        return BulkImportPartitionsStrategies.forTable(tableProperties);
    }
}
