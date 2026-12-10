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
import sleeper.core.partition.PartitionTree;
import sleeper.core.partition.PartitionsBuilder;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.IntType;
import sleeper.core.testutils.printers.PartitionsPrinter;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.schema.SchemaTestHelper.createSchemaWithKey;

class LevelByLevelPartitionsStrategyTest {
    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final Schema schema = createSchemaWithKey("key", new IntType());
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);

    @Test
    void shouldStopAtLevelWhereTargetIsReached() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 2);

        // When / Then
        assertThat(partitionsForImport(fourLeafTree()))
                .withRepresentation(PartitionsPrinter.representation(tableProperties))
                .isEqualTo(new PartitionsBuilder(tableProperties)
                        .rootFirst("root")
                        .splitToNewChildren("root", "L", "R", 50)
                        .buildTree());
    }

    @Test
    void shouldImportToRootWhenTargetIsOne() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 1);

        // When / Then
        assertThat(partitionsForImport(fourLeafTree()))
                .withRepresentation(PartitionsPrinter.representation(tableProperties))
                .isEqualTo(new PartitionsBuilder(tableProperties).singlePartition("root").buildTree());
    }

    @Test
    void shouldDescendWholeLevelWhenTargetFallsWithinIt() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 3);
        PartitionTree tree = new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50)
                .splitToNewChildren("L", "LL", "LR", 25)
                .splitToNewChildren("R", "RL", "RR", 75)
                .splitToNewChildren("LL", "LLL", "LLR", 10)
                .splitToNewChildren("LR", "LRL", "LRR", 40)
                .splitToNewChildren("RL", "RLL", "RLR", 60)
                .splitToNewChildren("RR", "RRL", "RRR", 90)
                .buildTree();

        // When / Then
        assertThat(partitionsForImport(tree))
                .withRepresentation(PartitionsPrinter.representation(tableProperties))
                .isEqualTo(fourLeafTree());
    }

    @Test
    void shouldKeepTreeWhenDescendingWholeLevelReachesAllLeafPartitions() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 3);
        PartitionTree tree = fourLeafTree();

        // When / Then
        assertThat(partitionsForImport(tree)).isSameAs(tree);
    }

    @Test
    void shouldKeepTreeWhenTargetMatchesNumberOfLeafPartitions() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 4);
        PartitionTree tree = fourLeafTree();

        // When / Then
        assertThat(partitionsForImport(tree)).isSameAs(tree);
    }

    @Test
    void shouldKeepTreeWhenTargetIsMoreThanNumberOfLeafPartitions() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 10);
        PartitionTree tree = fourLeafTree();

        // When / Then
        assertThat(partitionsForImport(tree)).isSameAs(tree);
    }

    @Test
    void shouldStopAtLevelWhereTargetIsReachedInUnbalancedTree() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 2);
        PartitionTree tree = new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50)
                .splitToNewChildren("L", "LL", "LR", 25)
                .splitToNewChildren("LL", "LLL", "LLR", 10)
                .buildTree();

        // When / Then
        assertThat(partitionsForImport(tree))
                .withRepresentation(PartitionsPrinter.representation(tableProperties))
                .isEqualTo(new PartitionsBuilder(tableProperties)
                        .rootFirst("root")
                        .splitToNewChildren("root", "L", "R", 50)
                        .buildTree());
    }

    @Test
    void shouldCountLeafPartitionsAboveTheLevelReachedInUnbalancedTree() {
        // Given
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 3);
        PartitionTree tree = new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50)
                .splitToNewChildren("L", "LL", "LR", 25)
                .splitToNewChildren("LL", "LLL", "LLR", 10)
                .buildTree();

        // When / Then
        assertThat(partitionsForImport(tree))
                .withRepresentation(PartitionsPrinter.representation(tableProperties))
                .isEqualTo(new PartitionsBuilder(tableProperties)
                        .rootFirst("root")
                        .splitToNewChildren("root", "L", "R", 50)
                        .splitToNewChildren("L", "LL", "LR", 25)
                        .buildTree());
    }

    private PartitionTree fourLeafTree() {
        return new PartitionsBuilder(tableProperties)
                .rootFirst("root")
                .splitToNewChildren("root", "L", "R", 50)
                .splitToNewChildren("L", "LL", "LR", 25)
                .splitToNewChildren("R", "RL", "RR", 75)
                .buildTree();
    }

    private PartitionTree partitionsForImport(PartitionTree tree) {
        return new LevelByLevelPartitionsStrategy<FakeBulkImportContext>().partitionsForImport(null, tableProperties, tree, null);
    }
}
