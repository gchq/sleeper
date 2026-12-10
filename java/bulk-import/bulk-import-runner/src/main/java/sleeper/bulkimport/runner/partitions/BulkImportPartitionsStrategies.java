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

import sleeper.bulkimport.runner.BulkImportContext;
import sleeper.core.properties.model.BulkImportPartitionsStrategyType;
import sleeper.core.properties.table.TableProperties;

import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_STRATEGY;

/**
 * Finds the strategy a Sleeper table is configured to use to choose which partitions a bulk import job writes to.
 */
public class BulkImportPartitionsStrategies {

    private BulkImportPartitionsStrategies() {
    }

    /**
     * Creates the strategy configured for a Sleeper table.
     *
     * @param  <C>             the type of the context of the bulk import job
     * @param  tableProperties the properties of the Sleeper table
     * @return                 the strategy
     */
    public static <C extends BulkImportContext<C>> BulkImportPartitionsStrategy<C> forTable(TableProperties tableProperties) {
        BulkImportPartitionsStrategyType type = tableProperties.getEnumValue(BULK_IMPORT_PARTITIONS_STRATEGY, BulkImportPartitionsStrategyType.class);
        switch (type) {
            case LEVEL_BY_LEVEL:
                return new LevelByLevelPartitionsStrategy<>();
            case LEAF_PARTITIONS:
            default:
                return new LeafPartitionsStrategy<>();
        }
    }

}
