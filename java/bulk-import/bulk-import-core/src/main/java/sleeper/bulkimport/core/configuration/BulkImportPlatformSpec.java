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
package sleeper.bulkimport.core.configuration;

import sleeper.bulkimport.core.job.BulkImportJob;
import sleeper.core.properties.SleeperPropertiesInvalidException;
import sleeper.core.properties.SleeperPropertyValues;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.table.TableProperty;

import java.util.Map;

public class BulkImportPlatformSpec implements SleeperPropertyValues<TableProperty> {

    private final TableProperties tableProperties;
    private final Map<String, String> platformSpec;

    public BulkImportPlatformSpec(TableProperties tableProperties, BulkImportJob job) {
        this.tableProperties = tableProperties;
        this.platformSpec = job.getPlatformSpec();
    }

    @Override
    public String get(TableProperty property) {
        if (null == platformSpec) {
            return tableProperties.get(property);
        }
        return platformSpec.getOrDefault(property.getPropertyName(), tableProperties.get(property));
    }

    /**
     * Validates the table properties with any overrides from the bulk import job applied.
     *
     * @throws SleeperPropertiesInvalidException if any value is invalid
     */
    public void validate() throws SleeperPropertiesInvalidException {
        TableProperties withOverrides = TableProperties.copyOf(tableProperties);
        if (null != platformSpec) {
            platformSpec.forEach((name, value) -> TableProperty.getIndex().getByName(name)
                    .ifPresent(property -> withOverrides.set(property, value)));
        }
        withOverrides.validate();
    }

    public TableProperties getTableProperties() {
        return tableProperties;
    }
}
