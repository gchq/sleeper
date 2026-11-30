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

import org.apache.commons.lang3.EnumUtils;

import sleeper.bulkimport.core.job.BulkImportJob;
import sleeper.core.properties.model.SleeperPropertyValueUtils;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.table.TableProperty;

import java.util.List;
import java.util.Map;

public class BulkImportPlatformSpec {

    private final TableProperties tableProperties;
    private final Map<String, String> platformSpec;

    public BulkImportPlatformSpec(TableProperties tableProperties, BulkImportJob job) {
        this.tableProperties = tableProperties;
        this.platformSpec = job.getPlatformSpec();
    }

    public String get(TableProperty property) {
        if (null == platformSpec) {
            return tableProperties.get(property);
        }
        return platformSpec.getOrDefault(property.getPropertyName(), tableProperties.get(property));
    }

    public boolean getBoolean(TableProperty property) {
        return Boolean.parseBoolean(get(property));
    }

    public int getInt(TableProperty property) {
        return Integer.parseInt(get(property));
    }

    public List<String> getList(TableProperty property) {
        return SleeperPropertyValueUtils.readList(get(property));
    }

    /**
     * Retrieves the value of a property of an enum type, ignoring case.
     *
     * @param  <E>       the enum type representing valid values of the property
     * @param  property  the property
     * @param  enumClass the class of the enum representing valid values of the property
     * @return           the value of the property
     */
    public <E extends Enum<E>> E getEnumValue(TableProperty property, Class<E> enumClass) {
        String value = get(property);
        E enumValue = EnumUtils.getEnumIgnoreCase(enumClass, value);
        if (enumValue == null) {
            throw new IllegalArgumentException("Unrecognised value for " + property + ": " + value);
        }
        return enumValue;
    }

    public TableProperties getTableProperties() {
        return tableProperties;
    }
}
