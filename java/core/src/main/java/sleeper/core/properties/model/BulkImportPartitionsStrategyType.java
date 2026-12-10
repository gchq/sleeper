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

package sleeper.core.properties.model;

import org.apache.commons.lang3.EnumUtils;

/**
 * Determines which partitions a bulk import job writes files to.
 */
public enum BulkImportPartitionsStrategyType {
    /**
     * Write a file in each leaf partition that the job has data for.
     */
    LEAF_PARTITIONS,
    /**
     * Write to partitions down to a certain depth of the partition tree. Starts at the root and descends one whole
     * level at a time, until a target number of partitions is reached or passed. Files are written to the
     * partitions at that depth, which may not be leaves, and to any leaf partitions above that depth.
     */
    LEVEL_BY_LEVEL;

    /**
     * Checks if the value is a valid bulk import partitions strategy.
     *
     * @param  value the value
     * @return       true if it is valid
     */
    public static boolean isValid(String value) {
        return EnumUtils.isValidEnumIgnoreCase(BulkImportPartitionsStrategyType.class, value);
    }
}
