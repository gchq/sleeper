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
package sleeper.clients.util.tablewriter;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Tracks which fields should be hidden when writing a table. All fields are shown by default.
 */
class HiddenTableFields {

    private final TableFieldIndex fieldIndex;
    private final Set<Integer> hideFieldIndexes = new HashSet<>();

    HiddenTableFields(TableFieldIndex fieldIndex) {
        this.fieldIndex = fieldIndex;
    }

    /**
     * Sets whether a field should be shown in the table.
     *
     * @param showField      true if the field should be shown, false if it should be hidden
     * @param fieldReference the field
     */
    void showField(boolean showField, TableFieldReference fieldReference) {
        int index = fieldIndex.getField(fieldReference).getIndex();
        if (showField) {
            hideFieldIndexes.remove(index);
        } else {
            hideFieldIndexes.add(index);
        }
    }

    /**
     * Sets whether some fields should be shown in the table.
     *
     * @param showFields true if the fields should be shown, false if they should be hidden
     * @param fields     the fields
     */
    void showFields(boolean showFields, List<? extends TableFieldReference> fields) {
        for (TableFieldReference field : fields) {
            showField(showFields, field);
        }
    }

    /**
     * Checks whether a field should be hidden in the table.
     *
     * @param  field the field
     * @return       true if the field should be hidden
     */
    boolean isHidden(TableField field) {
        return hideFieldIndexes.contains(field.getIndex());
    }
}
