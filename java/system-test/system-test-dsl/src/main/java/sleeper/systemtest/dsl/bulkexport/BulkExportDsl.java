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
package sleeper.systemtest.dsl.bulkexport;

import io.qameta.allure.Step;

import sleeper.bulkexport.core.model.BulkExportQuery;
import sleeper.systemtest.dsl.SystemTestContext;
import sleeper.systemtest.dsl.instance.SystemTestInstanceContext;

import java.util.UUID;

import static sleeper.core.properties.table.TableProperty.TABLE_NAME;

// Future methods for class
// - waitForExport
// - retrieveOutput
public class BulkExportDsl {
    private final SystemTestInstanceContext instance;
    private final BulkExportDriver driver;

    public BulkExportDsl(SystemTestContext context) {
        this.instance = context.instance();
        driver = instance.adminRoleDrivers().bulkExport(context);
    }

    @Step("Send a bulk export query for all rows")
    public BulkExportDsl sendAllRowsQuery() {
        driver.sendJob(generateBulkExportQuery());
        return this;
    }

    private BulkExportQuery generateBulkExportQuery() {
        return BulkExportQuery.builder()
                .exportId(UUID.randomUUID().toString())
                .tableName(instance.getTableProperties().get(TABLE_NAME))
                .build();
    }
}
