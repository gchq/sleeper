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

import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.table.TableProperty;
import sleeper.core.schema.Schema;
import sleeper.core.table.TableStatus;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

public class SystemTestTablesDsl {

    private final SystemTestInstanceContext instance;

    public SystemTestTablesDsl(SystemTestInstanceContext instance) {
        this.instance = instance;
    }

    public List<String> createMany(int numberOfTables, Schema schema) {
        return createManyWithProperties(numberOfTables, schema, Map.of());
    }

    @Step("Create table {name}")
    public SystemTestTablesDsl create(String name, Schema schema) {
        instance.createTable(name, schema, Map.of());
        return this;
    }

    @Step("Create table with properties: {name}")
    public SystemTestTablesDsl createWithProperties(String name, Schema schema, Map<TableProperty, String> setProperties) {
        instance.createTable(name, schema, setProperties);
        return this;
    }

    public SystemTestTablesDsl create(List<String> names, Schema schema) {
        return createWithProperties(names, schema, Map.of());
    }

    @Step("Create tables with properties: {names}")
    public SystemTestTablesDsl createWithProperties(List<String> names, Schema schema, Map<TableProperty, String> setProperties) {
        names.forEach(name -> instance.createTable(name, schema, setProperties));
        return this;
    }

    @Step("Create {numberOfTables} table(s)")
    public List<String> createManyWithProperties(int numberOfTables, Schema schema, Map<TableProperty, String> setProperties) {
        return instance.createTables(numberOfTables, schema, setProperties);
    }

    @Step("List tables")
    public List<TableStatus> list() {
        return instance.loadTables();
    }

    @Step("For each table")
    public void forEach(Runnable runnable) {
        instance.streamTableProperties().forEach(properties -> {
            instance.setCurrentTable(properties);
            runnable.run();
        });
        instance.setCurrentTable((TableProperties) null);
    }

    @Step("For each of tables {tableNames}")
    public void forEachOf(List<String> tableNames, Runnable runnable) {
        tableNames.forEach(name -> {
            instance.setCurrentTable(name);
            runnable.run();
        });
        instance.setCurrentTable((TableProperties) null);
    }

    @Step("Get properties of tables {descriptors}")
    public Stream<TableProperties> streamPropertiesOf(List<String> descriptors) {
        return descriptors.stream().map(descriptor -> instance.getTablePropertiesByDescriptor(descriptor).orElseThrow());
    }
}
