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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.properties.table.TableProperties;
import sleeper.core.statestore.AllReferencesToAllFiles;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.StateStore;
import sleeper.core.util.PollWithRetries;

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static java.util.Map.entry;

public class TableFilesDsl {
    public static final Logger LOGGER = LoggerFactory.getLogger(TableFilesDsl.class);

    private final SystemTestInstanceContext instance;

    public TableFilesDsl(SystemTestInstanceContext instance) {
        this.instance = instance;
    }

    @Step("Get all files in the state store")
    public AllReferencesToAllFiles all() {
        return loadAllFiles();
    }

    @Step("Get file references in the state store")
    public List<FileReference> references() {
        return instance.getStateStore().getFileReferences();
    }

    @Step("Count rows by filename in the state store")
    public Map<String, Long> rowsByFilename() {
        return loadAllFiles().rowsByFilename();
    }

    @Step("Wait for files in the state store to meet expected state")
    public TableFilesDsl waitForState(Predicate<AllReferencesToAllFiles> stateCheck, PollWithRetries poll) throws InterruptedException {
        poll.pollUntil("files meet expected state", () -> {
            AllReferencesToAllFiles files = loadAllFiles();
            LOGGER.info("Found {} file references, {} referenced files, {} unreferenced files",
                    files.countFileReferences(),
                    files.getFilesWithReferences().size(),
                    files.getFilesWithNoReferences().size());
            return stateCheck.test(files);
        });
        return this;
    }

    @Step("Get all files in the state store of each table")
    public Map<String, AllReferencesToAllFiles> filesByTable() {
        return instance.streamTableProperties().parallel()
                .map(this::getFiles)
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Step("Get file references in the state store of each table")
    public Map<String, List<FileReference>> referencesByTable() {
        return instance.streamTableProperties().parallel()
                .map(this::getReferences)
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    @Step("Get file references in the state store of tables: {tableDescriptors}")
    public Map<String, List<FileReference>> referencesByTable(List<String> tableDescriptors) {
        return tableDescriptors.stream()
                .map(descriptor -> instance.getTablePropertiesByDescriptor(descriptor).orElseThrow())
                .parallel()
                .map(this::getReferences)
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private AllReferencesToAllFiles loadAllFiles() {
        return instance.getStateStore().getAllFilesWithMaxUnreferenced(10000);
    }

    private Map.Entry<String, List<FileReference>> getReferences(TableProperties properties) {
        StateStore stateStore = instance.getStateStore(properties);
        return entry(instance.getTableDescriptor(properties), stateStore.getFileReferences());
    }

    private Map.Entry<String, AllReferencesToAllFiles> getFiles(TableProperties properties) {
        StateStore stateStore = instance.getStateStore(properties);
        return entry(instance.getTableDescriptor(properties),
                stateStore.getAllFilesWithMaxUnreferenced(100));
    }
}
