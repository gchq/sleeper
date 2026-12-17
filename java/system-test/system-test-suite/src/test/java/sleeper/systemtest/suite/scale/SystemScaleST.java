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
package sleeper.systemtest.suite.scale;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import sleeper.systemtest.dsl.SleeperDsl;
import sleeper.systemtest.suite.testutil.SystemTest;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.systemtest.suite.fixtures.SystemTestInstance.SYSTEM_SCALE;

@SystemTest
public class SystemScaleST {

    @BeforeEach
    void setUp(SleeperDsl sleeper) {
        sleeper.connectToInstanceAddOfflineTable(SYSTEM_SCALE);
    }

    @Test
    void shouldRunScaleScenario(SleeperDsl sleeper) throws Exception {

        // USER CONFIGURATION

        int tableCount = 10;
        int initialRowsPerLeaf = 0;
        int leafPartitionsPerTable = 128;
        double durationHours = 0.25;

        SystemScaleDsl scale = new SystemScaleDsl(sleeper);

        int importCycles = (int) (durationHours * 60);

        scale.createTables(tableCount);

        scale.createPartitions(tableCount, leafPartitionsPerTable);

        if (initialRowsPerLeaf > 0) {
            scale.seedFiles(tableCount, leafPartitionsPerTable, initialRowsPerLeaf);
        }

        scale.runIngestWorkload(
                tableCount,
                leafPartitionsPerTable,
                importCycles);

        assertThat(scale.waitForSystemToSettle())
                .as("State Store Committer did not recover within 30 minutes")
                .isTrue();
    }
}
