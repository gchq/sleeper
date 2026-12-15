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
package sleeper.environment.cdk.nightlytests;

import org.junit.jupiter.api.Test;

import java.time.DayOfWeek;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

public class NightlyTestDaysTest {

    @Test
    void shouldFormatFunctionalTestDays() {
        assertThat(NightlyTestDays.functionalCron()).isEqualTo("MON,WED");
    }

    @Test
    void shouldFormatPerformanceTestDays() {
        assertThat(NightlyTestDays.performanceCron()).isEqualTo("SUN,TUE,THU");
    }

    @Test
    void shouldFormatDaysWithAnyTestStartingFromSunday() {
        assertThat(NightlyTestDays.anyTestCron()).isEqualTo("SUN,MON,TUE,WED,THU");
    }

    @Test
    void shouldNotRunMoreThanOneTestSuiteOnTheSameDay() {
        Set<DayOfWeek> daysWithBothSuites = new HashSet<>(NightlyTestDays.FUNCTIONAL);
        daysWithBothSuites.retainAll(NightlyTestDays.PERFORMANCE);
        assertThat(daysWithBothSuites).isEmpty();
    }
}
