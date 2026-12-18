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

import java.util.List;

import static java.time.DayOfWeek.FRIDAY;
import static java.time.DayOfWeek.MONDAY;
import static java.time.DayOfWeek.SATURDAY;
import static java.time.DayOfWeek.SUNDAY;
import static java.time.DayOfWeek.WEDNESDAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class NightlyTestDaysTest {

    @Test
    void shouldFormatFunctionalTestDays() {
        NightlyTestDays days = NightlyTestDays.functionalAndPerformanceDays(List.of(MONDAY, FRIDAY), List.of(SATURDAY));

        assertThat(days.functionalCron()).isEqualTo("MON,FRI");
    }

    @Test
    void shouldFormatPerformanceTestDays() {
        NightlyTestDays days = NightlyTestDays.functionalAndPerformanceDays(List.of(MONDAY), List.of(WEDNESDAY, SATURDAY));

        assertThat(days.performanceCron()).isEqualTo("WED,SAT");
    }

    @Test
    void shouldFormatDaysWithAnyTestStartingFromSunday() {
        NightlyTestDays days = NightlyTestDays.functionalAndPerformanceDays(List.of(SATURDAY, MONDAY), List.of(SUNDAY, WEDNESDAY));

        assertThat(days.anyTestCron()).isEqualTo("SUN,MON,WED,SAT");
    }

    @Test
    void shouldRefuseMoreThanOneTestSuiteOnTheSameDay() {
        assertThatThrownBy(() -> NightlyTestDays.functionalAndPerformanceDays(List.of(MONDAY, WEDNESDAY), List.of(WEDNESDAY, FRIDAY)))
                .isInstanceOf(IllegalArgumentException.class)
                .message()
                .contains("WEDNESDAY")
                .doesNotContain("MONDAY", "FRIDAY");
    }
}
