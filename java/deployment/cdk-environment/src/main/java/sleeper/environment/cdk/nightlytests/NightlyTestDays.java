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

import java.time.DayOfWeek;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static java.time.DayOfWeek.MONDAY;
import static java.time.DayOfWeek.SUNDAY;
import static java.time.DayOfWeek.THURSDAY;
import static java.time.DayOfWeek.TUESDAY;
import static java.time.DayOfWeek.WEDNESDAY;
import static java.util.stream.Collectors.joining;

/**
 * The days of the week when each nightly test suite runs. This is used for the crontab on the build EC2 that runs
 * the tests, and for the schedule that starts the build EC2 before the tests. These must agree, otherwise the build
 * EC2 will be started on a day when no tests run, and it will not be stopped by the schedule that waits for tests to
 * finish.
 */
public class NightlyTestDays {

    public static final NightlyTestDays DEFAULT = new NightlyTestDays(
            List.of(MONDAY, WEDNESDAY),
            List.of(SUNDAY, TUESDAY, THURSDAY));

    private final List<DayOfWeek> functionalDays;
    private final List<DayOfWeek> performanceDays;

    private NightlyTestDays(List<DayOfWeek> functionalDays, List<DayOfWeek> performanceDays) {
        Set<DayOfWeek> daysWithBothSuites = new HashSet<>(functionalDays);
        daysWithBothSuites.retainAll(performanceDays);
        if (!daysWithBothSuites.isEmpty()) {
            throw new IllegalArgumentException(
                    "Expected one test suite per day. Note that the functional suite is a subset of the performance suite. The following days include multiple test suites: " + daysWithBothSuites);
        }
        this.functionalDays = functionalDays;
        this.performanceDays = performanceDays;
    }

    /**
     * Creates an instance of this class with the given days for functional and performance test suites.
     *
     * @param  functionalDays  the days that should run the functional test suite
     * @param  performanceDays the days that should run the performance test suite
     * @return                 the settings
     */
    public static NightlyTestDays functionalAndPerformanceDays(List<DayOfWeek> functionalDays, List<DayOfWeek> performanceDays) {
        return new NightlyTestDays(functionalDays, performanceDays);
    }

    /**
     * Formats the days when the functional test suite runs, as a day of week field in a cron expression.
     *
     * @return the days, e.g. "MON,WED"
     */
    public String functionalCron() {
        return cronDays(functionalDays.stream());
    }

    /**
     * Formats the days when the performance test suite runs, as a day of week field in a cron expression.
     *
     * @return the days, e.g. "SUN,TUE,THU"
     */
    public String performanceCron() {
        return cronDays(performanceDays.stream());
    }

    /**
     * Formats the days when any nightly test suite runs, as a day of week field in a cron expression. This is when
     * the build EC2 needs to be started.
     *
     * @return the days, e.g. "SUN,MON,TUE,WED,THU"
     */
    public String anyTestCron() {
        return cronDays(Stream.concat(functionalDays.stream(), performanceDays.stream()));
    }

    private static String cronDays(Stream<DayOfWeek> days) {
        return days.distinct()
                .sorted(Comparator.comparingInt(day -> day.getValue() % 7))
                .map(day -> day.name().substring(0, 3))
                .collect(joining(","));
    }
}
