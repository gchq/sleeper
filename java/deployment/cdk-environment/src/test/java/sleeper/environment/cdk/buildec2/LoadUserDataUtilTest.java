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
package sleeper.environment.cdk.buildec2;

import org.junit.jupiter.api.Test;

import sleeper.environment.cdk.config.AppContext;
import sleeper.environment.cdk.nightlytests.NightlyTestDays;

import java.util.List;

import static java.time.DayOfWeek.FRIDAY;
import static java.time.DayOfWeek.MONDAY;
import static java.time.DayOfWeek.SATURDAY;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.environment.cdk.buildec2.BuildEC2Image.LOGIN_USER;
import static sleeper.environment.cdk.buildec2.BuildEC2Parameters.BRANCH;
import static sleeper.environment.cdk.buildec2.BuildEC2Parameters.FORK;
import static sleeper.environment.cdk.buildec2.BuildEC2Parameters.REPOSITORY;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_BUCKET;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_DEPLOY_ID;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_RUN_ENABLED;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_RUN_HOUR_UTC;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_SUBNETS;
import static sleeper.environment.cdk.config.AppParameters.VPC_ID;

class LoadUserDataUtilTest {

    @Test
    void shouldLoadUserDataWithNoNightlyTests() {
        assertThat(LoadUserDataUtil.userData(BuildEC2Parameters.from(AppContext.of(
                LOGIN_USER.value("test-user"),
                REPOSITORY.value("a-repo"),
                FORK.value("a-fork"),
                BRANCH.value("feature/something"))), "sg-12345"))
                .startsWith("Content-Type: multipart/mixed;")
                .contains("LOGIN_USER=test-user" + System.lineSeparator() +
                        "REPOSITORY=a-repo" + System.lineSeparator() +
                        "FORK=a-fork" + System.lineSeparator() +
                        "BRANCH=feature/something" + System.lineSeparator())
                .contains("sleeper.bulk.import.eks.api.allowed.security.groups=sg-12345")
                .doesNotContain("write_files");
    }

    @Test
    void shouldLoadUserDataWithNightlyTests() {
        assertThat(LoadUserDataUtil.userData(BuildEC2Parameters.from(AppContext.of(
                LOGIN_USER.value("test-user"),
                REPOSITORY.value("a-repo"),
                FORK.value("a-fork"),
                BRANCH.value("feature/something"),
                NIGHTLY_TEST_RUN_ENABLED.value(true),
                NIGHTLY_TEST_DEPLOY_ID.value("mt"),
                VPC_ID.value("my-vpc"),
                NIGHTLY_TEST_SUBNETS.value("subnet-1", "subnet-2"),
                NIGHTLY_TEST_BUCKET.value("my-bucket"))), "sg-12345"))
                .startsWith("Content-Type: multipart/mixed;")
                .contains("LOGIN_USER=test-user" + System.lineSeparator() +
                        "REPOSITORY=a-repo" + System.lineSeparator() +
                        "FORK=a-fork" + System.lineSeparator() +
                        "BRANCH=feature/something" + System.lineSeparator())
                .contains("sleeper.bulk.import.eks.api.allowed.security.groups=sg-12345")
                .contains("write_files");
    }

    @Test
    void shouldLoadNightlyTestSettings() {
        assertThat(LoadUserDataUtil.nightlyTestSettingsJson(BuildEC2Parameters.from(AppContext.of(
                NIGHTLY_TEST_RUN_ENABLED.value(true),
                NIGHTLY_TEST_DEPLOY_ID.value("mt"),
                VPC_ID.value("my-vpc"),
                NIGHTLY_TEST_SUBNETS.value("subnet-1", "subnet-2"),
                NIGHTLY_TEST_BUCKET.value("my-bucket"),
                FORK.value("my-fork"),
                REPOSITORY.value("my-repo")))))
                .contains("\"deployId\": \"mt\"")
                .contains("\"vpc\": \"my-vpc\"")
                .contains("\"subnets\": \"subnet-1,subnet-2\"")
                .contains("\"repoPath\": \"my-fork/my-repo\"")
                .contains("\"resultsBucket\": \"my-bucket\"");
    }

    @Test
    void shouldLoadCrontab() {
        String crontab = LoadUserDataUtil.crontab(BuildEC2Parameters.builder()
                .context(AppContext.of(
                        NIGHTLY_TEST_RUN_ENABLED.value(true),
                        NIGHTLY_TEST_DEPLOY_ID.value("mt"),
                        NIGHTLY_TEST_RUN_HOUR_UTC.value(20),
                        LOGIN_USER.value("my-user"),
                        VPC_ID.value("my-vpc"),
                        NIGHTLY_TEST_SUBNETS.value("subnet-1", "subnet-2"),
                        NIGHTLY_TEST_BUCKET.value("my-bucket")))
                .nightlyTestDays(NightlyTestDays.functionalAndPerformanceDays(List.of(MONDAY, FRIDAY), List.of(SATURDAY)))
                .build());

        assertThat(crontab.lines().filter(line -> !line.isBlank() && !line.startsWith("#")))
                .containsExactly(
                        "MAILTO=\"\"",
                        "SHELL=/usr/bin/bash",
                        "PATH=$PATH:/usr/bin:/home/my-user/.local/bin",
                        "0 20 * * MON,FRI /home/my-user/.sleeper/builder/sleeper/scripts/test/nightly/startNightlyTestsFromHost.sh my-user functional",
                        "0 20 * * SAT /home/my-user/.sleeper/builder/sleeper/scripts/test/nightly/startNightlyTestsFromHost.sh my-user performance");
    }

}
