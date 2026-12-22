// Copyright 2022-2026 Crown Copyright
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Configuration for the Allure 3 report generator, used by generateReport.sh.
// That script sets the environment variables read here.

export default {
    name: "Sleeper system tests",
    // Appended to with the results of each run. Not set if the report is generated without history.
    historyPath: process.env.SLEEPER_REPORT_HISTORY_FILE || undefined,
    historyLimit: 60,
    variables: {
        "Instance IDs": process.env.SLEEPER_REPORT_INSTANCE_IDS || "unknown",
    },
    categories: [
        // Thrown by PollWithRetries when waiting for something in an instance
        { name: "Timed out waiting", matchers: { message: /Timed out after \d+ retries waiting for/ } },
    ],
    plugins: {
        awesome: {
            options: {
                singleFile: true,
                reportName: "Sleeper system tests",
                // systemTestSuite is the nightly test suite (e.g. quick), set by scripts/test/nightly/runTests.sh.
                // Allure Java sets the others from the test class: suite is the class, and with JUnit @Nested classes,
                // parentSuite is the outer class and subSuite is any deeper class.
                groupBy: ["systemTestSuite", "parentSuite", "suite", "subSuite"],
            },
        },
    },
};
