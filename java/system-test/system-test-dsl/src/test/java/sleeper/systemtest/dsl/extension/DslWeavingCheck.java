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

package sleeper.systemtest.dsl.extension;

import sleeper.systemtest.dsl.compaction.CompactionDsl;

import java.lang.reflect.Member;
import java.util.stream.Stream;

/**
 * Checks that Allure's step aspect has been woven into the system test DSL.
 */
public class DslWeavingCheck {

    private DslWeavingCheck() {
    }

    /**
     * Fails if the DSL has not been woven.
     *
     * @throws IllegalStateException if the DSL has not been woven
     */
    public static void checkDslIsWoven() {
        if (!isWoven(CompactionDsl.class)) {
            throw new IllegalStateException("The system test DSL is not woven, so calls to it will not be recorded as steps. " +
                    "Load the AspectJ weaver as a Java agent when running tests, with the JVM argument " +
                    "-javaagent:<path to aspectjweaver jar>. " +
                    "Maven does this for the system test modules. " +
                    "VS Code does this with java.test.config in .vscode/settings.json. " +
                    "IntelliJ does this when it imports argLine from the Maven project.");
        }
    }

    private static boolean isWoven(Class<?> dslClass) {
        return Stream.concat(Stream.of(dslClass.getDeclaredFields()), Stream.of(dslClass.getDeclaredMethods()))
                .map(Member::getName)
                .anyMatch(name -> name.startsWith("ajc$"));
    }
}
