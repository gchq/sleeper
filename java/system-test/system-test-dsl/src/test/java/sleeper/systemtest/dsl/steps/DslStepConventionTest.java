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

package sleeper.systemtest.dsl.steps;

import io.qameta.allure.Step;
import org.approvaltests.Approvals;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import sleeper.systemtest.dsl.CompositeStep;
import sleeper.systemtest.dsl.SleeperDsl;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

public class DslStepConventionTest {

    @Test
    void shouldRecordEachDslCallAsOneStep() throws Exception {
        String violations = analyseDsl().describeViolations();
        if (!violations.isEmpty()) {
            fail(violations);
        }
    }

    @Nested
    class DetectMissingSteps {

        @Test
        void shouldFindPublicMethodWithoutStep() {
            assertThat(analyse(UnannotatedMethodDsl.class).findMissingSteps())
                    .containsExactly(fixtureName("UnannotatedMethodDsl.doSomething()"));
        }

        @Test
        void shouldAllowOverloadThatDelegatesToStep() {
            assertThat(analyse(DefaultsOverloadDsl.class).findMissingSteps()).isEmpty();
        }

        @Test
        void shouldAllowMethodReturningOtherDsl() {
            assertThat(analyse(ParentDsl.class, ChildDsl.class).findMissingSteps()).isEmpty();
        }

        @Test
        void shouldIgnoreClassesWhichAreNotDsl() {
            assertThat(analyse(NotADslClass.class).findMissingSteps()).isEmpty();
        }
    }

    @Nested
    class DetectMultipleSteps {

        @Test
        void shouldFindMethodWithoutStepCallingTwoSteps() {
            assertThat(analyse(CallsTwoStepsDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("CallsTwoStepsDsl.doBoth()"));
        }

        @Test
        void shouldFindMethodWithoutStepCallingSameStepTwice() {
            assertThat(analyse(CallsStepTwiceDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("CallsStepTwiceDsl.doTwice()"));
        }

        @Test
        void shouldFindMethodWithoutStepCallingStepThroughHelper() {
            assertThat(analyse(CallsHelperTwiceDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("CallsHelperTwiceDsl.doTwice()"));
        }

        @Test
        void shouldFindMethodWithoutStepCallingStepInLoop() {
            assertThat(analyse(CallsStepInLoopDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("CallsStepInLoopDsl.doMany(int)"));
        }

        @Test
        void shouldFindMethodWithoutStepCallingStepInLambda() {
            assertThat(analyse(CallsStepInLambdaDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("CallsStepInLambdaDsl.waitForSomething()"));
        }

        @Test
        void shouldFindMethodWithoutStepThatLoopsBeforeCallingStep() {
            assertThat(analyse(LoopBeforeStepDsl.class).findMultipleSteps())
                    .containsExactly(fixtureName("LoopBeforeStepDsl.doAfterCounting(List)"));
        }

        @Test
        void shouldAllowOverloadThatDelegatesToStep() {
            assertThat(analyse(DefaultsOverloadDsl.class).findMultipleSteps()).isEmpty();
        }

        @Test
        void shouldAllowCompositeStep() {
            assertThat(analyse(CompositeStepDsl.class).findMultipleSteps()).isEmpty();
        }
    }

    @Nested
    class DetectUnintendedNesting {

        @Test
        void shouldFindStepOnOverloadThatDelegates() {
            assertThat(analyse(StepOnDelegatingOverloadDsl.class).findUnintendedNesting())
                    .containsExactly(fixtureName("StepOnDelegatingOverloadDsl.waitForTasks(int)") +
                            " calls step " + fixtureName("StepOnDelegatingOverloadDsl.waitForTasks(int, Duration)"));
        }

        @Test
        void shouldFindStepCallingStepThroughPrivateHelper() {
            assertThat(analyse(StepThroughHelperDsl.class).findUnintendedNesting())
                    .containsExactly(fixtureName("StepThroughHelperDsl.first()") +
                            " calls step " + fixtureName("StepThroughHelperDsl.second()"));
        }

        @Test
        void shouldFindStepCallingStepInLambda() {
            assertThat(analyse(StepInLambdaDsl.class).findUnintendedNesting())
                    .containsExactly(fixtureName("StepInLambdaDsl.waitForSomething()") +
                            " calls step " + fixtureName("StepInLambdaDsl.check()"));
        }

        @Test
        void shouldFindStepCallingStepInMethodReference() {
            assertThat(analyse(StepInMethodReferenceDsl.class).findUnintendedNesting())
                    .containsExactly(fixtureName("StepInMethodReferenceDsl.waitForSomething()") +
                            " calls step " + fixtureName("StepInMethodReferenceDsl.check()"));
        }

        @Test
        void shouldFindStepCallingStepInOtherDsl() {
            assertThat(analyse(CallsOtherDsl.class, ChildDsl.class).findUnintendedNesting())
                    .containsExactly(fixtureName("CallsOtherDsl.doSomething()") +
                            " calls step " + fixtureName("ChildDsl.doSomething()"));
        }

        @Test
        void shouldAllowCompositeStep() {
            assertThat(analyse(CompositeStepDsl.class).findUnintendedNesting()).isEmpty();
        }

        @Test
        void shouldAllowSameNameOverloadsThatDoNotCallEachOther() {
            assertThat(analyse(IndependentOverloadsDsl.class).findUnintendedNesting()).isEmpty();
        }

        @Test
        void shouldTerminateOnRecursion() {
            assertThat(analyse(RecursionDsl.class).findUnintendedNesting()).isEmpty();
        }
    }

    @Nested
    class DetectDuplicateStepNames {

        @Test
        void shouldFindStepNameSharedByMethodsInSameClass() {
            assertThat(analyse(SharedNameDsl.class).findDuplicateStepNames())
                    .containsExactly("\"Do something\" is used by " +
                            fixtureName("SharedNameDsl.first()") + ", " + fixtureName("SharedNameDsl.second()"));
        }

        @Test
        void shouldFindStepNameSharedByMethodsInDifferentClasses() {
            assertThat(analyse(ChildDsl.class, RecursionDsl.class).findDuplicateStepNames())
                    .containsExactly("\"Do something\" is used by " +
                            fixtureName("ChildDsl.doSomething()") + ", " + fixtureName("RecursionDsl.doSomething()"));
        }

        @Test
        void shouldFindStepNameSharedByOverloads() {
            assertThat(analyse(IndependentOverloadsDsl.class).findDuplicateStepNames())
                    .containsExactly("\"Wait for jobs\" is used by " +
                            fixtureName("IndependentOverloadsDsl.waitForJobs()") + ", " +
                            fixtureName("IndependentOverloadsDsl.waitForJobs(Duration)"));
        }

        @Test
        void shouldAllowOverloadsWithDifferentStepNames() {
            assertThat(analyse(DistinctOverloadsDsl.class).findDuplicateStepNames()).isEmpty();
        }
    }

    @Test
    void shouldExplainConventionInFailureMessage() {
        Approvals.verify(analyse(UnannotatedMethodDsl.class, CallsTwoStepsDsl.class, StepOnDelegatingOverloadDsl.class, SharedNameDsl.class)
                .describeViolations());
    }

    @Test
    void shouldReportNoViolations() {
        assertThat(analyse(DefaultsOverloadDsl.class, CompositeStepDsl.class).describeViolations()).isEmpty();
    }

    private static DslStepConvention analyse(Class<?>... classes) {
        return DslStepConvention.analyseClasses(List.of(classes));
    }

    private static String fixtureName(String method) {
        return DslStepConventionTest.class.getName() + "." + method;
    }

    private static DslStepConvention analyseDsl() throws Exception {
        Path classesRoot = Path.of(SleeperDsl.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        if (Files.isDirectory(classesRoot)) {
            return analyseClassFilesUnder(classesRoot);
        }
        try (FileSystem jar = FileSystems.newFileSystem(URI.create("jar:" + classesRoot.toUri()), Map.of())) {
            return analyseClassFilesUnder(jar.getPath("/"));
        }
    }

    private static DslStepConvention analyseClassFilesUnder(Path classesRoot) throws IOException {
        Path dslDirectory = classesRoot.resolve("sleeper/systemtest/dsl");
        try (Stream<Path> files = Files.walk(dslDirectory)) {
            List<Path> classFiles = files.filter(file -> file.toString().endsWith(".class")).toList();
            return DslStepConvention.analyse(classFiles.stream().map(DslStepConventionTest::readBytes));
        }
    }

    private static byte[] readBytes(Path file) {
        try {
            return Files.readAllBytes(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Fixtures to check that the convention is enforced. These are not woven, as their bytecode is read without
    // running them.

    static class UnannotatedMethodDsl {
        public void doSomething() {
        }
    }

    static class DefaultsOverloadDsl {
        public void waitForTasks(int expectedTasks) {
            waitForTasks(expectedTasks, java.time.Duration.ofMinutes(1));
        }

        @Step("Wait for {expectedTasks} tasks")
        public void waitForTasks(int expectedTasks, java.time.Duration timeout) {
        }
    }

    static class CallsTwoStepsDsl {
        public void doBoth() {
            first();
            second();
        }

        @Step("First of two")
        public void first() {
        }

        @Step("Second of two")
        public void second() {
        }
    }

    static class CallsStepTwiceDsl {
        public void doTwice() {
            doOnce();
            doOnce();
        }

        @Step("Do once")
        public void doOnce() {
        }
    }

    static class CallsHelperTwiceDsl {
        public void doTwice() {
            helper();
            helper();
        }

        @Step("Do once")
        public void doOnce() {
        }

        private void helper() {
            doOnce();
        }
    }

    static class CallsStepInLoopDsl {
        public void doMany(int times) {
            for (int i = 0; i < times; i++) {
                doOnce();
            }
        }

        @Step("Do once")
        public void doOnce() {
        }
    }

    static class CallsStepInLambdaDsl {
        public void waitForSomething() {
            pollUntil(this::check);
        }

        @Step("Check")
        public boolean check() {
            return true;
        }

        private void pollUntil(Supplier<Boolean> condition) {
            condition.get();
        }
    }

    static class LoopBeforeStepDsl {
        public void doAfterCounting(List<String> items) {
            int count = 0;
            for (String item : items) {
                count += item.length();
            }
            doWithCount(count);
        }

        @Step("Do with count {count}")
        public void doWithCount(int count) {
        }
    }

    static class StepOnDelegatingOverloadDsl {
        @Step("Wait for {expectedTasks} tasks")
        public void waitForTasks(int expectedTasks) {
            waitForTasks(expectedTasks, java.time.Duration.ofMinutes(1));
        }

        @Step("Wait for {expectedTasks} tasks")
        public void waitForTasks(int expectedTasks, java.time.Duration timeout) {
        }
    }

    static class StepThroughHelperDsl {
        @Step("First")
        public void first() {
            helper();
        }

        @Step("Second")
        public void second() {
        }

        private void helper() {
            second();
        }
    }

    static class StepInLambdaDsl {
        @Step("Wait for something")
        public void waitForSomething() {
            pollUntil(() -> check());
        }

        @Step("Check")
        public boolean check() {
            return true;
        }

        private void pollUntil(Supplier<Boolean> condition) {
            condition.get();
        }
    }

    static class StepInMethodReferenceDsl {
        @Step("Wait for something")
        public void waitForSomething() {
            pollUntil(this::check);
        }

        @Step("Check")
        public boolean check() {
            return true;
        }

        private void pollUntil(Supplier<Boolean> condition) {
            condition.get();
        }
    }

    static class ParentDsl {
        public ChildDsl child() {
            return new ChildDsl();
        }
    }

    static class ChildDsl {
        @Step("Do something")
        public void doSomething() {
        }
    }

    static class CallsOtherDsl {
        @Step("Do something")
        public void doSomething() {
            new ChildDsl().doSomething();
        }
    }

    static class CompositeStepDsl {
        @Step("Do both")
        @CompositeStep
        public void doBoth() {
            first();
            second();
        }

        @Step("First")
        public void first() {
        }

        @Step("Second")
        public void second() {
        }
    }

    static class IndependentOverloadsDsl {
        @Step("Wait for jobs")
        public void waitForJobs() {
            waitForJobsWithTimeout(java.time.Duration.ofMinutes(1));
        }

        @Step("Wait for jobs")
        public void waitForJobs(java.time.Duration timeout) {
            waitForJobsWithTimeout(timeout);
        }

        private void waitForJobsWithTimeout(java.time.Duration timeout) {
        }
    }

    static class DistinctOverloadsDsl {
        @Step("Wait for jobs")
        public void waitForJobs() {
        }

        @Step("Wait for jobs with timeout {timeout}")
        public void waitForJobs(java.time.Duration timeout) {
        }
    }

    static class RecursionDsl {
        @Step("Do something")
        public void doSomething() {
            helper(3);
        }

        private void helper(int remaining) {
            if (remaining > 0) {
                helper(remaining - 1);
            }
        }
    }

    static class SharedNameDsl {
        @Step("Do something")
        public void first() {
        }

        @Step("Do something")
        public void second() {
        }
    }

    static class NotADslClass {
        public void doSomething() {
        }
    }
}
