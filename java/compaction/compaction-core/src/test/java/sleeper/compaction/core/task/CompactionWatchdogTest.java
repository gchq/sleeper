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
package sleeper.compaction.core.task;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import sleeper.core.testutils.TestInstantSupplier;
import sleeper.core.util.ThreadSleep;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.testutils.SupplierTestHelper.supplyTimes;

public class CompactionWatchdogTest {

    private static final Instant JOB_START = Instant.parse("2026-10-26T10:00:00Z");
    private static final Duration CHECK_PERIOD = Duration.ofSeconds(30);

    private final CompactionStallDetector detector = new CompactionStallDetector(
            Duration.ofMinutes(10), Duration.ofMinutes(5));
    private final ControlledSleep sleep = new ControlledSleep();
    private final List<CompactionStall> stalls = new CopyOnWriteArrayList<>();
    private final CountDownLatch stallHandled = new CountDownLatch(1);
    private CompactionWatchdog watchdog;

    @AfterEach
    void tearDown() {
        if (watchdog != null) {
            watchdog.close();
        }
    }

    @Test
    void shouldCallHandlerOnceWhenStalled() throws Exception {
        // Given no progress, and the time at each check
        TestInstantSupplier checkTimes = supplyTimes(
                Instant.parse("2026-10-26T10:05:00Z"),
                Instant.parse("2026-10-26T10:10:00Z"));
        startWatchdog(new CompactionProgressMonitor(supplyTimes()), checkTimes);

        // When the watchdog runs two checks
        sleep.startNextCheck();
        sleep.startNextCheck();

        // Then the second check finds a stall
        assertThat(stallHandled.await(10, TimeUnit.SECONDS)).isTrue();
        watchdog.close();
        assertThat(stalls).containsExactly(new CompactionStall(
                "No progress update received in 10m 0s since compaction started, exceeding maximum of 10m 0s",
                Instant.parse("2026-10-26T10:10:00Z")));
        assertThat(checkTimes.getRemainingTimes()).isEmpty();
        assertThat(sleep.waits).containsExactly(CHECK_PERIOD, CHECK_PERIOD);
    }

    @Test
    void shouldNotCallHandlerWhileProgressing() throws Exception {
        // Given the time of each progress update, and the time at each check
        CompactionProgressMonitor monitor = new CompactionProgressMonitor(supplyTimes(
                Instant.parse("2026-10-26T10:04:00Z"),
                Instant.parse("2026-10-26T10:08:00Z")));
        TestInstantSupplier checkTimes = supplyTimes(
                Instant.parse("2026-10-26T10:05:00Z"),
                Instant.parse("2026-10-26T10:12:00Z"));
        startWatchdog(monitor, checkTimes);

        // When there is progress before each of two checks
        monitor.accept(100);
        sleep.startNextCheck();
        monitor.accept(200);
        sleep.startNextCheck();
        sleep.awaitSleepingBeforeNextCheck(); // Let the second check finish before closing
        watchdog.close();

        // Then
        assertThat(stalls).isEmpty();
        assertThat(checkTimes.getRemainingTimes()).isEmpty();
    }

    @Test
    void shouldStopWithoutCheckingWhenClosed() throws Exception {
        // Given
        TestInstantSupplier checkTimes = supplyTimes();
        startWatchdog(new CompactionProgressMonitor(supplyTimes()), checkTimes);
        sleep.awaitSleepingBeforeNextCheck();

        // When we close before the first check
        watchdog.close();

        // Then
        assertThat(stalls).isEmpty();
        assertThat(sleep.waits).containsExactly(CHECK_PERIOD);
    }

    @Test
    void shouldStopWhenAlreadyInterruptedWhileClosing() throws Exception {
        // Given
        startWatchdog(new CompactionProgressMonitor(supplyTimes()), supplyTimes());
        sleep.awaitSleepingBeforeNextCheck();
        Thread.currentThread().interrupt();

        // When we close from an interrupted thread before the first check
        boolean interrupted;
        try {
            watchdog.close();
        } finally {
            // Clear the interrupt so it does not affect later tests
            interrupted = Thread.interrupted();
        }

        // Then
        assertThat(interrupted).as("interrupt flag should be kept").isTrue();
        assertThat(stalls).isEmpty();
    }

    @Test
    void shouldWaitForStallHandlerAndRestoreInterruptWhenInterruptedWhileClosing() throws Exception {
        // Given a stall handler is running, so close must wait for it
        CountDownLatch handlerStarted = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        CountDownLatch handlerFinished = new CountDownLatch(1);
        startWatchdog(new CompactionProgressMonitor(supplyTimes()),
                supplyTimes(Instant.parse("2026-10-26T10:10:00Z")),
                stall -> {
                    handlerStarted.countDown();
                    try {
                        releaseHandler.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    } finally {
                        handlerFinished.countDown();
                    }
                });
        sleep.startNextCheck(); // The first check finds a stall
        assertThat(handlerStarted.await(10, TimeUnit.SECONDS)).isTrue();

        // When we close from an interrupted thread, and release the handler once close has blocked or returned
        AtomicBoolean handlerFinishedBeforeClose = new AtomicBoolean();
        AtomicBoolean interruptedAfterClose = new AtomicBoolean();
        Thread closer = new Thread(() -> {
            Thread.currentThread().interrupt();
            watchdog.close();
            handlerFinishedBeforeClose.set(handlerFinished.getCount() == 0);
            interruptedAfterClose.set(Thread.currentThread().isInterrupted());
        });
        closer.start();
        awaitBlockedOrFinished(closer);
        releaseHandler.countDown();
        closer.join(10_000);

        // Then
        assertThat(closer.isAlive()).as("close should finish").isFalse();
        assertThat(handlerFinishedBeforeClose).as("close should wait for stall handler").isTrue();
        assertThat(interruptedAfterClose).as("interrupt flag should be restored").isTrue();
    }

    /**
     * Waits until a thread is blocked indefinitely, or has finished. For a thread calling close, this means it is
     * either
     * blocked waiting for the stall handler, or close returned without waiting.
     *
     * @param thread the thread
     */
    private static void awaitBlockedOrFinished(Thread thread) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TERMINATED) {
            assertThat(Instant.now()).as("thread should block or finish").isBefore(deadline);
            Thread.sleep(1);
        }
    }

    private void startWatchdog(CompactionProgressMonitor monitor, TestInstantSupplier checkTimes) {
        startWatchdog(monitor, checkTimes, stall -> {
            stalls.add(stall);
            stallHandled.countDown();
        });
    }

    private void startWatchdog(CompactionProgressMonitor monitor, TestInstantSupplier checkTimes, Consumer<CompactionStall> stallHandler) {
        watchdog = new CompactionWatchdog("test-job", JOB_START, monitor, detector, CHECK_PERIOD,
                checkTimes, sleep, stallHandler);
        watchdog.start();
    }

    /**
     * A fake for the sleep between progress checks, which lets the test decide when each check happens. The watchdog
     * thread sleeps before every check, so it goes: sleep, check, sleep, check... Here, each sleep blocks until the
     * test calls {@link #startNextCheck()}.
     */
    private static class ControlledSleep implements ThreadSleep {
        private final List<Duration> waits = new CopyOnWriteArrayList<>();
        private final BlockingQueue<Object> sleepsStarted = new LinkedBlockingQueue<>();
        private final BlockingQueue<Object> wakeUps = new LinkedBlockingQueue<>();

        @Override
        public void waitForMillis(long milliseconds) throws InterruptedException {
            waits.add(Duration.ofMillis(milliseconds));
            sleepsStarted.put(new Object());
            wakeUps.take();
        }

        void awaitSleepingBeforeNextCheck() throws InterruptedException {
            assertThat(sleepsStarted.poll(10, TimeUnit.SECONDS))
                    .as("watchdog should sleep before next check")
                    .isNotNull();
        }

        void startNextCheck() throws InterruptedException {
            awaitSleepingBeforeNextCheck();
            wakeUps.put(new Object());
        }
    }
}
