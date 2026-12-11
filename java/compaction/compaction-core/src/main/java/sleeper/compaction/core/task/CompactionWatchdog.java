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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.util.ThreadSleep;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Checks the progress of a running compaction on a background thread. If the compaction is detected as stalled, a
 * handler is called once and the checks stop. The thread running the compaction is not interacted with, as it may be
 * blocked in native code.
 */
public class CompactionWatchdog implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(CompactionWatchdog.class);

    private final String jobId;
    private final Instant jobStartTime;
    private final CompactionProgressMonitor monitor;
    private final CompactionStallDetector detector;
    private final Duration checkPeriod;
    private final Supplier<Instant> timeSupplier;
    private final ThreadSleep threadSleep;
    private final Consumer<CompactionStall> stallHandler;
    private final Thread thread;
    private final AtomicReference<State> state = new AtomicReference<>(State.RUNNING);

    @SuppressWarnings("checkstyle:ParameterNumberCheck")
    public CompactionWatchdog(
            String jobId, Instant jobStartTime, CompactionProgressMonitor monitor, CompactionStallDetector detector,
            Duration checkPeriod, Supplier<Instant> timeSupplier, ThreadSleep threadSleep,
            Consumer<CompactionStall> stallHandler) {
        this.jobId = jobId;
        this.jobStartTime = jobStartTime;
        this.monitor = monitor;
        this.detector = detector;
        this.checkPeriod = checkPeriod;
        this.timeSupplier = timeSupplier;
        this.threadSleep = threadSleep;
        this.stallHandler = stallHandler;
        this.thread = new Thread(this::run, "compaction-watchdog-" + jobId);
        this.thread.setDaemon(true);
    }

    /**
     * Starts checking progress on a background thread.
     */
    public void start() {
        thread.start();
    }

    /**
     * Stops checking progress. When this returns, the stall handler is not running and will never be called, so the
     * caller can safely carry on with the job.
     * <p>
     * The only reason to wait for the background thread is the stall handler, as that puts the job back on the queue.
     * If no stall has been detected, this sets the state to STOPPED and returns without waiting. The handler can then
     * never be called, as the background thread can only call it by moving the state from RUNNING to HANDLING_STALL.
     * The background thread may still be finishing a progress check, but that has no effect on the job.
     * <p>
     * If a stall is being handled, this waits for the handler to finish. It keeps waiting if the calling thread is
     * interrupted, and restores the interrupt flag afterwards. This way the caller always finds out about the stall,
     * rather than going on to commit the job or put it back on the queue a second time.
     */
    @Override
    public void close() {
        if (state.compareAndSet(State.RUNNING, State.STOPPED)) {
            thread.interrupt();
        } else if (state.get() == State.HANDLING_STALL) {
            awaitStallHandler();
        }
    }

    private void awaitStallHandler() {
        boolean interrupted = false;
        while (true) {
            try {
                thread.join();
                break;
            } catch (InterruptedException e) {
                // Throwing InterruptedException clears the interrupt flag, so the next join will block
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void run() {
        while (true) {
            try {
                threadSleep.waitForMillis(checkPeriod.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (state.get() != State.RUNNING) {
                return;
            }
            Optional<CompactionStall> stall = detector.checkForStall(jobId, jobStartTime, monitor.getProgress(), timeSupplier.get());
            if (stall.isEmpty()) {
                continue;
            }
            if (!state.compareAndSet(State.RUNNING, State.HANDLING_STALL)) {
                return;
            }
            LOGGER.error("Compaction job {}: detected stalled compaction: {}", jobId, stall.get().description());
            try {
                stallHandler.accept(stall.get());
            } catch (RuntimeException e) {
                LOGGER.error("Compaction job {}: failed handling stalled compaction", jobId, e);
            }
            return;
        }
    }

    /**
     * The state of the watchdog. Stopping the watchdog and handling a stall are mutually exclusive, so that a stall
     * handler is never interrupted, and a stall is never handled after the watchdog is closed.
     */
    private enum State {
        RUNNING, STOPPED, HANDLING_STALL
    }
}
