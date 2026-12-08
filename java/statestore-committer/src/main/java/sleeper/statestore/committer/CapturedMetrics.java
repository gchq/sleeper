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
package sleeper.statestore.committer;

import software.amazon.awssdk.core.metrics.CoreMetric;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;
import software.amazon.awssdk.metrics.SdkMetric;

import sleeper.core.util.LoggedDuration;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static java.util.stream.Collectors.joining;

/**
 * Captures AWS SDK metrics for a single API call, to describe in a log message.
 */
public class CapturedMetrics implements MetricPublisher {

    private volatile MetricCollection metrics;

    @Override
    public void publish(MetricCollection metricCollection) {
        metrics = metricCollection;
    }

    @Override
    public void close() {
    }

    @Override
    public String toString() {
        MetricCollection captured = metrics;
        if (captured == null) {
            return "no metrics captured";
        }
        List<String> parts = new ArrayList<>();
        firstValue(captured, CoreMetric.API_CALL_DURATION)
                .ifPresent(duration -> parts.add("took " + LoggedDuration.withShortOutput(duration)));
        firstValue(captured, CoreMetric.RETRY_COUNT)
                .ifPresent(retries -> parts.add(retries + " retries"));
        String attempts = captured.childrenWithName("ApiCallAttempt")
                .map(CapturedMetrics::describeAttempt)
                .collect(joining(", "));
        if (!attempts.isEmpty()) {
            parts.add("attempts: " + attempts);
        }
        return String.join(", ", parts);
    }

    private static String describeAttempt(MetricCollection attempt) {
        List<String> parts = new ArrayList<>();
        firstValue(attempt, CoreMetric.BACKOFF_DELAY_DURATION)
                .ifPresent(duration -> parts.add("backoff " + LoggedDuration.withShortOutput(duration)));
        firstValue(attempt, CoreMetric.SERVICE_CALL_DURATION)
                .ifPresent(duration -> parts.add("service call " + LoggedDuration.withShortOutput(duration)));
        return "[" + String.join(", ", parts) + "]";
    }

    private static <T> Optional<T> firstValue(MetricCollection collection, SdkMetric<T> metric) {
        return collection.metricValues(metric).stream().findFirst();
    }

}
