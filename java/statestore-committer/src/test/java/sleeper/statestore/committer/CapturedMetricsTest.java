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

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.metrics.CoreMetric;
import software.amazon.awssdk.metrics.MetricCollector;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

public class CapturedMetricsTest {

    CapturedMetrics metrics = new CapturedMetrics();

    @Test
    void shouldDescribeCallWithOneAttempt() {
        // Given
        MetricCollector apiCall = MetricCollector.create("ApiCall");
        apiCall.reportMetric(CoreMetric.API_CALL_DURATION, Duration.ofMillis(20012));
        apiCall.reportMetric(CoreMetric.RETRY_COUNT, 0);
        MetricCollector attempt = apiCall.createChild("ApiCallAttempt");
        attempt.reportMetric(CoreMetric.BACKOFF_DELAY_DURATION, Duration.ZERO);
        attempt.reportMetric(CoreMetric.SERVICE_CALL_DURATION, Duration.ofMillis(20005));

        // When
        metrics.publish(apiCall.collect());

        // Then
        assertThat(metrics).hasToString("took 20.012s, 0 retries, attempts: [backoff 0s, service call 20.005s]");
    }

    @Test
    void shouldDescribeCallWithRetries() {
        // Given
        MetricCollector apiCall = MetricCollector.create("ApiCall");
        apiCall.reportMetric(CoreMetric.API_CALL_DURATION, Duration.ofMillis(1500));
        apiCall.reportMetric(CoreMetric.RETRY_COUNT, 1);
        MetricCollector attempt1 = apiCall.createChild("ApiCallAttempt");
        attempt1.reportMetric(CoreMetric.BACKOFF_DELAY_DURATION, Duration.ZERO);
        attempt1.reportMetric(CoreMetric.SERVICE_CALL_DURATION, Duration.ofMillis(1000));
        MetricCollector attempt2 = apiCall.createChild("ApiCallAttempt");
        attempt2.reportMetric(CoreMetric.BACKOFF_DELAY_DURATION, Duration.ofMillis(100));
        attempt2.reportMetric(CoreMetric.SERVICE_CALL_DURATION, Duration.ofMillis(300));

        // When
        metrics.publish(apiCall.collect());

        // Then
        assertThat(metrics).hasToString("took 1.5s, 1 retries, attempts: " +
                "[backoff 0s, service call 1s], " +
                "[backoff 0.1s, service call 0.3s]");
    }

    @Test
    void shouldDescribeAttemptWithNoServiceCallDuration() {
        // Given
        MetricCollector apiCall = MetricCollector.create("ApiCall");
        apiCall.reportMetric(CoreMetric.API_CALL_DURATION, Duration.ofMillis(50));
        apiCall.reportMetric(CoreMetric.RETRY_COUNT, 0);
        MetricCollector attempt = apiCall.createChild("ApiCallAttempt");
        attempt.reportMetric(CoreMetric.BACKOFF_DELAY_DURATION, Duration.ZERO);

        // When
        metrics.publish(apiCall.collect());

        // Then
        assertThat(metrics).hasToString("took 0.05s, 0 retries, attempts: [backoff 0s]");
    }

    @Test
    void shouldDescribeNoMetricsCaptured() {
        assertThat(metrics).hasToString("no metrics captured");
    }
}
