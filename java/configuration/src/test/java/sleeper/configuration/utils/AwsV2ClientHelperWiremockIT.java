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
package sleeper.configuration.utils;

import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import com.github.tomakehurst.wiremock.junit5.WireMockTest;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.util.concurrent.CompletionException;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.stubFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.verify;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static sleeper.configuration.utils.AwsV2ClientHelper.DEFAULT_MAX_ATTEMPTS;
import static sleeper.configuration.utils.AwsV2ClientHelper.DYNAMODB_MAX_ATTEMPTS;
import static sleeper.configuration.utils.AwsV2ClientHelper.buildAwsV2Client;
import static sleeper.local.aws.test.WiremockAwsV2ClientHelper.wiremockAwsV2ClientBuilder;

@WireMockTest
public class AwsV2ClientHelperWiremockIT {

    @Test
    void shouldRetryDynamoDBCallUpToLegacyMaximumAttempts(WireMockRuntimeInfo runtimeInfo) {
        // Given
        stubDynamoDBInternalServerError();

        // When / Then
        try (DynamoDbClient client = buildAwsV2Client(wiremockAwsV2ClientBuilder(runtimeInfo, DynamoDbClient.builder()))) {
            assertThatThrownBy(() -> client.describeTable(request -> request.tableName("test-table")))
                    .isInstanceOfSatisfying(DynamoDbException.class,
                            e -> assertThat(e.statusCode()).isEqualTo(500));
        }
        verify(DYNAMODB_MAX_ATTEMPTS, anyRequestedFor(anyUrl()));
    }

    @Test
    void shouldRetryAsyncDynamoDBCallUpToLegacyMaximumAttempts(WireMockRuntimeInfo runtimeInfo) {
        // Given
        stubDynamoDBInternalServerError();

        // When / Then
        try (DynamoDbAsyncClient client = buildAwsV2Client(wiremockAwsV2ClientBuilder(runtimeInfo, DynamoDbAsyncClient.builder()))) {
            assertThatThrownBy(() -> client.describeTable(request -> request.tableName("test-table")).join())
                    .isInstanceOf(CompletionException.class)
                    .cause().isInstanceOfSatisfying(DynamoDbException.class,
                            e -> assertThat(e.statusCode()).isEqualTo(500));
        }
        verify(DYNAMODB_MAX_ATTEMPTS, anyRequestedFor(anyUrl()));
    }

    @Test
    void shouldRetryOtherCallUpToLegacyMaximumAttempts(WireMockRuntimeInfo runtimeInfo) {
        // Given
        stubS3InternalError();

        // When / Then
        try (S3Client client = buildAwsV2Client(wiremockAwsV2ClientBuilder(runtimeInfo, S3Client.builder().forcePathStyle(true)))) {
            assertThatThrownBy(() -> client.listObjectsV2(request -> request.bucket("test-bucket")))
                    .isInstanceOfSatisfying(S3Exception.class,
                            e -> assertThat(e.statusCode()).isEqualTo(500));
        }
        verify(DEFAULT_MAX_ATTEMPTS, anyRequestedFor(anyUrl()));
    }

    @Test
    void shouldKeepRetryStrategySetOnBuilder(WireMockRuntimeInfo runtimeInfo) {
        // Given
        stubS3InternalError();

        // When / Then
        try (S3Client client = buildAwsV2Client(wiremockAwsV2ClientBuilder(runtimeInfo, S3Client.builder().forcePathStyle(true)
                .overrideConfiguration(config -> config.retryStrategy(AwsRetryStrategy.doNotRetry()))))) {
            assertThatThrownBy(() -> client.listObjectsV2(request -> request.bucket("test-bucket")))
                    .isInstanceOf(S3Exception.class);
        }
        verify(1, anyRequestedFor(anyUrl()));
    }

    private static void stubDynamoDBInternalServerError() {
        stubFor(post("/").withHeader("X-Amz-Target", equalTo("DynamoDB_20120810.DescribeTable"))
                .willReturn(aResponse().withStatus(500)
                        .withHeader("Content-Type", "application/x-amz-json-1.0")
                        .withBody("""
                                {"__type": "com.amazonaws.dynamodb.v20120810#InternalServerError", "message": "Internal server error"}
                                """)));
    }

    private static void stubS3InternalError() {
        stubFor(get(urlPathEqualTo("/test-bucket"))
                .willReturn(aResponse().withStatus(500)
                        .withHeader("Content-Type", "application/xml")
                        .withBody("<Error><Code>InternalError</Code><Message>Internal error</Message></Error>")));
    }
}
