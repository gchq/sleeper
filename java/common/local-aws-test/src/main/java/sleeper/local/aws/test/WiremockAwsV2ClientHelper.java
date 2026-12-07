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
package sleeper.local.aws.test;

import com.github.tomakehurst.wiremock.junit5.WireMockRuntimeInfo;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.api.BackoffStrategy;

import java.net.URI;

/**
 * A test helper to point AWS SDK clients to run against WireMock.
 */
public class WiremockAwsV2ClientHelper {

    public static final String WIREMOCK_ACCESS_KEY = "wiremock-access-key";
    public static final String WIREMOCK_SECRET_KEY = "wiremock-secret-key";

    private WiremockAwsV2ClientHelper() {
    }

    /**
     * Creates AWS SDK v2 client to run against WireMock.
     *
     * @param  <B>         the builder type
     * @param  <T>         the client type
     * @param  runtimeInfo the WireMock runtime info
     * @param  builder     the builder for the client
     * @return             the client
     */
    public static <B extends software.amazon.awssdk.awscore.client.builder.AwsClientBuilder<B, T>, T> T wiremockAwsV2Client(WireMockRuntimeInfo runtimeInfo, B builder) {
        return wiremockAwsV2ClientBuilder(runtimeInfo, builder).build();
    }

    /**
     * Creates AWS SDK v2 client to run against WireMock with a certain number of retry attempts.
     *
     * @param  <B>         the builder type
     * @param  <T>         the client type
     * @param  attempts    the number of attempts for the retry strategy
     * @param  runtimeInfo the WireMock runtime info
     * @param  builder     the builder for the client
     * @return             the client
     */
    public static <B extends software.amazon.awssdk.awscore.client.builder.AwsClientBuilder<B, T>, T> T wiremockAwsV2ClientWithRetryAttempts(int attempts, WireMockRuntimeInfo runtimeInfo, B builder) {
        return wiremockAwsV2ClientBuilder(runtimeInfo, builder)
                .overrideConfiguration(config -> config
                        .retryStrategy(retry -> retry
                                .maxAttempts(attempts)
                                .backoffStrategy(BackoffStrategy.retryImmediately())
                                .throttlingBackoffStrategy(BackoffStrategy.retryImmediately())))
                .build();
    }

    /**
     * Configures an AWS SDK v2 client builder to run against WireMock.
     *
     * @param  <B>         the builder type
     * @param  <T>         the client type
     * @param  runtimeInfo the WireMock runtime info
     * @param  builder     the builder
     * @return             the builder
     */
    public static <B extends software.amazon.awssdk.awscore.client.builder.AwsClientBuilder<B, T>, T> B wiremockAwsV2ClientBuilder(WireMockRuntimeInfo runtimeInfo, B builder) {
        return builder
                .endpointOverride(URI.create(runtimeInfo.getHttpBaseUrl()))
                .region(Region.AWS_GLOBAL)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(WIREMOCK_ACCESS_KEY, WIREMOCK_SECRET_KEY)));
    }
}
