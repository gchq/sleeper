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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.client.builder.SdkClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.api.BackoffStrategy;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.dynamodb.DynamoDbBaseClientBuilder;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3BaseClientBuilder;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;

import java.net.URI;
import java.time.Duration;

/**
 * Applies default configuration to AWS SDK v2 clients.
 */
public class AwsV2ClientHelper {
    private static final String AWS_ENDPOINT_ENV_VAR = "AWS_ENDPOINT_URL"; //As per ticket 8333, this can now only be used by manually setting up a local AWS environment e.g. with DeployDockerInstance

    // AWS SDK v2.58.0 changed the default retry mode from legacy to standard, which reduced the maximum attempts per
    // call. We keep the standard retry mode, but restore the maximum attempts from legacy mode.
    // See https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
    // Note that the CRT and S3AsyncClient are not affected by this, since the CRT has its own retry behaviour.
    static final int DEFAULT_MAX_ATTEMPTS = 4;
    static final int DYNAMODB_MAX_ATTEMPTS = 9;
    // Match the default behaviour set in DynamoDbRetryPolicy. We duplicate that here because that class is internal
    // to the SDK, and overriding the maximum attempts requires us to recreate the whole retry strategy.
    private static final BackoffStrategy DYNAMODB_BACKOFF = BackoffStrategy.exponentialDelay(
            Duration.ofMillis(25), Duration.ofSeconds(20));

    private AwsV2ClientHelper() {
    }

    /**
     * Builds an AWS SDK v2 client with default configuration.
     *
     * @param  <B>     the builder type
     * @param  <T>     the client type
     * @param  builder the builder
     * @return         the client
     */
    public static <B extends AwsClientBuilder<B, T>, T> T buildAwsV2Client(B builder) {
        configureRetries(builder);
        String endpoint = System.getenv(AWS_ENDPOINT_ENV_VAR);
        if (endpoint != null) {
            if (builder instanceof S3BaseClientBuilder) {
                ((S3BaseClientBuilder<?, ?>) builder).forcePathStyle(true);
            }
            return builder
                    .endpointOverride(URI.create(endpoint))
                    .region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                    .build();
        } else {
            return builder.build();
        }
    }

    /**
     * Builds a Common Run Time based S3AsyncClient with default configuration.
     *
     * @param  builder the builder
     * @return         the client
     */
    public static S3AsyncClient buildAwsV2Client(S3CrtAsyncClientBuilder builder) {
        String endpoint = System.getenv(AWS_ENDPOINT_ENV_VAR);
        if (endpoint != null) {
            return builder
                    .forcePathStyle(true)
                    .endpointOverride(URI.create(endpoint))
                    .region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(
                            AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                    .build();
        } else {
            return builder.build();
        }
    }

    /**
     * Applies the default retry configuration to an AWS SDK v2 client builder. Leaves the builder unchanged if it
     * already has retries configured. Use this instead of {@link #buildAwsV2Client} when the builder sets its own
     * endpoint, region or credentials, as {@link #buildAwsV2Client} may override those.
     *
     * @param  <B>     the builder type
     * @param  builder the builder
     * @return         the builder
     */
    public static <B extends SdkClientBuilder<B, ?>> B configureRetries(B builder) {
        ClientOverrideConfiguration override = builder.overrideConfiguration();
        if (override.retryStrategy().isPresent()
                || override.retryMode().isPresent()
                || override.retryStrategyConfigurator().isPresent()) {
            return builder;
        }
        return builder.overrideConfiguration(override.toBuilder()
                .retryStrategy(retryStrategy(builder))
                .build());
    }

    private static RetryStrategy retryStrategy(SdkClientBuilder<?, ?> builder) {
        if (builder instanceof DynamoDbBaseClientBuilder) {
            return AwsRetryStrategy.standardRetryStrategy().toBuilder()
                    .maxAttempts(DYNAMODB_MAX_ATTEMPTS)
                    .backoffStrategy(DYNAMODB_BACKOFF)
                    .build();
        } else {
            return AwsRetryStrategy.standardRetryStrategy().toBuilder()
                    .maxAttempts(DEFAULT_MAX_ATTEMPTS)
                    .build();
        }
    }

}
