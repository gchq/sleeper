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
package sleeper.ingest.taskrunner;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.events.ScheduledEvent;
import software.amazon.awssdk.services.ecs.EcsClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;

import sleeper.common.task.RunIngestTasks;
import sleeper.configuration.properties.S3InstanceProperties;
import sleeper.configuration.properties.S3PropertiesReloader;
import sleeper.core.ContainerConstants;
import sleeper.core.properties.instance.InstanceProperties;

import static sleeper.configuration.utils.AwsV2ClientHelper.buildAwsV2Client;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.CONFIG_BUCKET;

/**
 * A lambda function to run ingest tasks.
 */
@SuppressWarnings("unused")
public class RunIngestTasksLambda {
    private final RunIngestTasks runTasks;

    public RunIngestTasksLambda() {
        SqsClient sqsClient = buildAwsV2Client(SqsClient.builder());
        EcsClient ecsClient = buildAwsV2Client(EcsClient.builder());
        S3Client s3Client = buildAwsV2Client(S3Client.builder());

        String s3Bucket = validateParameter(CONFIG_BUCKET.toEnvironmentVariable());
        InstanceProperties instanceProperties = S3InstanceProperties.loadFromBucket(s3Client, s3Bucket);

        this.runTasks = new RunIngestTasks(sqsClient,
                ecsClient, instanceProperties,
                S3PropertiesReloader.ifConfigured(s3Client, instanceProperties),
                ContainerConstants.INGEST_CONTAINER_NAME);
    }

    public void eventHandler(ScheduledEvent event, Context context) {
        runTasks.run();
    }

    private String validateParameter(String parameterName) {
        String parameter = System.getenv(parameterName);
        if (null == parameter || "".equals(parameter)) {
            throw new IllegalArgumentException("RunTasksLambda can't get parameter " + parameterName);
        }
        return parameter;
    }
}
