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
package sleeper.cdk;

import software.amazon.awscdk.App;
import software.amazon.awscdk.AppProps;
import software.amazon.awscdk.Environment;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.TagProps;
import software.amazon.awscdk.Tags;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.ecr.EcrClient;
import software.amazon.awssdk.services.s3.S3Client;

import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.SleeperInternalCdkApp;

import static sleeper.configuration.utils.AwsV2ClientHelper.buildAwsV2Client;
import static sleeper.core.properties.instance.CommonProperty.EXCLUDED_RESOURCES_FROM_TAGS;
import static sleeper.core.properties.instance.CommonProperty.ID;

/**
 * Deploys an instance of Sleeper, including any configured optional stacks.
 */
public class SleeperCdkApp {

    private SleeperCdkApp() {
    }

    public static void main(String[] args) {
        App app = new App(AppProps.builder()
                .analyticsReporting(false)
                .build());

        try (S3Client s3Client = buildAwsV2Client(S3Client.builder());
                EcrClient ecrClient = buildAwsV2Client(EcrClient.builder());
                DynamoDbClient dynamoClient = buildAwsV2Client(DynamoDbClient.builder())) {
            SleeperInstanceProps props = SleeperInstanceProps.builderFromContext(app, s3Client, ecrClient, dynamoClient)
                    .sleeperCdkApp(SleeperInternalCdkApp.STANDARD)
                    .build();
            InstanceProperties instanceProperties = props.getInstanceProperties();
            String id = instanceProperties.get(ID);

            Environment environment = Environment.builder()
                    .account(System.getenv("CDK_DEFAULT_ACCOUNT"))
                    .region(System.getenv("CDK_DEFAULT_REGION"))
                    .build();
            SleeperInstance.createAsRootStack(app, id,
                    StackProps.builder()
                            .stackName(id)
                            .env(environment)
                            .build(),
                    props);

            Tags tags = Tags.of(app);
            TagProps tagProps = TagProps.builder()
                    .excludeResourceTypes(instanceProperties.getList(EXCLUDED_RESOURCES_FROM_TAGS))
                    .build();
            instanceProperties.getTags().forEach((key, value) -> tags.add(key, value, tagProps));
            app.synth();
        }
    }
}
