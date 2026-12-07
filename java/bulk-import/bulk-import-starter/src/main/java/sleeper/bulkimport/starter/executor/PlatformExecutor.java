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
package sleeper.bulkimport.starter.executor;

import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emrserverless.EmrServerlessClient;
import software.amazon.awssdk.services.sfn.SfnClient;
import software.amazon.awssdk.services.sqs.SqsClient;

import sleeper.bulkimport.core.configuration.BulkImportPlatform;
import sleeper.bulkimport.starter.executor.persistent.PersistentEmrPlatformExecutor;
import sleeper.bulkimport.starter.executor.persistent.ReturnBulkImportJobToQueue;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TablePropertiesProvider;

import static sleeper.configuration.utils.AwsV2ClientHelper.buildAwsV2Client;

public interface PlatformExecutor {
    String PLATFORM_ENV_VARIABLE = "BULK_IMPORT_PLATFORM";

    void runJobOnPlatform(BulkImportArguments arguments);

    static PlatformExecutor fromEnvironment(
            InstanceProperties instanceProperties, TablePropertiesProvider tablePropertiesProvider) {
        BulkImportPlatform platform = BulkImportPlatform.fromString(System.getenv(PLATFORM_ENV_VARIABLE));
        switch (platform) {
            case NonPersistentEMR:
                return new EmrPlatformExecutor(
                        BulkImportStarterRetryStrategy.overrideAndBuildAwsClient(EmrClient.builder()),
                        instanceProperties, tablePropertiesProvider);
            case EKS:
                return new StateMachinePlatformExecutor(
                        BulkImportStarterRetryStrategy.overrideAndBuildAwsClient(SfnClient.builder()),
                        instanceProperties);
            case PersistentEMR:
                return new PersistentEmrPlatformExecutor(
                        BulkImportStarterRetryStrategy.overrideAndBuildAwsClient(EmrClient.builder()),
                        ReturnBulkImportJobToQueue.forFullPersistentEmrCluster(instanceProperties,
                                buildAwsV2Client(SqsClient.builder())),
                        instanceProperties, tablePropertiesProvider);
            case EMRServerless:
                return new EmrServerlessPlatformExecutor(
                        BulkImportStarterRetryStrategy.overrideAndBuildAwsClient(EmrServerlessClient.builder()),
                        instanceProperties, tablePropertiesProvider);
            default:
                throw new IllegalArgumentException("Invalid platform: " + platform);
        }
    }
}
