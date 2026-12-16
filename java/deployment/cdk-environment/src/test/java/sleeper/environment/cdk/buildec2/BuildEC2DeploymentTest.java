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
package sleeper.environment.cdk.buildec2;

import org.junit.jupiter.api.Test;
import software.amazon.awscdk.App;
import software.amazon.awscdk.AppProps;
import software.amazon.awscdk.Environment;
import software.amazon.awscdk.Stack;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.assertions.Template;
import software.amazon.awscdk.services.ec2.Vpc;

import sleeper.environment.cdk.config.StringValue;
import sleeper.environment.cdk.nightlytests.NightlyTestDeployment;

import java.util.Map;

import static sleeper.environment.cdk.buildec2.BuildEC2Parameters.INSTANCE_TYPE;
import static sleeper.environment.cdk.config.AppParameters.INSTANCE_ID;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_DEPLOY_ID;
import static sleeper.environment.cdk.config.AppParameters.NIGHTLY_TEST_RUN_ENABLED;

class BuildEC2DeploymentTest {

    @Test
    void shouldDeployDefaultInstanceType() {
        Template template = createTemplate(INSTANCE_ID.value("test-env"));

        template.hasResourceProperties("AWS::EC2::Instance", Map.of("InstanceType", "t3.2xlarge"));
    }

    @Test
    void shouldDeployLargerDefaultInstanceTypeWhenNightlyTestsEnabled() {
        Template template = createTemplate(
                INSTANCE_ID.value("test-env"),
                NIGHTLY_TEST_RUN_ENABLED.value(true),
                NIGHTLY_TEST_DEPLOY_ID.value("mt"));

        template.hasResourceProperties("AWS::EC2::Instance", Map.of("InstanceType", "r6i.2xlarge"));
    }

    @Test
    void shouldDeploySpecifiedInstanceType() {
        Template template = createTemplate(
                INSTANCE_ID.value("test-env"),
                INSTANCE_TYPE.value("m6i.4xlarge"));

        template.hasResourceProperties("AWS::EC2::Instance", Map.of("InstanceType", "m6i.4xlarge"));
    }

    @Test
    void shouldDeploySpecifiedInstanceTypeWhenNightlyTestsEnabled() {
        Template template = createTemplate(
                INSTANCE_ID.value("test-env"),
                INSTANCE_TYPE.value("m6i.4xlarge"),
                NIGHTLY_TEST_RUN_ENABLED.value(true),
                NIGHTLY_TEST_DEPLOY_ID.value("mt"));

        template.hasResourceProperties("AWS::EC2::Instance", Map.of("InstanceType", "m6i.4xlarge"));
    }

    private Template createTemplate(StringValue... context) {
        App app = new App(AppProps.builder()
                .context(StringValue.mapOf(context))
                .analyticsReporting(false)
                .build());
        Stack stack = new Stack(app, "TestStack", StackProps.builder()
                .env(Environment.builder().account("123456789012").region("eu-west-2").build())
                .build());
        Vpc vpc = Vpc.Builder.create(stack, "Vpc").build();
        new BuildEC2Deployment(stack, vpc, new NightlyTestDeployment(stack));
        return Template.fromStack(stack);
    }
}
