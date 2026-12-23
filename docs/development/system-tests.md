System tests
============

The following notes describe how to use the system tests that work with a deployed instance of the system.

In order to run any system tests you need an environment suitable for deploying Sleeper. To avoid latency and
unnecessary data transfer, system tests should be run from inside AWS, usually in an EC2 instance. See
[deployment environment setup](../deployment/environment-setup.md) for how to create a suitable environment.

These tests are designed to run in an EC2 deployed with the [Sleeper environment tool](../deployment/environment-tool.md),
in a `sleeper builder` Docker container run with the [Sleeper Docker tools](../deployment/docker-tools.md).

## Manual testing

There's a script to create an instance quickly for manual testing purposes, which generates random test data for
you to work with. This deployAll test deploys most of the stacks. Note that this instance can't be reused by the
automated acceptance test suite. To run it, use the following command:

```bash
./scripts/test/deployAll/buildDeployTest.sh <instance-id> <vpc-id> <subnet-id>
```

This will generate everything for you including:

* An S3 Bucket containing all the necessary jars
* ECR repositories for ingest, compaction and system test images
* The Sleeper properties file
* Random test data in the `system-test` table.

Once generated, it deploys Sleeper using CDK.

This test has its configuration next to the deploy script in `scripts/test/deployAll`: an instance properties file
called `system-test-instance.properties` and a `system-test` table (`table.properties` and `schema.json`). By default
these are deployed as-is, and are created from the `.template` files in that directory on first run.
To use your own configuration instead, pass `--properties-file` for a different instance
properties file, or `--config-dir` for a full configuration directory including your own tables.

There's an optional stacks property which determines which components will be deployed - you may want to customise this
to experiment with different stacks.

There are also properties specific to system tests, which can also be changed in `system-test-instance.properties`.
These can be used to configure how much test data will be generated, and how much that data can vary.

All resources are tagged with the tags in the `tags.properties` file next to the `system-test-instance.properties`
(created from `tags.properties.template` on first run).

You can get a report of your instance by running:

```bash
./scripts/test/systemTestStatusReport.sh
```

Finally, when you are ready to tear down the instance, run:

```bash
./scripts/test/tearDown.sh
```

This will check the `scripts/generated` folder for the instance to tear down. That gets created during deployment, or
with `scripts/utility/downloadConfig.sh`. Alternatively, you can skip reading the generated folder by giving an instance
ID:

```bash
./scripts/test/tearDown.sh <instance-id>
```

This will remove your deployment, including any ECR repos, S3 buckets and local files that have been generated.

## Acceptance tests

We use an acceptance test suite to judge releasability of the system. These tell us whether the system can perform its
functions in a deployed environment, and help us understand whether changes to the code have increased or decreased the
performance. The tests sit in the Maven module `system-test/system-test-suite`. There are scripts to run these tests
under `scripts/test/maven`. We run this test suite nightly.

These tests run in JUnit, and use the class `SleeperDsl` as the entry point. That class defines the domain specific
language (DSL) for working with a deployed instance of Sleeper in JUnit. Please review the comment at the top of that
class, and look at the tests in that module for examples.

This test module contains several JUnit test suites:
- QuickSystemTestSuite (the default)
- SlowSystemTestSuite1-n
- ExpensiveSystemTestSuite1-n

The nightly test runs have been broken down into a number of test suites that each run in parallel.
This is to speed up the time it takes for the nightly system tests to complete. Each suite (Quick, Slow1-n, Expensive1-n)
begins by creating a copy of the Sleeper project and then running specific system tests inside that copy. Results are then
collated once all suites have finished, then uploaded to an s3 bucket. The suite's Sleeper instances are isolated from one
another so that they can run in parallel.

For more information about the nightly system tests see [here](../../scripts/test/nightly/README.md).

Tests that are tagged as Slow(1-n) or Expensive(1-n) will not be included in the quick suite. The quick suite is intended
to run in around 40 minutes. The nightly functional run includes tests tagged as Slow, and will take a bit longer. The
nightly performance run includes all tests, including ones tagged as Expensive. The performance tests work with a
larger bulk of data. They take time to run and can be costly to run frequently.
When adding a new Slow or Expensive System test add either the Slow1-n or Expensive1-n tag.

### Current Slow and Expensive test suites
The current system tests running in each suite can be seen in [system-test-suites](system-test-suites.md).

When adding new slow or expensive system tests, run `scripts/dev/generateDocumentation.sh` to ensure documentation is updated.

### Running tests

This command will build the system and run the default, quick system test suite:

```bash
./scripts/test/maven/buildDeployTest.sh <short-id> <vpc> <subnets>
```

The short ID will be used to generate the instance IDs of Sleeper instances deployed for the tests. The quick test suite
will run on one Sleeper instance, but other test suites will deploy more. A separate system test CDK stack will also
be deployed with `SystemTestInfrastructureCdkApp`, for resources shared between tests. The system test stack will use
the short ID as its stack name.

You can avoid rebuilding the whole system by using `deployTest.sh` instead of `buildDeployTest.sh`. This is useful if
you've only changed test code and just want to re-run tests against the same instance.

There's also `performanceTest.sh` which acts like `deployTest.sh` but takes an argument for which tests you want to run,
and it enables resources required for performance tests. These have no additional cost but do take some time to deploy.

You can run specific tests like this:

```bash
./scripts/build/build.sh # This is not necessary if you used buildDeployTest.sh or have already built the system
./scripts/test/maven/performanceTest.sh <short-id> <vpc> <subnets> CompactionPerformanceST,IngestPerformanceST
```

You can pass a single test class, a list of tests as above, or you can pass the name of a test suite as listed in the
previous section.

Note that some system tests are designed to run on at least 3 subnets in different availability zones. There is no
guarantee that these tests will pass if you use fewer subnets than this, as there might not be enough capacity in
the availaiblity zones you have provided.

### Reusing resources

After the tests, the instances will remain deployed. If you run again with the same short ID, the same instances will
be used. Usually they will not be redeployed, but if configuration has changed which requires it, they will be updated
automatically. If you've rebuilt the system, this will not automatically cause redeployment.

You can force redeployment by setting the Maven property `sleeper.system.test.force.redeploy` to redeploy the system
test stack, and `sleeper.system.test.instances.force.redeploy` to redeploy Sleeper instances used in the tests you run.
You can add Maven arguments to a system test script like this:

```bash
./scripts/test/maven/buildDeployTest.sh <short-id> <vpc> <subnets> \
  -Dsleeper.system.test.force.redeploy=true \
  -Dsleeper.system.test.instances.force.redeploy=true
```

### Tear down

You can tear down all resources associated with a short ID like this:

```bash
./scripts/test/maven/tearDown.sh <short-id> <instance-ids>
```

This requires you to know which instance IDs are deployed. These will be in the form `<short-id>-<short-instance-name>`.
The easiest way to find these is by checking the CloudFormation stacks in the AWS console. An instance uses its instance
ID as the stack name.

You can also find the different short instance names used in the SystemTestInstance class. When a test runs, it deploys
an instance with the associated instance ID if one does not exist.

### Performance tests

Performance tests use an ECS cluster to generate data, which we call the system test cluster. This is deployed in the
system test CDK stack with `SystemTestInfrastructureCdkApp`. This is a CloudFormation stack with the short ID as its
name. For non-performance tests, the system test stack is still deployed, but the system test cluster is not.

When you use `performanceTest.sh` this will enable the system test cluster. Note that this does not come with any
additional costs, as data generation is done in AWS Fargate in tasks started for the specific test. You can also enable
the system test cluster by adding a Maven argument to one of the other scripts like
`-Dsleeper.system.test.cluster.enabled=true`.

If you enable the system test cluster when you previously deployed with the same short ID without the cluster, this
will also redeploy all Sleeper instances that you test against, to give the system test cluster access to them.

### Output

You'll get a lot of output and logs from Maven. Performance tests will also output reports of jobs and tasks that were
run, and statistics about their performance. Other tests may also output similar reports if they fail.

By default you'll get results on the command line, but there might be too much output to find what you're interested in.
You can redirect the output to a file to make it a bit easier to navigate.

The scripts also create an output directory for each run, where the tests will write reports in separate files. These
are under `scripts/test/maven/output`, named by the start time, with a `latest` link to the latest run folder.

Here are some examples:

```bash
# Redirect output to a file
./scripts/test/maven/buildDeployTest.sh <short-id> <vpc> <subnets> &> test.log &
less -R test.log # The -R option presents colours correctly. When it opens, use shift+F to follow output as it's written to the file.

# Read a report from the output directory
./scripts/test/maven/performanceTest.sh <short-id> <vpc> <subnets> IngestPerformanceST
less scripts/test/maven/output/latest/IngestPerformanceST.shouldMeetIngestPerformanceStandardsAcrossManyPartitions.report.log
```

The output includes Allure HTML test reports, with a history of each test across your local runs. You can also generate
an Allure report from any tests that use the DSL. For example, you could run a local test that uses the DSL,
e.g. CompactionTest, and then generate a report by pointing this script to the Maven target directory:

```bash
./scripts/test/maven/generateReport.sh ./scripts/generated/report ./java/system-test/system-test-dsl/target/allure-results
```

### Nightly test scripts

We run the acceptance test suite nightly. The scripts and crontab we use for this are available
in `scripts/test/nightly`. See the documentation for this [here](../../scripts/test/nightly/README.md).

This uploads the output to an S3 bucket, including an HTML site with Maven Failsafe reports
on which tests were run, including information about failures. This will deploy fresh instances, and tear them down
afterwards.

You can use the results from these tests to update the performance results table below.

## Performance benchmarks

These figures are the average values from the system tests described above. Note that these averages are only based on
a small number of tests and are therefore not definitive results. There is also significant variability in AWS which
means that it is hard to produce reproducible figures. In future work we hope to improve the tests so that they produce
more accurate results. Nevertheless, these tests have caught several significant performance regressions that would
otherwise not have been noticed.

All figures are in rows per second, measured by start and finish time in a single process that either executes or
directs the operation. For standard ingest and compaction this is an ECS task. For bulk import this is a Spark driver.

These figures can be found by looking in the S3 bucket for the nightly dev tests. The summary.txt will tell you when the
performance tests last ran. They are part of the expensive suites and run three times a week. To find which expensive
suite to look into for the each test's results please check [system-test-suites](system-test-suites.md). The performance
results for each test will be at {NIGHTLY_TEST_BUCKET}/{DATE_OF_TEST}/{SUITE_NAME}/{TEST_NAME}.log.

| Version number | Test date  | Java compaction | DataFusion compaction | Standard ingest | EMR bulk import | EKS bulk import |
|----------------|------------|-----------------|-----------------------|-----------------|-----------------|-----------------|
| 0.11.0         | 13/06/2022 | 366,000         |                       | 160,000         |                 |                 |
| 0.12.0         | 18/10/2022 | 378,000         |                       | 146,600         |                 |                 |
| 0.13.0         | 06/01/2023 | 326,000         |                       | 144,000         |                 |                 |
| 0.14.0         | 20/01/2023 | 349,000         |                       | 153,000         |                 |                 |
| 0.15.0         | 30/03/2023 | 336,000         |                       | 136,000         |                 |                 |
| 0.16.0         | 28/04/2023 | 325,000         |                       | 137,000         |                 |                 |
| 0.17.0         | 09/06/2023 | 308,000         |                       | 163,000         |                 |                 |
| 0.18.0         | 09/08/2023 | 326,000         |                       | 147,000         |                 |                 |
| 0.19.0         | 19/09/2023 | 326,700         |                       | 143,500         |                 |                 |
| 0.20.0         | 20/11/2023 | 318,902         |                       | 137,402         |                 |                 |
| 0.21.0         | 08/02/2024 | 330,460         |                       | 145,683         |                 |                 |
| 0.22.0         | 22/03/2024 | 350,177         |                       | 155,302         |                 |                 |
| 0.23.0         | 22/05/2024 | 273,585         |                       | 154,574         |                 |                 |
| 0.24.0         | 17/07/2024 | 242,175         |                       | 151,578         |                 |                 |
| 0.25.0         | 18/09/2024 | 257,317         |                       | 144,229         |                 |                 |
| 0.26.0         | 11/11/2024 | 311,350         |                       | 160,701         |                 |                 |
| 0.27.0         | 12/12/2024 | 248,531         | 1,304,938             | 163,032         |                 |                 |
| 0.28.0         | 31/01/2025 | 257,867         | 1,315,716             | 156,950         | 4,922,522       |                 |
| 0.29.0         | 12/03/2025 | 266,045         | 1,387,072             | 167,182         | 4,365,265       |                 |
| 0.30.0         | 09/04/2025 | 237,290         | 1,459,119             | 171,448         | 4,291,455       |                 |
| 0.30.1         | 25/04/2025 | 269,465         | 1,456,506             | 152,884         | 4,507,847       |                 |
| 0.31.0         | 23/06/2025 | 267,729         | 1,477,693             | 181,081         | 4,408,286       |                 |
| 0.31.1         | 30/06/2025 | 279,570         | 1,505,024             | 162,736         | 4,365,772       |                 |
| 0.32.0         | 28/07/2025 | 290,473         | 3,119,642             | 170,735         | 4,277,371       |                 |
| 0.33.0         | 24/09/2025 | 279,038         | 3,879,695             | 175,805         | 4,384,010       |                 |
| 0.34.0         | 01/12/2025 | 296,435         | 3,957,087             | 187,877         | 3,411,815       |                 |
| 0.34.1         | 09/12/2025 | 266,216         | 3,908,600             | 208,115         | 3,413,008       |                 |
| 0.35.0         | 09/02/2026 | 250,432         | 4,187,338             | 194,904         | 3,449,223       |                 |
| 0.35.1         | 27/02/2026 | 261,300         | 3,733,464             | 178,526         | 3,538,171       |                 |
| 0.35.2         | 23/03/2026 | 238,817         | 3,751,770             | 184,576         | 3,567,103       |                 |
| 0.35.3         | 06/05/2026 | 224,064         | 3,874,728             | 186,955         | 3,500,007       |                 |
| 0.36.0         | 14/06/2026 | 188,225         | 3,475,731             | 175,062         |                 | 4,581,912       |
| 0.36.1         | 22/06/2026 | 211,266         | 3,504,890             | 160,144         |                 | 4,272,644       |
| 0.37.0         | 03/07/2026 | 207,597         | 3,477,588             | 168,637         |                 | 4,102,182       |
| 0.37.1         | 10/07/2026 | 206,910         | 3,574,328             | 173,570         |                 | 4,745,570       |
| 0.37.2         | 24/07/2026 | 206,298         | 3,658,843             | 151,470         |                 | 4,680,633       |
| 0.37.3         | 27/07/2026 | 201,576         | 3,632,578             | 154,669         |                 | 4,861,571       |
| 0.37.4         | 26/08/2026 | 201,375         | 3,659,122             | 167,816         |                 | 4,664,790       |
| 0.37.5         | 07/09/2026 | 202,827         | 3,698,386             | 158,508         |                 | 9,217,982       |
| 0.38.0         | 01/10/2026 | 177,804         | 3,756,396             | 176,789         |                 | 8,787,217       |
| 0.38.1         | 11/10/2026 | 206,509         | 3,723,919             | 156,398         |                 | 9,332,289       |
| 0.38.2         | 10/11/2026 | 179,487         | 3,701,070             | 187,611         |                 | 12,898,459      |
| 0.39.0         | 23/11/2026 | 194,583         | 3,759,877             | 182,740         |                 | 12,924,618      |
| 0.39.1         | 10/12/2026 | 196,523         | 3,987,536             | 184,483         |                 | 12,557,414      |
| 0.40.0         | 17/12/2026 | 194,020         | 3,988,130             | 183,107         |                 | 12,640,255      |
