Nightly system tests
====================

These are the scripts and crontab we use to run the nightly acceptance test suite. This uploads the output to an S3
bucket, including an HTML site with Maven Failsafe reports on the tests that were run. This will deploy fresh instances,
and tear them down afterwards.

### Setup

Setup of nightly system test automation is included in `sleeper environment deploy`. See
[Sleeper environment tool](../../../docs/deployment/environment-tool.md) for details. Here's a command to deploy
a VPC and build EC2 with a cron job enabled to run the nightly test suite:

```bash
# Set nightlyTestDeployId to your own 2-character value
sleeper environment deploy <environment-id> -c nightlyTestsEnabled=true -c nightlyTestDeployId=my
```

This will deploy an `r6i.2xlarge` EC2 by default, which has enough memory to run all the test suites in parallel.

You can also run the test suite from a `sleeper builder` container, preferably from inside AWS. You can bring the CLI up
to date and check out the Git repository like this:

```bash
sleeper cli upgrade
sleeper builder
git clone https://github.com/gchq/sleeper.git
cd sleeper
```

When running the performance build, which runs every test suite in parallel, it is recommended to have at least 350GiB
volume size on the running EC2 with an instance type that has at least 4vCPU's and 64GiB Memory, e.g. `r6i.2xlarge`.
With 32GiB we have seen test suites killed due to running out of memory.

### Configuration

You can configure the nightly tests inside the builder. Note that any files you put in the builder under the
directory `/sleeper-builder` will be persisted between invocations of `sleeper builder`. Copy the configuration template
out of the Sleeper Git repository so that it will not be overwritten when updating the repository, and edit it to
configure the tests:

```bash
cp /sleeper-builder/sleeper/scripts/test/nightly/nightlyTestSettings.json /sleeper-builder
vim nightlyTestSettings.json
```

You'll need to set a deployment ID, a VPC, subnets, a results S3 bucket and a path to your fork in GitHub. The
deployment ID is at most 2 characters, to avoid S3 naming conflicts between your deployment and any others.

#### Automatic merge to main

There are settings for automatically merging into the main branch under "mergeToMainOnTestType". This must be set to
true or false for any test type you will use. If it's set to true, the settings under "gitHubApp" will be used to
authenticate with GitHub and merge the develop branch into main. If you don't need to merge into main, you can leave the
"gitHubApp" entry as it is, or delete it if you prefer.

### Running tests

There's an [example crontab](crontab.example) you can edit and use to regularly run nightly system tests.

You'll need to choose a test type to run. This can be either "performance" or "functional". This will use the
acceptance tests as described in the
[system tests documentation](../../../docs/development/system-tests.md#acceptance-tests). The test type will decide which test
suites to run. Please see that document for details of the test suites.

The functional test type will run the nightly functional test suite. The performance test type will run the nightly
performance test suite. There's currently no test type that uses the quick test suite.

Both test types may also run the nightly functional test suite again, against an alternative state store implementation.

To run the tests as they would be run by the cron job, use this command from the host machine:

```bash
sleeper builder ./sleeper/scripts/test/nightly/updateAndRunTests.sh /sleeper-builder/nightlyTestSettings.json <test-type> &> /tmp/sleeperTests.log
```

Running the nightly system tests should take around 2.5 hours.

Due to the time taken to run all the system tests for either a functional or performance run, multiple test suites
now run in parallel. This is achieved by copying the Sleeper folders into a
temporary folder per batch (quick, slow1-n, expensive1-n). The nightly run script then runs each of these in parallel
with a short 60 seconds delay between each one starting up. Once all have completed it then uploads the results to S3.

### Output

You can check the output in `/tmp/sleeperTests.log`, but once each suite starts it will only update once the suite
finishes. The output of the tests will be in a tmp folder in the Docker container, and will later be uploaded to S3. You
can connect to the Docker container to view the output as it's happening:

```bash
docker images # Find the image ID of the sleeper-builder image with the 'current' tag
docker ps # Find the container ID running the updateAndRunTests command with that image
docker exec -it <container ID> bash
cd /tmp/sleeper/performanceTests
ls # Find the directory named by the start time of the test suite
less -R <directory>/performance.log # Once this opens, use shift+F to follow the output of the test
```

#### Results in S3

Once the tests have finished, you can get the output and performance figures from the S3 bucket.

You can find a summary of which test suites passed or failed at this S3 key:

```
<results-bucket>/summary.txt
```

You can find Maven output and logs in a folder for the test like `<results-bucket>/<date>`.

You can find an Allure report covering all the test suites in that folder, at `<results-bucket>/<date>/index.html`.
Download this and open it in a browser. It shows each test as a tree of the steps it took, and the history of each test
across nightly runs. That history is held in `<results-bucket>/history.jsonl`, and is updated with each run.
Each test suite also has its own Allure report in its folder, e.g. `<results-bucket>/<date>/quick/index.html`, without
the history.

The performance reports can be found here:

```
<results-bucket>/<date>/performance/CompactionPerformanceIT.shouldMeetCompactionPerformanceStandards.report.log
<results-bucket>/<date>/performance/IngestPerformanceIT.shouldMeetIngestPerformanceStandardsAcrossManyPartitions.report.log
```

You can use these results to update the performance table
in [the documentation](../../../docs/development/system-tests.md#performance-benchmarks)
