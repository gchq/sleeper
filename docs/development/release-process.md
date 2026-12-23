Release Process
===============

The following steps explain how to prepare and publish a release for Sleeper.

1. Create the following issues in GitHub:
   - Prepare release `<version>`
     - Update [CHANGELOG.md](https://github.com/gchq/sleeper/blob/develop/CHANGELOG.md) with a summary of the issues
       fixed and improvements made in this version.
     - Update the performance figures in the [system tests guide](https://github.com/gchq/sleeper/blob/develop/docs/development/system-tests.md#performance-benchmarks).
     - Base the branch for this on the commit that the performance tests ran against. There should be a cron job
       configured to run the test suite nightly. This setup is documented in the [system tests guide](system-tests.md#nightly-test-scripts).
     - Raise as a pull request to `develop`. Review it, but don't merge it in, as this will be the base for the release
       branch. Mark it with the `on-hold` label once it's reviewed.
     - Ensure the PR is never updated from `develop`, as the release branch will be created on top of it.
     - Never make any code changes on this branch, as the release should have passed the full performance test suite.
       Instead, apply any fixes to develop as usual, and rebase on that after all the tests have re-run.
       If tests run against this PR in GitHub Actions, something has gone wrong.
   - Update roadmap for `<version>`
     - Update the [roadmap](https://github.com/gchq/sleeper/blob/develop/docs/development/roadmap.md) to remove any
       planned features that have been implemented in this release, and give an up to date view of upcoming work.
     - This can be merged into `develop` at any time before or after the release.
   - Release `<version>`
     - Create a branch based on the one used for release preparation, where the latest commit from `develop` is the
       commit that the performance tests ran against.
     - Set the version number using `scripts/dev/updateVersionNumber.sh <version>`.
     - Raise as a pull request to `main`. Review it, and merge it when ready to release.
       Tag the commit on `main` after the merge.
   - Set new snapshot version number `<next-version>-SNAPSHOT`
     - Create a branch based on `main` after the release PR is merged.
     - Set the version number using `scripts/dev/updateVersionNumber.sh <version>`.
     - Raise as a pull request to `develop`.

2. Read through the documentation to find anything that may need updating, and raise issues to document features or
   design that has changed in this release. Whilst doing this, check that new/changed features work as documented.

3. Check for any work in the release that has only been partially implemented so far. Decide if those parts can either
   be temporarily commented out or if it can be made clearer to a user or API consumer that this code isn't expected to
   work yet.

4. Check for any changes in the release that might break backwards compatibility.
   See [Support for in-place upgrade](upgrade-support.md) for details of checks to make.

5. Make sure the [NOTICES](../../NOTICES) file is up to date.

6. Review the status badges on the external repository, which also includes the output of nightly system tests. If there
   are any failures, fix them. This should be done daily, regardless of release.

7. Review the changelog and performance figures based on the PR for the "prepare release" issue. The changelog should
   contain all the user-facing changes, and no extra details a user would not care about. It should scan cleanly for a
   user just looking for parts they might care about. The PR branch should be based on the exact commit that the
   performance tests ran against and should not contain any additional changes from develop. Ensure the version number
   follows semantic versioning, and adjust it as necessary.

8. If anything failed in the nightly tests, consider re-running the tests manually, or schedule another full run of the
   performance tests for the evening and base the release on that instead. See the [system test guide](system-tests.md#acceptance-tests).
   If anything else failed, apply fixes to `develop`, wait for the performance tests to re-run and base the release on
   that instead.

9. Run a deployment against the "prepare release" branch with `./scripts/deploy/deployNew.sh` to check that script can
   deploy an instance successfully. Copy the basic example configuration (e.g. from `example/basic`) to a directory of
   your own, and set the property `sleeper.retain.infra.after.destroy` to false in the instance properties, so that it
   will tear down fully afterwards. Run `./scripts/deploy/deployNew.sh --help` to see how to set your configuration.

10. Run a deployment of the deployAll system test to test the functionality of the system. Note that it is best to
    provide a fresh instance ID that has not been used before:

```bash
ID=<instance-id>
VPC=<your-vpc-id>
SUBNETS=<your-subnet-ids>
./scripts/test/deployAll/buildDeployTest.sh ${ID} ${VPC} ${SUBNETS}
```

This should start a number of ECS tasks in the system test cluster for the instance. These will ingest some random data
for testing, so wait for them to finish. You can use the AWS console or CLI to check this.

The following tests can be used as a quick check that all is working correctly. They are not intended to fully test
all aspects of the system. Any changes made by pull requests should be tested by doing a system test deployment on AWS
if they are likely to either affect performance or involve changes to the way the system is deployed to AWS.

11. Test a simple query:

```bash
./scripts/utility/query.sh ${ID}
```

Choose a range query, choose 'y' for the first two questions and then choose a range such as 'aaaaaa' to 'aaaazz'.
As the data that is ingested is random, it is not possible to say exactly how many results will be returned, but it
should be in the region of 900 results.

12. Test a query that will be executed by lambda:

```bash
./scripts/utility/lambdaQuery.sh ${ID}
```

Choose the S3 results bucket option and then choose the same options as above. It should say "COMPLETED".
The first query executed by lambda is a little slower than subsequent ones due to the start-up costs. The second query
should be quicker.

13. Test a query that will be executed by lambda with the results being returned over a websocket:

```bash
./scripts/utility/webSocketQuery.sh ${ID}
```

Choose the same options as above, and results should be returned.

14. Once everything is green, raise the release PR on top of the release preparation branch. Raise the release PR to
    `main` as described above for the release issue. Ensure the release date and version number are correct in the
    changelog.

15. Once the build passes, merge the release PR into main. Then checkout the main branch, use a tag name like
    `v${VERSION}` and tag and push using `git tag v${VERSION}`, `git push origin v${VERSION}`. The tag should be signed,
    and you'll need to set a message in order to sign it, like `Release <version>`.

16. Create a pull request to set the new snapshot version number as described above for the issue. It should be on its
    own branch based on `main` and the PR should merge into `develop`. Merge it when everything passes.
