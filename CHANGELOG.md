Releases
=========

This page documents the releases of Sleeper. Performance figures for each release
are available [here](docs/development/system-tests.md#performance-benchmarks). A roadmap of current and future work is
available [here](docs/development/roadmap.md).


## Version 0.40.0

### 18th December 2026

*Note: this may be a breaking change if you have set `sleeper.statestore.snapshot.creation.lambda.timeout.seconds` to
600 seconds or less, see below under State store.*

This lets a table with a large transaction log recover by creating snapshots part way through the log. It also adds a
bulk import strategy to write to fewer partitions, compactions in non-leaf partitions, and an option to stream the
compaction job status report to save memory.

Bulk import:
- A bulk import job can now write to fewer partitions, to avoid writing many small files when it has little data
  compared to the number of leaf partitions in the table. Set the table property
  `sleeper.table.bulk.import.partitions.strategy` to `level_by_level`, and a target number of partitions in
  `sleeper.table.bulk.import.partitions.level.by.level.target`. The default strategy `leaf_partitions` writes one file
  per leaf partition as before. See the documentation on [bulk import](docs/usage/bulk-import.md).

Query:
- Results of SQL queries run directly, e.g. with `query.sh`, are now converted to the right Java types when the SQL
  returns types that are not in the table schema, e.g. a date is read as a `LocalDate`. Previously some values were read
  wrongly, e.g. an unsigned 8 bit integer of 255 was read as -1, and a date as a number of days. See the documentation
  on [data retrieval](docs/usage/data-retrieval.md).

Compaction:
- File references in non-leaf partitions are now split to the leaf partitions below them in one step. Previously they
  moved down one level of the partition tree each time compaction jobs were created.
- Compaction jobs can now be created in non-leaf partitions. A table can leave small, recent file references in a
  non-leaf partition to be compacted there, instead of splitting them to the leaf partitions, with the table properties
  `sleeper.table.compaction.file.reference.split.min.rows` and
  `sleeper.table.compaction.file.reference.max.age.minutes`. This can reduce the number of compaction jobs after bulk
  imports that write to non-leaf partitions. By default every file reference in a non-leaf partition is split as
  before. See the [table properties](docs/usage/properties/table/compaction.md).

Reporting:
- `scripts/report/compactionJobStatusReport.sh` has a new option `--stream`, which writes each job as soon as it is
  read instead of holding all jobs in memory. This uses much less memory for a large number of jobs, but each field in
  the table has a preset width. The JSON format now always writes each job as it is read. The summary of the standard
  report is now printed below the table instead of above it.

State store:
- Snapshot creation now stops reading transactions after a time limit, and saves a snapshot at the last transaction it
  read. The next snapshot continues from there. Previously a table with too many transactions to read before the
  snapshot creation lambda timed out would never get a new snapshot, which made loading its state slow.
  The limit is set in the table property `sleeper.table.statestore.transactionlog.snapshot.creation.max.read.seconds`,
  with a default of 600 seconds. The instance default must now be less than
  `sleeper.statestore.snapshot.creation.lambda.timeout.seconds`. If you have set that timeout to 600 seconds or less,
  you must also lower `sleeper.default.table.statestore.transactionlog.snapshot.creation.max.read.seconds`, or the
  instance properties will fail validation. See the [table properties](docs/usage/properties/table/metadata.md).

Deployment:
- The ECR repositories for Sleeper Docker images now keep the newest 2 tagged images, and delete untagged images after
  7 days. Previously images were kept for a year, and untagged images for a day. See
  [deployment with the CDK](docs/deployment/deploy-with-cdk.md).
- The instance type of the build EC2 in an environment deployment can now be set with
  `sleeper environment deploy <environment-id> -c buildInstanceType=<type>`. By default it is a `t3.2xlarge`, or an
  `r6i.2xlarge` if nightly system tests are enabled. See the documentation on the
  [environment tool](docs/deployment/environment-tool.md).

Build:
- `scripts/build/build.sh` now reads the Sleeper version from `java/pom.xml` instead of running Maven, which could fail
  if Maven could not download something from Maven Central.

Bugfixes:
- Loading the native library for DataFusion no longer logs a warning and stack trace for the library built for the
  other CPU architecture.

## Version 0.39.1

### 11th December 2026

*Note: this may be a breaking change if you have a table with a byte array row key containing bytes of 0x80 or above,
see below under Bugfixes.*

This fixes AWS SDK retries, which were lowered in 0.39.0, and makes comparisons of byte array keys consistent. It
also adds per-table dynamic resource allocation for persistent EMR, reporting on compaction jobs assigned in the state
store, and support for queries too large for an SQS message.

Bulk import:
- Persistent EMR now uses Spark dynamic resource allocation by default. See the documentation for the
  [table properties](docs/usage/properties/table/bulk_import.md) and
  [instance properties](docs/usage/properties/instance/user/bulk_import.md)
  that include `bulk.import.persistent.emr.spark.dynamic.allocation` in the name.
- The EMR executor market type in `sleeper.table.bulk.import.emr.executor.market.type` is now validated, and may be
  given in lower case. Previously any value other than `ON_DEMAND` was treated as `SPOT`.

Query:
- Queries sent to the query queue that are too large for an SQS message are now written to the query results bucket,
  with the message holding the S3 key of the query. `SleeperClient` and the Python client do this automatically.
  Queries can also be sent to the queue this way directly, see the documentation on [data retrieval](docs/usage/data-retrieval.md).

Compaction:
- Compaction tasks now log the progress of a running compaction each time they check whether it has stalled. The
  default of `sleeper.compaction.task.progress.check.period.seconds` has been changed from 30 to 60.
- DataFusion compactions now increase the Parquet row group size when needed to stay under the limit of 32767 row
  groups in a file. Previously compactions of very large numbers of rows could fail.

Reporting:
- The file status report can now report the compaction jobs that files are assigned to in the state store, along with
  their status in the compaction job tracker. See the script's help text.
- The compaction job status report no longer sorts jobs by the order in which they were created. This is the first step
  in changes to save memory when running the report for many jobs. So far significant memory savings will only apply for
  reports by time period, by task and for unfinished jobs.

State store:
- The ECS state store committer now logs metrics of its requests to SQS.

Build:
- Added a Maven wrapper. The Java build can now be run with `./mvnw` in the `java` directory, without installing Maven.
- Upgraded DataFusion to version 56.
- Enabled link time optimisation for Rust code. This should result in faster, cheaper data operations with DataFusion.

Bugfixes:
- The AWS SDK now retries failed requests as many times as before 0.39.0. The upgrade to the AWS SDK in 0.39.0 lowered
  the number of retries, which caused failures under load, e.g. in compaction tasks updating the job tracker.
- Byte array keys are now compared as unsigned bytes everywhere. Previously some parts of Sleeper compared them as
  signed bytes, so a table with byte array row keys containing bytes of 0x80 or above could have rows in the wrong
  partitions or files sorted in the wrong order, and queries could miss rows. Such tables should be reingested into a
  new table.
- Queries on a range of byte array keys no longer return rows just past the end of the range.
- Queries via Spark no longer fail if a byte array row key has two filters or an IN filter.
- Queries via Athena no longer fail due to a conflict between two versions of BouncyCastle.
- A bulk export via DataFusion with SQL will now write the results of the SQL, instead of applying the SQL afterwards.

## Version 0.39.0

### 25th November 2026

*Note: this may be a breaking change if you have set EMR Serverless instance properties, see below under Bulk import.*

This includes EMR Serverless improvements with per-table configuration, dynamic resource allocation and Graviton
support, a new client for bulk export, reading query results through `SleeperClient`, and a script to requeue
compaction jobs from the state store.

Bulk import:
- EMR Serverless properties for Spark executors, drivers, parallelism and dynamic allocation can now be set per table.
  The instance properties have been renamed to start with `sleeper.default.table.bulk.import.emr.serverless`, and
  can be overridden with table properties starting with `sleeper.table.bulk.import.emr.serverless`. The old instance
  property names are no longer read, so any values set for them must be moved to the new names. The executor disk
  property has also been renamed from `sleeper.bulk.import.emr.serverless.spark.emr-serverless.executor.disk` to
  `sleeper.default.table.bulk.import.emr.serverless.spark.executor.disk`.
- EMR Serverless now uses Spark dynamic resource allocation by default. The number of executors is set by the min,
  initial and max executors properties under
  `sleeper.default.table.bulk.import.emr.serverless.spark.dynamic.allocation`, which can also be set per table. EMR
  Serverless dynamic allocation optimization is enabled by default, and can be turned off with
  `sleeper.bulk.import.emr.serverless.dynamic.allocation.optimization.enabled`.
- EMR Serverless can now run on Graviton, and this is the default. The architecture is set in
  `sleeper.bulk.import.emr.serverless.architecture`, which must be `x86_64` or `arm64`. Changing it requires a CDK
  deployment. `JAVA_HOME` is now set automatically for the architecture, so the property
  `sleeper.bulk.import.emr.serverless.spark.executorEnv.JAVA_HOME` has been removed.

Bulk export:
- Added `scripts/utility/bulkExport.sh` to submit bulk exports from the command line.
- Bulk export tasks now process multiple jobs from the queue before terminating. This is configured in the
  `sleeper.bulk.export.task.*` instance properties for idle time, max alive time and consecutive failures.

Query:
- Added methods to `SleeperClient` to read the results of a query run via the query lambda. Results can be read once
  the query has finished, or streamed as each subquery finishes. The number of threads used to read results files can
  be set in `AwsSleeperClientBuilder`. Also added an option to read the results with `scripts/utility/lambdaQuery.sh`.

Compaction:
- Added `scripts/maintenance/requeueCompactionJobsFromStateStore.sh` to recreate every compaction job that files in a
  table are assigned to, and send them back to the compaction job queue. This can be used to recover when files are
  assigned to compaction jobs that did not succeed, which would otherwise leave them assigned to a job that will never
  run.

Reporting:
- `scripts/report/compactionJobStatusReport.sh` can now be given more memory with `--jvm-memory`, e.g.
  `--jvm-memory 8g`, for tables with a large number of compaction jobs. If the report runs out of memory, it now exits
  with a message explaining how to give it more.

Build:
- The Rust builder images can now use an Amazon Linux 2023 package mirror set in `AL2023_REPO_URL`, and
  `RUSTUP_INIT_URL` can now serve the compiled `rustup-init` program as well as the shell script.
- Upgraded Ubuntu to 26.04 in the Sleeper Docker tools.
- Upgraded DataSketches C++ to 5.3.1.

Bugfixes:
- Queries that request a subset of value fields no longer fail when writing results to S3.
- The compaction job status report no longer fails when querying a time range that includes a job with no created
  update in the job tracker.
- The transaction log follower no longer logs errors for transactions deleted from the transaction log. It now only
  processes new transactions.
- The demo deployment no longer logs a failure at the end if the `scripts/generated` directory does not exist. This
  directory is now created before details of data generation tasks are written.


## Version 0.38.2

### 10th November 2026

This includes bug fixes for hung compactions, the garbage collector and compaction commits, improvements to query
tracking and reporting, and EKS Auto Mode with a custom node pool as the default for bulk import on EKS.

Bugfixes:
- The garbage collector no longer removes a file from the state store when only one of its data and sketches files was
  deleted from S3. The deletion is now retried on a future run.
- Finished compactions are no longer occasionally delayed by 15 minutes before being committed. The commit batcher
  lambda timeout now defaults to 30 seconds, and the commit queue visibility timeout is set separately in
  `sleeper.compaction.commit.queue.visibility.timeout.seconds`.
- Job status reports no longer show a job as failed when it successfully updated the state store but also had an additional failure.
- Compaction tasks no longer hang indefinitely when a compaction hangs. Stalled compactions are now detected, the job is
  returned to the queue and the task is terminated. This is configured in the `sleeper.compaction.task.progress.*`
  instance properties.
- The demonstration deployment now creates any directories it needs for generated data.
- A number of operations now report failures when previously they were ignored. Failures in these processes will now
  result in dead letters and alerts after an SQS message reaches is message visibility timeout. This affects the
  following operations:
  - Compaction job creation
  - Compaction job commit batching
  - Garbage collection
  - State store snapshot creation and deletion, transaction deletion
  - Table metrics

Bulk import:
- Bulk import on EKS now defaults to EKS Auto Mode with node pool configuration. Node pool configuration is no longer
  experimental. Fargate can still be used by setting `sleeper.bulk.import.eks.cluster.type=FARGATE`.

Ingest:
- If an ingest or bulk import job fails to find files under an input directory, e.g. because of missing permissions or
  S3 being temporarily unavailable, the job is now tracked as failed rather than refused. The job ends up on the dead
  letter queue, so it can be retried with SQS redrive once the problem is resolved.

Ingest batcher:
- `scripts/table/sendToIngestBatcher.sh` now checks the paths in S3 before sending anything, lists the files found, and
  submits those exact files. If any path matches no files, it reports the missing paths and sends nothing.

Query:
- Added methods to `SleeperClient` to submit a query for processing via the query lambda, get its progress from the
  query tracker, and wait for it to finish.
- `scripts/utility/query.sh` and `scripts/utility/lambdaQuery.sh` can now query for multiple keys or ranges listed in a
  file, with the `f` option. Each line holds a single key for an exact query, or `min,max` for a range.

Reporting:
- `scripts/report/queryTrackerReport.sh` can now report on a specific query and its subqueries with
  `--query <query-id>`. This uses `-i` as its short option, so the short option for `--in-progress` is now `-p`.
- The query tracker report now shows the number of subqueries and how many have finished, and reports queries and
  subqueries separately.


## Version 0.38.1

### 12th October 2026

This includes improvements to the reliability and scalability of queries over large numbers of partitions, an upgrade to EMR 7.14.0, and more consistent command line options for the report scripts.

Query:
- Subquery IDs are now the ID of the leaf partition ID they are querying. This ensures that if a subquery runs twice it is only reported on once.
- Query clients now report how many subqueries have completed and how many are remaining while a query is in progress.

Bulk import:
- Upgraded to EMR 7.14.0, including Spark 3.5.8 and Hadoop 3.4.2. This is the new default for EMR, EMR Serverless and bulk import on EKS.

Scripts:
- Improved usability of command line options and added `--help`, for:
  - `scripts/report/compactionJobStatusReport.sh`
  - `scripts/report/ingestBatcherReport.sh`
  - `scripts/report/queryTrackerReport.sh`
- Renamed command line options on the job status reports:
  - `--report-type` is now `--format`.
  - `--range` is now `--recent`.

Deployment:
- Removed support for deploying a Sleeper instance into LocalStack.

Docker tools:
- Added `sleeper environment start` and `sleeper environment stop` to start and stop the EC2 instance of an environment.

Documentation:
- Corrected references to "row fields" in the design document to "row key fields".

Bugfixes:
- A query split over many subqueries is no longer marked as finished while some of its subqueries are still running.
  - Previously, subqueries could be sent for processing before all of them were recorded in the query tracker. When one finished, the parent query was marked as finished if every subquery the tracker knew about had finished.
  - The parent query now records how many subqueries it has before any are sent, and is only marked as finished when that many have completed. Only this count is recorded up front, so the query is not delayed by recording every subquery in the tracker before it starts.
- A query with a large number of subqueries no longer occasionally stays in progress forever after all its subqueries have finished.
  - Previously, when many subqueries finished at about the same time, their concurrent updates to the parent query in the query tracker could conflict, and some completions were lost.
  - Progress on the parent query is now spread over several records in the query tracker, which reduces conflicts between subqueries finishing at the same time.
- The query tracker report no longer shows a last update time in 1970.
- The ingest batcher no longer deletes its records of files for a table when it fails to load that table's properties from S3 for a reason other than the table not existing.
- The ingest batcher now correctly removes its records of files for deleted tables when there are more than 25 files, and no longer gets stuck on that table when it fails.
- When a state store snapshot is created but fails to be recorded in DynamoDB, the snapshot file is now deleted from S3 rather than being left there indefinitely.
- The Java client now closes its AWS STS client when it is closed.


## Version 0.38.0

### 2nd October 2026

This includes support for running the DataFusion data engine on Amazon Linux 2023. Docker containers now run as a non-root user, and there are several query bug fixes and improvements to make queries work at larger numbers of partitions.

Security:
- Docker containers now run as a dedicated non-root `sleeper` user instead of root. Custom base images must create a `sleeper` user and set `USER sleeper`.

DataFusion:
- Support has been added for running the DataFusion data engine on Amazon Linux 2023.

Bulk import:
- Submitting a bulk import job from the Java client now generates a job ID if one is not set, validates the job ID, and returns it for tracking.

Query:
- Batched updates to the query tracker when creating subqueries, improving scalability for queries over large numbers of partitions.

Scripts:
- Improved the ingest job status report with better help text.
- Improved usability of the demo deployment script.
- `scripts/deploy/tearDown.sh` now requires an explicit instance ID, rather than defaulting to the last instance you interacted with.

Deployment:
- CloudFormation teardown now correctly stops ECS tasks before deleting the compaction Auto Scaling Group, preventing deletion from hanging.
- The configuration templates folder has been removed in favour of a consolidated examples folder [found here](./example/).

Docker tools:
- Added `install.sh --useLocalOnce` to install the CLI from a local repo without persisting the local-repo path.
- Added a `sleeper cli set-isolate-mvn` subcommand to control Maven isolation.
- The Docker tools CLI can now detect the version from a local repository, with new `useLocalRepo` and `useLocalVersion` flags.

Documentation:
- Updated the developer guide and custom environment documentation for the new Rust builder.

Bugfixes:
- The DynamoDB query tracker now paginates results correctly, fixing queries that returned incomplete results.
- Parent queries are now correctly finalised when the last leaf query partially fails.
- Query results iterators are now closed properly when configured not to output results.
- Bulk import jobs can now be submitted to a persistent EMR cluster when the AWS account has more than 50 EMR clusters.
- An ingest source permissions failure when submitting a bulk import job is now recorded as a rejected job in the job tracker.
- Paths listed in an ingest or bulk import job no longer match other files or directories that start with the same prefix, e.g. `data/day1` no longer matches `data/day10/`.
- The Python client no longer requires you to explicitly add the `requests` library as a dependency.
- Fixed bugs in the Spark integration's handling of query filters:
  - Two ANDed filters over multiple regions are now intersected rather than unioned.
  - An OR whose branches are themselves ORs no longer results in a full scan.
  - Queries with non-overlapping filters no longer fail, and nulls in IN filters are handled correctly.


## Version 0.37.5

### 9th September 2026

This includes a signficant performance improvement for bulk import on EKS.

Bulk import:
- We now use the AWS EMR on EKS container image to run bulk import on EKS, resulting in roughly a 2x performance improvement.

Deployment:
- Improved error message when deploying an instance against an artefacts deployment that does not exist.
- We no longer create ECR container repositories for the image we use as the base for other images.

Bugfixes:
- When deploying from a local build rather than a pre-published version, if you override the base for a single container image, we no longer attempt to upload that base image to a non-existent EMR repository.


## Version 0.37.4

### 27th August 2026

This includes improvements to bulk import on EKS, and fixes to SQL query filtering, Athena and the Python client.

Bulk import:
- Bulk import on EKS is now limited to a certain number of bulk import jobs running in EKS at once, with `sleeper.bulk.import.eks.job.concurrency.level`.
- Bulk import on EKS Auto Mode can now configure a node pool for EC2 instances to run in the cluster. This is currently experimental.
  - Enable node pool configuration with `sleeper.bulk.import.eks.automode.nodepool.enabled`.
  - Set the maximum number of CPUs with `sleeper.bulk.import.eks.automode.nodepool.cpu.limit`.
  - Set EC2 instance types with `sleeper.bulk.import.eks.automode.nodepool.instance.types`.
- Bulk import job definitions are now retained in S3 for a period configured with `sleeper.bulk.import.job.file.retention.days`.

Athena:
- Added support for map type fields.
- Added an Athena connector using the DataFusion data engine, see `sleeper.athena.handler.classes`.
- Removed the simple Athena connector as its purpose was unclear and there was no equivalent in the other query paths.

Python:
- SQL filters can be set on queries run via Python.
- Added a Python API to create a Sleeper table.

Scripts:
- Organised scripts into new `table` and `report` directories.
- Improved usability of command line options and added `--help`, for:
  - `scripts/deploy/deployNew.sh`
  - `scripts/report/filesStatusReport.sh`
  - `scripts/report/listTables.sh`

Deployment:
- Docker images for lambdas in Sleeper no longer include the AWS Lambda Runtime Interface Emulator.
  - Previously vulnerabilities were detected in our images that were only in the RIE.
- You can now add tags to an environment deployment with `sleeper environment deploy -c tags=key1,value1,key2,value2`.

Documentation:
- Documented SQL query filtering.
- Documented the REST API to add a Sleeper table.
- New configuration example for a lighter instance with less data, at `example/light`.
- Added Jupyter notebook examples at `python/examples`

Bugfixes:
- When you enter an SQL filter with `scripts/utility/query.sh`, the query no longer fails, and runs with a row retriever that supports SQL.
- SQL query filtering now works for tables with a sort key.
- Fixed queries in Athena.
- Python client now reads region from `AWS_REGION` environment variable, and allows region to be set explicitly.
- Deleting a Sleeper instance will no longer fail due to writing query results to S3 during the tear down.
- Ingest batcher no longer discards files if the target job queue does not exist.
- Queries run in a lambda no longer fail when `resultsPublisherConfig` is set to an empty JSON object.


## Version 0.37.3

### 29th July 2026

This release includes fixes to the alignment of build numbers caused by previously missed error in update script.

- Upgraded the Rust builder to Debian Trixie instead of Bookworm.
- Added a VPC interface endpoint for AWS ECR in the environment deployment.


## Version 0.37.2

### 27th July, 2026

This includes improvements to bulk import and queries.

Bulk import:
- Logs are now sent to CloudWatch with bulk import on EKS Auto Mode.
- Spark is now configured correctly for bulk import in non-standard AWS partitions.

Query:
- Added an option to parallelise queries when running locally with QueryExecutor.

Bulk Export:
- Added support for SQL query filtering.

Configuration:
- Added `sleeper.table.query.data.engine` to set a different data engine for query than for compaction.

Documentation:
- Documented local build validation in Rust for developers.

Bugfixes:
- REST API now has the correct permissions to add a Sleeper table.
- EKS state machine no longer fails when run in a region with a non-standard partition.


## Version 0.37.1

### 13th July, 2026

This includes a deployment flexibility improvement for Docker images, upgrades to dependencies and a minor bug fix.

Build:
- A separate base Dockerfile can now be set for specific Docker images with `setDeployConfig.sh`.
- Updated to use Rust 1.96.

Documentation:
- Documented context variables used by Sleeper's CDK apps.
- Documented overriding CA certificates.

Bugfixes:
- Queries in DataFusion sometimes failed because of a separate credential provider per query.


## Version 0.37.0

### 6th July, 2026

This includes bulk import on EKS Auto Mode, and some improvements to usability and web socket queries.

Bulk import:
- Added an option to run bulk import on EKS Auto Mode, in `sleeper.bulk.import.eks.cluster.type`.

Query:
- Increased default retries when throttled publishing results to a web socket.
- Added query processing options for retries publishing results to a web socket.

Scripts:
- Script to add a table now takes options for configuration instead of using templates.

Configuration:
- Made the example configuration files more representative of real usage.

Bugfixes:
- Resolved some segmentation faults that could occur during calls to DataFusion.


## Version 0.36.1

### 24th June, 2026

This is primarily a bug fix release with some usability improvements. Note that some CDK context variables have been
renamed for consistent capitalisation.

Deployment:
- Sleeper's CDK apps now have separate context variables for reading instance properties or a full configuration.
- Sleeper's CDK context variables have been renamed to use camelCase consistently.

Configuration:
- Removed values from the configuration examples that are usually set separately during deployment.

Bulk import:
- Added an option to allow access to the EKS Kubernetes API from a security group in the same VPC,
  with `sleeper.bulk.import.eks.api.allowed.security.groups`.

Bugfixes:
- When Spark throws an exception during bulk import, it is now correctly stored in the job tracker for reporting.
- When a bulk import job fails in EKS, the StepFunctions state machine now reports it as failed based on the job tracker.
- Prevented an occasional SIGSEGV that could occur in compaction tasks.
- When interrupted, a compaction task will now terminate after the current job finishes.


## Version 0.36.0

### 15th June, 2026

This includes support for nullable value fields, ephemeral storage configuration for EKS bulk import and
various dependency upgrades.

Bulk import:
- Added configurable ephemeral storage for Spark executor pods in EKS bulk import. A custom executor pod
  template is now written at deployment time, controlled by the instance property
  `sleeper.bulk.import.eks.spark.executor.ephemeral.storage`.
- Some EKS bulk import properties have been separated from their equivalent EMR properties to allow for
  more targeted configuration. Shared properties between EMR and EKS have been extracted to generic
  instance-level properties. Some EKS-specific default values have been updated.

REST API:
- An endpoint to add a Sleeper table has been added to the REST API.

Nullable value fields:
- Value fields in a Sleeper table schema can now be declared as nullable. Rows may be stored and
  retrieved with null values for these fields. Aggregations over nullable value columns are forbidden.

Configuration:
- Spaces are now permitted between items in list-valued configuration properties.
- Certain resource types can now be excluded from tagging during CDK deployment by using the
  `sleeper.tags.excluded.resources` property.
- Added option to enable/disable event count metrics for the follower lambda, controlled by
  `sleeper.statestore.transactionlog.eventcount.metrics.enabled`.

Build:
- The Nix Shell configuration has been deleted.
- Extra configuration can now be set for the Rust toolchain during a build.
- Container images can now be built using a custom docker image, this can be done with an option on either the `setDeployConfig.sh` or `publishDocker.sh` scripts.

Deployment:
- Support for non-standard AWS partitions has been improved with the partition now set explicitly
  in a number of places and passed through to the DataFusion object store. The Hadoop configuration
  property `fs.s3a.endpoint.region` is now consistently set across all Hadoop configuration contexts, derived from the instance region.
- Demonstration deployment is now part of the normal build script, previously there was a separate
  build script to include the demonstration artefacts.

Bugfixes:
- Log level for cache hits in `TablePropertiesProvider` has been lowered to avoid noise.
- Logging in EKS bulk import has been fixed.
- Deploying a pre-published version of Sleeper now correctly uses multiplatform images.


## Version 0.35.3

### 8th May, 2025

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.35.3*

This release includes improvements to the deployment process, an initial REST API shell, graceful upgrade process for
compaction tasks as well as some bugfixes and documentation improvements.

Deployment:
- This is a breaking change: S3 bucket names are now created with the AWS account number appended to them.
- Support for combining the two CDK apps together in an external repository has been provided. You can now retrieve
  references to the artefact repositories after defining them in your own CDK app.
- Docker images are now deployed by their digest instead of tag.
- Docker images of the same Sleeper version will now be republished to ECR when the digest has changed.
- The script `scripts/deploy/setDeployFromRemoteDocker.sh` has been replaced with `scripts/deploy/setDeployConfig.sh`.
- Improved the error message when loading invalid configuration properties from the local file system.

REST API:
- An initial REST API shell has been created that will be built upon further in future releases for interacting
  with Sleeper instances.

Compactions:
- Compaction tasks will now stop gracefully after they reach a max alive time minus some jitter. This is so that
  upgraded code can be picked up for future tasks.

Bulk Import:
- Upgraded Kubernetes version to V1_35 as V1_32 has reached end of life.
- Python API now defaults to EMRServerless for bulk import.

DataFusion:
- S3 readahead has been re-enabled with the property. This is a change to the default value of
  `sleeper.default.table.datafusion.s3.readahead.enabled`.
- Version upgraded to 53.0.0.

Documentation:
- Details of failure modes during an instance upgrade have been documented.

Bugfixes:
- Instance properties can be validated even if certain EMR managed scaling properties are unreadable.
- Tables can now be deleted/taken offline even if they have invalid configuration.
- DataFusion compactions no longer hang and will complete as successful or failed. Timeouts on AWS clients writing
  files to S3 were re-enabled to fix this.
- DataFusion compactions no longer fail if all rows are filtered out.
- If you deploy with your own custom CDK app, this will no longer be overwritten by the admin client or deploy existing
  instance script.
- When deploying a pre-published version of Sleeper, multiplatform container images are now correctly retrieved and
  pushed to ECR. Previously this was done with `docker push` which does not support multiplatform images. This affects
  any deployment of the compaction stack.

## Version 0.35.2

### 24th March, 2026

This includes minor improvements, bugfixes and security upgrades to dependencies.

Compaction:
- Increased block size of S3 PUTs in DataFusion compactions
- Improvements to readahead behaviour with `sleeper.table.datafusion.s3.readahead.enabled`, caching for S3 HEAD requests

Bulk import:
- Disabled checks for whether output files already exist during bulk import, vastly reducing requests to S3

Reports:
- Added static rate limiting for all requests to the EMR API in reports, including in the admin client and system tests

Scripts:
- Renamed the Docker-based CLI to the Sleeper Docker tools
- Added help text to the Sleeper Docker tools CLI
- Removed `scripts/deploy/deploy.sh` in favour of deploy new/existing

Deployment:
- Enabled S3 request metrics on the table data bucket
- Container images are now referenced by image digest instead of tag

Documentation:
- Reworked getting started documentation and guides, clarified use of Sleeper Docker tools
- Improved documentation of deployment scripts
- Improved Javadoc for `SleeperClient` and related classes
- Out of date documentation of Python client has been removed

Build:
- Maven artifact publishing now attaches source code

System tests:
- Added system test automation for the EC2 state store committer platform

Bugfixes:
- `SleeperClient` can now be created for an instance without WebSocketQueryStack
- If one table has invalid properties, state store snapshot creation did not run for other tables after loading the
  invalid table
- If you use the EC2-based state store committer, or set `sleeper.table.statestore.committer.update.every.batch` to
  false, the table state was corrupted when a new committer first committed to an old table with a pre-existing snapshot
- When managed scaling is disabled for persistent EMR bulk import, the cluster capacity was incorrectly validated
  against the maximum capacity for managed scaling
- The Sleeper Docker tools `sleeper cdk bootstrap` command was including a `cdk.json` file resulting in confusing
  failures, it will now behave the same as running `cdk bootstrap` without any context


## Version 0.35.1

### 2nd March, 2026

This includes minor improvements, as well as bugfixes and security upgrades to dependencies.

Query:
- Queries now run on DataFusion by default

Scripts:
- Added a script to list tables in an instance
- Added median and percentiles to file status report

Configuration:
- Some table properties have been renamed to include "parquet" more consistently ([see issue](https://github.com/gchq/sleeper/issues/6545))

Build:
- Builders for Rust code now work on ARM64 architecture

Bugfixes:
- Allowed maximum capacity lower than 3 for a persistent EMR cluster with managed scaling, improved validation of managed scaling configuration
- When more bulk import jobs are submitted to a persistent EMR cluster than can fit as pending steps, the job no longer fails and is re-queued on the bulk import queue
- Setting the schema property directly on a TableProperties object no longer results in a null schema


## Version 0.35.0

### 9th February, 2026

This includes automation of pre-splitting table partitions in bulk import, and a high throughput committer for the state
store.

Bulk import:
- When a bulk import job is submitted to a Sleeper table with too few partitions, they are pre-split automatically.
  - This assumes the data in the bulk import job is representative of the table as a whole.
  - Increased the default value of [`sleeper.default.table.bulk.import.min.leaf.partitions`](docs/usage/properties/instance/user/table_property_defaults.md) to 256.

State store:
- An experimental high throughput version of the state store committer is now available.
  - This is a single persistent EC2 instance that listens for all messages from the commit queue.
  - Can handle many Sleeper tables at much higher throughput than the default lambda version.
  - Can be chosen with the instance property [`sleeper.statestore.committer.platform`](docs/usage/properties/instance/user/table_state.md).

Spark:
- Initial version of using Spark to query a Sleeper table

Configuration:
- Instance properties that are default values for table properties were renamed to start with `sleeper.default.table`.
- Added [`sleeper.table.parquet.rowgroup.rows.max`](docs/usage/properties/table/data_storage.md) to set the maximum Parquet row group size for the DataFusion data engine.

Deployment:
- ECS tasks and services now use their own security group, rather than the default security group for the VPC.
- Restricted permissions on default security group in environment deployed by Sleeper CLI.
- Added lifecycle rules to ECR repositories so that Docker images older than a year are deleted.
- Improvements to workflow deploying an instance directly with the CDK CLI (see [documentation](docs/deployment/deploy-with-cdk.md#using-the-cdk-cli)).

Bugfixes:
- DataFusion data engine failed when aggregations were specified that did not match the order of the table schema.
- Tags configured for an instance are now correctly added to the instance by the CDK.
- Removed confusing logs about constructing a partition tree when reading table configuration, e.g. when the CDK starts.
- A bug in the CDK meant changing the minimum capacity of a bulk import persistent EMR cluster caused deployment to fail.
- When reinitialising a table that contained data, the underlying data files were not deleted.
- Reasons that an ingest or compaction job failed were not always shown in reports.
- EMR Serverless is now shown in counts of jobs on queues in ingest job reports.
- The admin client crashed when invalid tags were configured for the Sleeper instance.


## Version 0.34.1

### 9th December, 2025

This is a bug fix release that corrects deployment of Sleeper with the CDK.

Deployment:
- The examples and templates for instance and table properties no longer set all properties to their default values.

Bugfixes:
- The CDK deployment of a Sleeper instance now correctly references artefacts by the current Sleeper version number.
  - In the previous release we could not deploy an instance as it looked for artefacts with a null version.
  - This was caused by a fix for a test that failed when the version number changed.
  - We've updated our process for when tests fail during release, to re-run tests in AWS after any fix.


## Version 0.34.0

### 2nd December, 2025

This contains a process to publish artefacts for deployment of a version of Sleeper, improvements for deploying Sleeper
directly with the CDK, and queries with DataFusion.

Query:
- Queries can be run much faster with DataFusion
  - This is experimental initially, and is only used for tables set to the experimental data engine

Compaction:
- Added an option to disable readahead for DataFusion compactions
  - This reduces the number of GETs to S3, reducing cost, and was previously always enabled
  - There's a known issue with this causing occasional failures in large compactions (see https://github.com/gchq/sleeper/issues/5777)
  - Configured in table property `sleeper.table.datafusion.s3.readahead.enabled`, which defaults to true

Clients:
- Added support for web socket queries in Java `SleeperClient`

Deployment:
- Added scripts to retrieve and use published artefacts for deployment
- Added a script for declarative deployment
- Enabled deletion of a Sleeper instance directly with the CDK, instead of the tear down script
  - ECS tasks are now stopped automatically
  - EMR instances are now stopped automatically
  - Deployment artefacts held in AWS are managed by the CDK
- Enabled inclusion of Sleeper instances in another CDK app
- Added an option to delete log groups when a Sleeper instance is deleted
- Stopped deploying Athena integration by default, as it is experimental

Logging:
- Added ability to configure logging for Rust code
- Clarified logs in task scaling lambdas
- Reduced noisy logging in compaction creation
- Added further logging in bulk export processor lambda

Upgrades:
- Upgraded to AWS EMR 7.12.0
- Upgraded to Apache Spark 3.5.6
- Upgraded to Apache DataFusion 51.0.0

Build:
- Added scripts to publish Docker images and Maven artifacts to remote repositories

System tests:
- Nightly system tests now run in parallel, in a number of smaller test suites

Bugfixes:
- Ingest batcher can now accept files held in the table data bucket
- Docker-based CLI no longer leaves behind old Docker images during upgrade
- Avoided hitting API Gateway size limits during web socket queries
- DataFusion compactions no longer change the type of fields from int to long when applying aggregation
- Stopped scaling compaction cluster to zero during redeployment, removed instance property `sleeper.compaction.ec2.pool.desired`
- Disabled provenance on Docker images for AWS Lambda
- Each call to run a web socket query in the Python `SleeperClient` now produces a single query for Sleeper
- Resolved problems running integration tests w/Testcontainers on latest Docker version


## Version 0.33.0

### 26th September, 2025

This contains configuration to apply aggregation and filtering in Java or DataFusion.

Compaction:
- DataFusion compactions are now no longer experimental
- Aggregation and filtering can now be set in table properties
  - This can be applied by Java or DataFusion
  - This can be combined with custom iterators in Java
  - Aggregation supports sum, min, max, and map operators, grouping by all row and sort keys
  - Filtering supports age off
- Removed experimental "AGGREGATORS" value for iterator class name
- Replaced table property `sleeper.table.compaction.method` with `sleeper.table.data.engine`

Query:
- Added experimental DataFusion query command line client
- Added queries via a web socket to the Python client API

Ingest:
- Files submitted for ingest or bulk export must now end with `.parquet`

Build:
- Removed cross-rs from the project, multiplatform Rust builds are now done in custom Docker-based builders
- Experimental option to pre-build and publish fat jars to a Maven repository

Documentation:
- Documented which Docker images are uploaded in deployment guide

Bugfixes:
- A number of instance properties now trigger redeployment with the CDK when they did not before
- A DataFusion compaction that results in no output data no longer corrupts the state store
- If a table is deleted when files are held for it in the ingest batcher, this no longer prevents the batcher from creating jobs
- It's no longer possible to split a partition and leave the parent partition marked as a leaf


## Version 0.32.0

### 29th July, 2025

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.32.0*

This contains fixes to compaction with DataFusion, and preparation for deployment from published artefacts.

Ingest:
- All ingest systems (standard, bulk import, batcher) now allow filenames that start with the scheme s3a:// or s3://
  - Previously the scheme had to be omitted

Iterators:
- Experimental aggregation configuration is now applied to queries, standard ingest and compactions in Java
  - This is set as an iterator, but previously it was only allowed in compactions with DataFusion
  - This can be configured as in issue https://github.com/gchq/sleeper/issues/4344
  - This will be redesigned in issue https://github.com/gchq/sleeper/issues/5102

Query:
- The web socket query client in Java now parses returned rows for further processing, where previously they were returned as strings
- Added experimental example code to query via a web socket in Python

Reporting:
- Included reasons for failures in reports on unfinished jobs

Build:
- Added `scripts/deploy/deployToDockerRepository.sh` to publish all Docker images to a repository

Upgrades:
- Updated to latest version of Athena Query Federation SDK
- Updated to Trino 435
- Removed all use of AWS SDK v1

Misc:
- Renamed the concept of "records" to use "rows" instead
- Removed the concept of "active files" in favour of referenced/unreferenced files

Documentation:
- Documented which Docker images are needed when manually deploying the system
- Improved design documentation of DataFusion compaction and aggregation
- Improved documentation of test strategy

Bugfixes:
- Compactions with DataFusion now produce correctly sorted data at large scales
- Fixed `scripts/utility/runCompactionTasks.sh` to invoke the correct Java class


## Version 0.31.1

### 1st July, 2025

This is a bug fix release for the Python API.

Compaction:
- Running compaction jobs are now included when limiting the number of jobs that should be created

Iterators:
- Added Java `AggregationFilteringIterator` equivalent to experimental DataFusion aggregation support
  - This can be used in compaction and/or queries, but will be replaced with generic support for filtering and aggregation
- Converted experimental age off filter to use milliseconds rather than seconds

Build:
- Improved Checkstyle linting of Java code

Bugfixes:
- The Python API can now read an instance properties file with a % sign in a property value
  - This was preventing the Python `SleeperClient` from being instantiated
  - This was a conflict with Python's configparser variable interpolation, which we no longer use
  - This occurred when explicitly setting the default values for properties that include a % in their defaults
  - Default values are normally only set explicitly when deploying in a couple of ways:
    - From templates, like `scripts/deploy/deployNew.sh ${ID} ${VPC} ${SUBNETS}` with no explicit properties file
    - Setting a properties file based on the full example at [`example/full/instance.properties`](example/full/instance.properties)
- The Python API can now reliably read SQS queue URLs
  - This was a new bug introduced in the previous release, as before that it looked up queues by their name
  - Some queue URLs are saved in the instance properties file with an escaped colon character, like `http\://...`
  - This prevented the Python API from sending messages to those queues


## Version 0.31.0

### 24th June, 2025

This includes the first version of bulk export, upgrading from AWS SDK v1 to AWS SDK v2, and upgrading EMR, Spark and
Hadoop.

Bulk export:
- Added an optional `BulkExportStack` to export a whole Sleeper table
  - Will write one Parquet file per Sleeper partition

Compaction:
- Better logging messages for DataFusion compactions
- Added experimental support for aggregation and filtering in DataFusion compactions

Bulk import:
- Bulk import job definitions are now deleted from the bulk import bucket after they are read by Spark

Clients:
- Improved usability of Java `SleeperClient` with multiple instances of Sleeper
- Can submit bulk export queries with `SleeperClient` in Java or Python
- Can submit files to the ingest batcher with Python `SleeperClient`, which was previously only in Java
- Added a limit for the number of records to read when estimating table split points
- Admin client now lists tables when asking which table you want to use
- Added a timeout to the web socket query client

Documentation:
- Restructured introductory documentation:
  - Simplified readme
  - Streamlined getting started guide
  - Restructured deployment & usage guides
- Improved ingest & tables documentation
  - Added getting started section to ingest guide
  - Improved guidance for choosing an ingest system
  - Explained pre-splitting a Sleeper table
- Separated user defined from CDK defined properties in documentation
- Improved Javadoc for ingest with `SleeperClient`
- Added design diagrams for:
  - Ingest
  - Bulk import
  - Ingest batcher
  - Garbage collection
- Added coding conventions and test strategy under developer guide

Upgrades:
- Upgraded all AWS clients to Java SDK v2
  - S3 SDK v1 is still used by the experimental Athena integration
- Upgraded AWS EMR to 7.9.0
- Upgraded Apache Spark to 3.5.5
- Upgraded Hadoop to 3.4.1

Build:
- Enforced dependency version convergence in Maven build
- Enforced no duplicate Maven dependencies in the same pom
- Removed use of Hadoop in most modules
- Added tests and linting for Python API

System tests:
- When draining an SQS queue for assertions, added retries if no messages are found, to capture full contents of queue
- Support for future test parallelisation
  - Multiple tests can run different data generation tasks in ECS at the same time
  - Multiple tests can wait on deployment of data generation ECS cluster at the same time

Bugfixes:
- DataFusion can now write the output of a compaction to a different bucket than the input files
- DataFusion can now read compaction input files from different buckets
- Ingest batcher can no longer discard submitted files if there's a network failure
- Compaction jobs report no longer crashes when a job run has no started status update
- Scripts now work when multiple versions of Sleeper are present in the jars directory

## Version 0.30.1

### 28th April, 2025

*Note: this may be a breaking change if you have deployed with your own custom-named ECR repositories, see below under Deployment.*

This includes fixes for the new Java client API to directly interact with a Sleeper instance.

Clients:
- Added ability to check if a Sleeper table exists in `SleeperClient`
- Added ability to submit files to the ingest batcher in `SleeperClient`

Deployment:
- Separate instance properties have been removed for the names of ECR repositories holding Docker images to be deployed.
  These names are now derived from `sleeper.ecr.repository.prefix`.

Bugfixes:
- `SleeperClient` now has the table properties store set correctly by default
- `SleeperClient` now extends `AutoCloseable`, and will shut down thread pools and AWS clients as necessary when closed
- Files containing batches of compaction jobs are now deleted from the data bucket once the batch has been sent
- Files containing bulk import jobs read by Spark are now deleted after they have been read
- Compaction on DataFusion can now handle files where the first column is not a row key


## Version 0.30.0

### 14th April, 2025

This includes improvements to garbage collection to keep up with larger numbers of compaction jobs.

Garbage collection:
- Increased throughput and batch size when deleting files which are no longer needed after compaction
- Added instance property for maximum number of files to delete per garbage collection invocation

Bulk import:
- Handling for cases where many bulk import jobs are submitted at once
  - Increased retries with backoff when rate limited submitting Spark jobs
  - Requeued jobs with a delay when persistent EMR cluster is full

Compaction:
- Applied Parquet statistics truncate length in compactions with DataFusion

Clients:
- Added Java API to directly interact with a Sleeper instance (see usage guide)

Documentation:
- Added descriptions of every instance and table property
- Added design risks and mitigations document
- Added potential deployment improvements document
- Improved overview of ingest, added explanation of ingest job tracker
- Added diagrams and details of transaction log state store design
- Updated release process
- Updated design diagrams with 2025 AWS icons

Build:
- Switched from GCC to Clang for C/C++ code used in Rust
- Stopped building some unused jars

Bugfixes:
- Metadata of state store snapshots is now deleted when a Sleeper table is deleted
- Granted permission for compaction dispatcher to send unretryable compaction batches to dead letter queue
- Restored ability to run compactions in a LocalStack deployment
- Avoided query executor cache invalidation when a Sleeper table is renamed


## Version 0.29.0

### 12th March, 2025

State store:
- Removed DynamoDB & S3 state store implementations
- Introduced a transaction log follower lambda following a DynamoDB stream
- Moved job tracker updates derived from state store commits from state store committer lambda to follower lambda
- Split table state snapshots into Arrow record batches
- Replaced method signatures to apply updates to the state store
  - Ensured all updates are defined as transactions
  - Clarified differences between synchronous and asynchronous commit

Documentation:
- Added design diagrams of how compaction jobs are created and run

Build:
- Use LocalStack for all DynamoDB tests, avoiding intermittent test failures due to lack of transactional integrity in DynamoDB local
- Fixed intermittent failures where built jars had Hadoop file system implementations set incorrectly
- Suppressed Rust build output in Maven quiet mode builds

System tests:
- System test for throughput of compaction commits
- Parallelised emptying and draining SQS queues in system tests
- Tools for debugging table state after a system test has run, in `CheckTransactionLogs`

Bugfixes:
- Prevented state store transactions being uploaded to S3 multiple times

## Version 0.28.0

### 31st January, 2025

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.28.0*

This includes further batching to allow for much larger numbers of compaction jobs.

Compaction:
- Added a step to combine commits of finished compactions into one transaction in the state store
  - This is done in a new lambda and SQS queue, and enabled by default
- Added an option to disable updating the job tracker when a compaction is committed to the state store asynchronously
- Reduced number of S3 GET requests made during DataFusion compaction
- Added further metrics in logging during DataFusion compaction

State store:
- Improved throughput in the state store committer by avoiding writes to S3
  - Transactions are now created before being sent to the committer, rather than derived from separate requests
  - Large transactions are uploaded to S3 before being sent

Bulk import:
- Switched bulk import on EMR to run on Graviton by default

Deployment:
- Aligned configuration of GC lambda timeout to use seconds instead of minutes, similar to other lambdas
- Added descriptions to some schedules and alarms which did not have one, this is visible in the AWS console

Reporting:
- The stores used to generate reports are now referred to as job trackers and task trackers rather than status stores
- Job started times are now only reported once, rather than duplicated in finished and failed status updates

Documentation:
- Reorganised documentation into folders
- Added usage guide
- Updated out of date information under common problems and their solutions
- Added an explanation of record batch types in standard ingest
- Added further information about environment deployment with `sleeper environment` CLI commands

Build:
- Upgraded LocalStack to latest version
- Moved example iterator classes to their own module and created an example user jar that includes them

Misc:
- Efficiency improvements to library configuration for working with Parquet files in DataFusion and Java
- Split configuration property for queue visibility timeout into two, for ingest and query results

System tests:
- Scheduled rules for background processes are now enabled during system tests
  - Some system tests handle this by taking tables offline or online
- Some improvements to test isolation and preparation for concurrent execution
- Added system tests for custom iterators defined in a user jar

Bugfixes:
- Prevented an intermittent failure during teardown where the CDK tried to delete managed policies before the roles that use them
- Dev container no longer requires AWS, Maven or SSH configuration folders to exist before it starts

## Version 0.27.0

### 13th December, 2024

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.27.0*

This includes batching to allow for much larger numbers of compaction jobs.

Upgrades:
- Upgraded Apache DataFusion to 43.0.0

Compaction:
- Parallelised sending compaction jobs in batches across instances of a new lambda
  - Creation of batches is now separate from creation of individual jobs to be run on tasks
  - Can now create over 100,000 compaction jobs per scheduled invocation
- Reduced duplication of unnecessary compaction runs by pre-validating jobs before sending
- Added configuration of a limit per Sleeper table for the number of compaction jobs created per scheduled invocation
- Improved estimates when scaling EC2 instances to run compaction tasks
  - Determines available CPU and memory based on EC2 instance type
  - Added a configurable overhead to avoid slowdown due to overprovisioning

Deployment:
- Improved handling of cases where AWS account concurrency limit may be approached
  - Defaulted most lambdas to a maximum concurrency of 10 instances
  - Defaulted reserved concurrency for state store committer lambda to 10 instances
- Increased default memory requirement for lambdas that work with Sleeper table state

Reporting:
- Compaction jobs only show as created once they've been sent from a batch

Documentation:
- Reorganised documentation of scripts & clients
- Documented issue with compaction on LocalStack

Build:
- Automated checking Maven dependencies are included in the NOTICES file

System tests:
- Removed DynamoDB state store implementation from nightly system test suite
- Some improvements to test isolation and preparation for concurrent execution
- Enabled some scheduled rules in system tests that are normally enabled in a real system

Bugfixes:
- Fixed connecting to an existing deployment with `sleeper environment add`, removed use of old CDK output format
- Fixed deployment with reporting status stores disabled
- Fixed compaction with DataFusion generating invalid sketches for integer and long type row keys
- Fixed bulk import on EKS incorrectly using Netty Arrow implementation


## Version 0.26.0

### 12th November, 2024

This includes upgrades to Java, EMR, Spark and the AWS SDK, and improvements to the deployment process.

Upgrades:
- Fully upgraded from Java 11 to 17
- Upgraded AWS EMR to 7.2.0
- Upgraded Apache Spark to 3.5.1
- Upgraded a number of AWS clients to Java SDK v2
  - Kept some back to avoid breaking size limit of lambdas including the v1 SDK from Hadoop
  - We use the Hadoop S3 integration to read/write Parquet files
  - Prepared for further upgrades when EMR moves to a version of Hadoop using SDK v2

Compaction:
- Made it optional to wait for input files to be assigned to a compaction before beginning a job

Bulk import:
- Added logging via CloudWatch in bulk import on EKS

State store:
- Added ability to configure timeout of snapshot creation lambda
- Changed configuration of snapshot creation frequency from minutes to seconds
- Improved speed of reading transactions for files with many references

Deployment:
- Added ability to remove an optional stack and then redeploy it
  - Log groups are retained and kept under management of the CDK separately
- Added an option to deploy all lambdas in Docker containers
- Added ability to deploy a Sleeper instance with no tables
- Added ability to deploy a Sleeper instance with no optional stacks enabled
- Adjustments for further control of log retention & permissions settings
  - Replaced built-in CDK S3 object autodelete with a custom lambda
- Added encryption of EMR EBS volumes
- Added instance properties to set encryption keys in Athena and EMR
- Automation in `sleeper environment` deployment
  - Automated setup of nightly system tests
  - Automatic start and shutdown of EC2 instances

Reporting:
- Added information to partitions status report
  - Counts of files assigned to jobs
  - Estimates of records on a partition if all files were compacted down the tree
- Added percentiles to statistics in compaction jobs status report

Documentation:
- Added an overview of dependency conflicts
- Added missing Javadoc to the configuration module
- Further design for PostgreSQL state store
- Documented supported operations on Sleeper tables

CLI:
- Improved output when CLI fails due to missing Docker images

System tests:
- Added a template to override properties during JUnit-based system tests
- Added system tests for:
  - Transaction log snapshot creation
  - Compaction performance with Apache DataFusion
- Allowed running deployAll system test without initially writing any data

Bugfixes:
- Fixed deleting jars bucket during tear down
- Fixed memory overhead default value to run expected number of executors in bulk import jobs
- Prevented a case where compaction on EC2 occasionally did not deploy as a needed permission was deployed after the autoscaling group
- Avoided retrying invalid compaction jobs where the file references have been reassigned or deleted
- Avoided retrying compaction jobs for a Sleeper table which no longer exists
- Fixed deploying an instance without checking for endpoints in the VPC
- Fixed garbage collection deleting too many files to fit in an SQS message


## Version 0.25.0

### 19th September, 2024

This includes improvements to the transaction log state store implementation, and stabilisation of accelerated
compactions with Apache DataFusion.

State store:
- Asynchronous commit enabled by default for transaction log state store
  - Routes state store updates to a single lambda instance per Sleeper table
  - Avoids throughput reduction due to contention
- Asynchronous commit can be enabled/disabled per table, per update type
- Added asynchronous commit for remaining state store update types
  - Assigning input files to a compaction job
  - Partition splitting
  - Garbage collection
- Asynchronous commit of state store updates too big to fit in an SQS message
  - Stored in S3
- Removed the need to check transaction log DynamoDB table between every update in the committer lambda
- Converted state store commit queue to high throughput FIFO

Compaction:
- Added a limit to the number of compaction jobs created per lambda invocation
- Improved speed of compaction job creation, the rate at which jobs can be created per Sleeper table
- Increased the default delay of retrying a failed compaction job

Reporting:
- Added retry counts in summaries of ingest & compaction job reports
- Added input file assignment to compaction jobs reports
  - Status updates & times
  - Statistics of delay between creation and file assignment

Monitoring:
- Renamed metrics for files in a Sleeper table to distinguish files from references

Deployment:
- Added optional limits for concurrency of lambdas that scale per Sleeper table
- Added optional limits for concurrency of partition splitting
- Added property to set timeout for garbage collection
- Added validation to property setting optional deployment stacks

Docker CLI:
- Removed versions linked to releases of Sleeper
  - Only latest images are published to GitHub Container Registry
  - Based on develop branch
- Converted to use a non-root user in Docker images
  - Permissions are now preserved in host directories mounted into container

Documentation:
- Updated design of jobs vs tasks, state store vs status store
- Explained system test use of subnets & availability zones

Testing:
- Automated tests of Apache DataFusion accelerated compactions
- Automated tests of throughput of asynchronous commit to state store through a lambda per Sleeper table
- Converted performance tests to run on AWS EC2 rather than Fargate
- Linting & dependency checks for Rust code
- Automated checks for unused Maven dependencies

Bugfixes:
- Closed input files at end of standard ingest
- Added retries during throttling failures when a DynamoDB table is scaling up
  - When waiting for compaction job files to be assigned
  - When committing state store updates
- Fixed cases where failures were not reported to status store when committing a compaction to the state store
- Stopped deploying default optional stacks when property is set to an empty string
- Stopped reporting failed compaction jobs when Sleeper table was deleted

## Version 0.24.0

### 17th July, 2024

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.24.0*

This includes improvements to the transaction log state store implementation, and experimental support for accelerated
compactions.

State store:
- Added a lambda to delete old transactions and snapshots.
  - This is specific to the `DynamoDBTransactionLogStateStore` type.
  - This may reduce the load on the transaction log by reducing the amount of data held.
  - This limits retention of unneeded data.
- Converted state store implementations to store data in Arrow format.
  - This should mean faster loading of snapshots for the transaction log state store, and data for the S3 state store.

Ingest:
- Added an option to add files to the state store asynchronously.
  - Converted the previous handler for committing compaction jobs asynchronously, to also handle adding files.
  - All asynchronous state store updates for each Sleeper table are applied in a single lambda instance.
  - This allows for higher throughput by reducing contention, particularly when using a transaction log.
  - Can be turned on/off separately for ingest, bulk import and compaction.

Compaction:
- Added an option to run compactions using Apache DataFusion instead of Java.
  - This is currently experimental, but allows for much faster compaction on the same hardware.
- Added a property for the number of retries on the compaction job queue.

Reporting:
- Added reporting of state store updates for compaction and ingest.
  - Reports any delay between finishing and committing to the state store for compactions.
  - Reports when files are added partway through an ingest job.
- Added reporting of failures in compaction, bulk import and ingest jobs.

Scripts:
- Added a script to estimate partition split points for a Sleeper table based on a sample of data.

Deployment:
- Adjusted SQS queue names for consistency.

Docker CLI:
- Removed deployment Docker image for deploying a pre-built version of Sleeper (`sleeper deployment`).

Documentation:
- Added missing Javadoc to the state store module.
- Added missing Javadoc to the ingest-core module.

Bugfixes:
- Restored Trino plugin's ability to interact with Sleeper files in S3 via the Hadoop file system.
- Explicitly grants permission for the bulk import starter to add tags to a non-persistent EMR cluster.
- Prevented truncating resource names deployed as part of Sleeper.
- Fixed cases where an ingest or compaction has finished but is still displayed as in progress in the jobs report.
- Prevented cases where compactions could run to completion but be unable to apply in the state store.
  - Compaction tasks now wait for input files to be assigned in the state store before they start a compaction job.

## Version 0.23.0

### 23rd May, 2024

This contains the following improvements:

Tables:

- Updated queues used by scheduled operations to be FIFO queues. This is to ensure only one scheduled action is running at a time for each Sleeper table.

State store:

- Added a new state store type - `DynamoDBTransactionLogStateStore`.
  - This state store intends to improve on update times by only dealing with changes that have happened since the last state. This is an improvement over the `S3StateStore`, which always loads the entire state of the state store, regardless of how little has changed since the last revision.
  - This state store has been made the default state store.
- Data files in S3 are now stored in `data/partition_<id>/` rather than just `partition_<id>`.

Compactions:

- Added a new lambda to commit the results of compaction jobs asynchronously.
- Added a retry to compaction jobs committing in the case where the input files have not yet been assigned to the job.

Deployment

- Added a way to keep query lambdas warm using the optional stack `KeepLambdaWarmStack`.
- Added dashboard error metrics for all dead letter queues.
- Added ability to deploy Sleeper instances without using the `AdministratorAccess` policy.

Documentation
- Added a step in GitHub Actions to fail if Javadoc is missing.
  - Some modules have been suppressed as there is too much to update at once.
- Added missing javadoc in the core module.

System tests:

- Added system tests for compactions running on EC2.
- Added system tests for queries running against a WebSocket.
- Added ability to run multiple ingests in a single system test task.


Bugfixes:

- Fixed an issue where the WebSocket query script failed to print records to the console.
- Fixed an issue where the WebSocket query script failed to run 2 consecutive queries.
- Fixed an issue where CDK would fail to update if there were too many tables in an instance.
- Fixed an issue where the file status report would fail when a file belongs in a partition that no longer exists.
- Fixed an issue where the system tests did not set the Hadoop configuration correctly when loading records in queries.

## Version 0.22.1

### 25th March, 2024

This is a bug-fix release. It contains a fix of the following bug:

- Fixed bug in compaction task starter logic that was introduced in 0.22.0.

## Version 0.22.0

### 22nd March, 2024

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.22.0*

This contains the following improvements:

Tables:

- Increased scalability of creating and running compaction jobs when using multiple tables.
- Increased scalability of partition splitting when using multiple tables.
- Increased scalability of garbage collection when using multiple tables.
- Increased scalability of table metrics when using multiple tables.
- Added ability to delete a table using the script `scripts/deploy/deleteTable.sh`.
- Added ability to rename a table using the script `scripts/deploy/renameTable.sh`.
- Added ability to take a table offline and put a table online using the scripts `scripts/utility/takeTableOffline.sh`
and `scripts/utility/putTableOnline.sh` respectively. Partition splitting and compactions will not be performed on
offline tables, but you will still be able to perform ingests and queries against them.
See the documentation [here](docs/design.md#tables) for more information.

Compaction:

- Added new properties to configure how long compaction tasks will wait for compaction jobs before they terminate.
- Added script to allow you to create compaction tasks manually, even if there are no compaction jobs on the queue
using the script `scripts/utility/startCompactionTasks.sh`.
- Added ability to create compaction jobs for a specific table using the script `scripts/utility/compactAllFiles.sh`.

Ingest:

- Added a new property `INGEST_FILE_WRITING_STRATEGY` to specify how files are created when performing an ingest.

Query:

- Moved the WebSocket API into a new optional stack called `WebSocketQueryStack`.

System tests:

- Added tests for running compactions in parallel, in preparation for the next milestone.

## Version 0.21.0

### 8th February, 2024

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.21.0*

This contains the following improvements:

Compactions:

- The concept of splitting compactions has been removed. More information about how splits are now done can be
  found [here](docs/design.md#compactions).
- Compactions now use references and the partitions they exist in to only read and compact data within that partition.
- File splitting now happens in the compaction job creation lambda, before compaction jobs are created.
- Updated javadoc for `CompactionStrategy` and `LeafStrategy` classes.
- Added script to force creation of compaction jobs, ignoring batch size and strategy - `scripts/utility/compactAllFiles.sh`.

State store:

- Files are now split by storing references to them in the state store. More information about how file references are
  stored can be found [here](docs/design.md#state-store).
- `FileInfo` has been renamed to `FileReference`.
- Renamed several state store methods to reflect new file reference changes.
- Improved logging in the `S3StateStore` update process.
- Improved detail of `FilesStatusReport` record counts.
- New exceptions have been created to reflect specific failures in the state store.

Query:

- The query execution lambda has been split into 2. One lambda is for running the base query, the other handles
  sub-queries.
- Updated `SqsQueryProcessor` to periodically refresh the cache of `QueryExecutor`s.

Tests:

- Realigned `FileReferenceStoreIT` tests with different implementations.
- Improve speed of `DynamoDBStateStoreIT` tests.
- Tidy file assertions in `IngestRecords*IT` tests.

System tests:

- Separated functional system test suite into slow tests to be run nightly, and faster tests to be run any time.
- Added system test for EKS bulk import.
- Added system test for compactions.
- Improved logging in `SQSQueryDriver`.
- Improved file assertion output in partition splitting tests.

Bugfixes:

- Fixed an issue where `QueryCommandLineClient` set the wrong minimum if the user required no minimum.
- Fixed an issue where if the state store update failed after finishing a compaction, files will never be compacted.
- Fixed an issue where the persistent EMR bulk import system test failed because the instance properties were not fully
  reloaded.
- Fixed an issue where system tests could not tear down an empty instance with `instance.properties` file deployed.
- Fixed an issue where system tests would sometimes see old DynamoDB states after clearing table data.
- Fixed an issue where `ManagedPoliciesStack` failed to deploy if no ingest source buckets were set.
- Fixed an issue where `AddTable` would sometimes fail if credentials provider was not set.
- Fixed an issue where compaction jobs could be picked up by a task and finished before the state store assigns the
  input files to the job.
- Fixed an issue where `GarbageCollector` would stop processing files if an` IOException` is thrown when trying to
  delete a file.
- Fixed an issue where the `TableDataStack` failed to deploy if no ingest source buckets were set.
- Fixed an issue where the EMR bulk import performance test failed because it was expecting a running ingest task.
- Fixed an issue where the `S3StateStore` did not throw an exception if all update attempts fail.
- Fixed an issue where running compaction jobs with large numbers of input files could time out.
- Fixed an issue where running the `deployAll` system test would throw an `AccessDeniedException` when trying to access
  the system test bucket.
- Fixed an issue where running the `deployAll` system test would throw an `AccessDeniedException` when trying to access
  the ingest source bucket.

## Version 0.20.0

### 20th November, 2023

*Note: this release contains breaking changes. It is not possible to upgrade from a previous version of Sleeper
to version 0.20.0*

This contains the following improvements:

Tables:

- Tables are now internally referenced by a unique ID assigned upon creation. This is in preparation for
  adding the ability to rename tables in the future.
- Improved support for lots of tables in compaction and ingest status stores by updating the hash key of
  the DynamoDB tables.
- Table related infrastructure is now shared between all tables. The following resources are now only deployed once:
    - Table data bucket.
    - Table metrics lambda.
    - State store.
- Table initialisation is no longer performed by CDK.
    - A new client class `AddTable` is now responsible for initialising tables.
- Added configurable timeout property for `TablePropertiesProvider`.

State store:

- The default state store has been updated to the `S3StateStore`.
- The `minRowKey`, `maxRowKey`, and `rowKeyTypes` fields have been removed from the `FileInfo` class.

Ingest:

- Added instance property to allow setting the S3 upload block size.

Bulk import:

- Added support for overriding spark configuration and platform specification in EMR serverless jobs.
- Added support for setting the initial capacity of the EMR serverless application.
- Added support for enabling EMR Studio by using the optional stack `EmrStudioStack`.

Clients:

- The admin client now respects the `EDITOR` environment variable when updating properties.
- Adding an optional stack in the admin client now uploads docker images if the new stack requires one.

Query:

- Validation failures for queries are now recorded in the `DynamoDBQueryTracker`.
- Added client to view status of query tracker in `scripts/utility/queryTrackerReport.sh`.
- Removed inheritance relationship between `Query` and `LeafPartitionQuery`.

Tests:

- Added system tests for using the `S3StateStore`.
- System tests now purge relevant SQS queues if a test fails.
- Improved performance of `ingest-runner` module tests.
- Added system tests with many tables in one instance.

Bugfixes:

- Fixed an issue where the python API would not generate unique IDs for each query.
- Fixed an issue where the instance ID length was not being validated correctly.
- Fixed an issue where trying to bulk import using EMR serverless to a table using `S3StateStore` would
  throw a `NullPointerException`.
- Fixed an issue where sending an ingest job with a null file would not report the job as invalid.
- Fixed an issue where the role assumed by tasks in the system test data generation cluster exceeded the maximum size.
- Fixed an issue where the CDK deployment would fail if an ingest source bucket was not set.
- Fixed a conflict between temporary directory paths used by the CLI.

## Version 0.19.0

### 20th September, 2023

This contains the following improvements:

Bulk Import:

- Use official Spark Docker image for bulk import in an EKS Kubernetes cluster
- Added support for EMR Serverless in the ingest batcher

Deployment:

- Added ability to deploy to Docker with LocalStack

Tests:

- Converted all system tests to run through JUnit-based DSL
- Added performance test for ingest
- Added functional system tests for
    - Ingest
    - Queries, SQS and direct
    - Bulk import via persistent EMR cluster
    - Python API
- Added Maven site reports to nightly system test output
- Improved output of Sleeper reports in nightly system tests
- Allow running either functional or performance test suite in nightly system tests
- Improved integration test coverage of ingest and partition splitting

Documentation:

- Documented system tests
- Updated deployment guide
- Updated getting started guide
- Updated release process

Misc:

- Added a utility script to show Parquet file page indexes
- Upgraded to use EMR version 6.13.0 and Spark 3.4.1
- Logging improvements in ingest, compaction, ingest batcher
- Use Python conventions for non-release version numbers in Python code

Bugfixes:

- Ingest batcher can now include any number of files in a batch
- Setting a property to an empty string will now behave the same as not setting it at all
- Admin client can now load properties which were set to an invalid value, and fix them
- Made reports output correctly based on query type when the query type was prompted
- Improved teardown of EMR Serverless to properly stop jobs and application before invoking CDK
- Scripts no longer fail when CDPATH variable is set
- Stopped building unused fat jars
- Stopped tear down and admin client failing when generated directory does not exist
- Prune Docker system in nightly tests to avoid disk filling up with images

## Version 0.18.0

### 10th August, 2023

This contains the following improvements:

Bulk Import:

- Support use of EMR serverless.
- Support use of Graviton instances in bulk import EMR.
- Report on validation status for standard ingest jobs and bulk import jobs.
- Added option to query rejected jobs in the `IngestJobStatusReport`.
- Support use of instance fleets in bulk import EMR.
- Updated default x86 instance types to use m6i equivalents.

Build:

- Converted GitHub Actions to run on pull requests from forks.
- Use Maven site to generate HTML reports on tests and linting failures.

Environment:

- Allow multiple users to access cdk-environment EC2.
- Allow users to load the configuration for an existing deployed environment without redeploying.

Deployment:

- Added ability to deploy to multiple subnets.
- Split properties templating from the deployment process, allowing you to specify your own configuration file
  while still defaulting to the templates if a configuration file is not provided.
- Added retry and wait for running ECS tasks when capacity is unavailable.
- Updated performance test documentation.

Tests:

- Remove irrelevant properties from system test configurations.
- Created a JUnit test framework for system tests.
- Converted ingest batcher system test to use new JUnit test framework.

Documentation:

- Added high-level Sleeper design diagram.
- Added details on how to contribute and sign the CLA [here](CONTRIBUTING.md).

Misc:

- Split user defined instance property declarations by property groups.
- Added issue and pull request templates.
- Added VSCode configuration files.
- Update and manage several dependencies to resolve CVEs found by dependency check.
- Added a way to visualise internal dependencies between Maven modules.
- Added a property to force reload the configuration whenever a Lambda is executed.

Bugfixes:

- Fixed an issue where files under directories were not counted correctly in `IngestJobStatusReport`.
- Raised timeout for system tests when waiting for lambdas to run.
- Fixed an issue where the jars bucket failed to tear down because it was not empty during the tearDown process.
- Raised timeout for Lambda starting bulk import jobs
- Stopped Lambda starting bulk import jobs processing multiple jobs at once.
- Fixed an issue where submitting a bulk import job twice with the same ID twice would overwrite the first one.
- Fixed issues where passing one CDK parameter into the environment CLI commands would ignore the parameter.
- Fixed an issue where if a stack failed to delete during the tear down process, it would keep waiting for the
  state to update until it timed out.
- Stopped Docker CLI wrapping terminal commands onto the same line.

## Version 0.17.0

### 9th June, 2023

This contains the following improvements:

Ingest batcher:

- Added a new system for batching files into ingest jobs. See [docs/usage/ingest.md](./docs/usage/ingest.md)
  and [docs/design.md](./docs/design.md) for more information.

Bulk Import:

- Upgrade EMR version to 6.10.0.
- Upgrade Spark version to 3.3.1.

Development:

- Added devcontainers support.
- Added a script to regenerate properties templates from property definitions.
- Added OWASP Dependency-Check Maven plugin.

Tests:

- Added a way to automatically run system tests and upload the results to an S3 bucket.
- Increase rate at which Fargate tasks are started in system tests.

Misc:

- Upgrade parquet-mr version to 1.13.0.
- Rename `LINES` to `RECORDS` in reports and throughout the project.
- Update properties templates.

Bugfixes:

- Fixed an issue where ingest tasks reported an ingest rate of NaN when exiting immediately.
- Fixed an issue where the default value for a table property did not display when confirming changes in the admin
  client if the property was unset.
- Fixed an issue where tearing down an instance would fail if the config bucket was empty.

## Version 0.16.0

### 2nd May, 2023

This contains the following improvements:

Trino:

- Added the ability to query Sleeper tables using Trino, see the documentation [here](docs/usage/trino.md). This is an
  experimental feature.

Bulk Import:

- Improve observability of bulk import jobs by including them in ingest job status reports.
- Added table property for minimum leaf partition count. If the minimum is not met, bulk import jobs will not be run.

Scripts:

- Added logging output to `DownloadConfig` class.
- Added ability to define splitpoints file in `deploy.sh`.
- Added runnable class to remove log groups left over from old instances (`CleanUpLogGroups`).

CDK:

- Added the flag `deployPaused` to deploy the system in a paused state.
- Add the tag `InstanceId` to all AWS resources when they are deployed.
- Pre-authenticate the environment EC2 instance with AWS.

Clients:

- Added count of input files to compaction job report.
- For persistent EMR bulk import, report on steps that have not started yet in the ingest status report.
- Avoid loading properties unnecessarily in the admin client.
- Refactor compaction and ingest reports to remove unnecessary wrapping of arguments.

Tests:

- Simplify `compactionPerformance` system test to only perform merge compactions.
- Assert output of `compactionPerformance` system test to detect failures
- Create `partitionSplitting` system test, which do not perform merge compactions and only perform splitting
  compactions.
- Create `bulkImportPerformance` system test, which performs a bulk import and does no merge/splitting compactions.
- Reduce code duplication in Arrow ingest test helpers.
- Introduce test fakes for querying properties and status stores in the admin client and reports.

Bugfixes:

- Fixed issue where the queue estimates sometimes did not update before invoking the compaction task lambda in
  the `compactionPerformance` system test.
- Fixed issue where the `tearDown` script failed if non-persistent EMR clusters were still running.
- Fixed issue where `WaitForGenerateData` was excluding 1 task from checks, causing it to not wait if the number of
  tasks was 1.

## Version 0.15.0

### 30th March, 2023

This contains the following improvements:

Standard ingest:

- Added ability to define multiple source buckets.

Tables:

- Added ability to export partition information to a file.

Scripts:

- Added a script to add a new table to an existing instance of Sleeper (`scripts/deploy/addTable.sh`).
- Added a script to bring an existing instance of Sleeper up to date (`scripts/deploy/deployExisting.sh`).
- Replace the deployment scripts with Java.

Docker CLI:

- Added a builder docker image, to be used inside EC2 to run scripts and Sleeper CLI commands (`sleeper builder`).
- Added deployment docker image to Sleeper CLI for deploying a pre-built version of Sleeper (`sleeper deployment`).
- Added a command to bring the Sleeper CLI up to date (`sleeper cli upgrade`).
- Added support for Apple M1 and other ARM-based processors.

CDK:

- Added a way to run `cdk deploy` from Java.
- Added a way to run `cdk destroy` from Java.
- Add validation for Sleeper version on `cdk deploy` by default.
- Add the Sleeper CLI to the cdk-environment EC2.
- Add versioning for Lambdas, update when code is changed on `cdk deploy`.

Clients:

- Added a "shopping basket" view to the admin client.
    - Viewing and editing properties now brings you to a text editor where you can make changes and save them.
    - Upon saving and leaving the editor, you will be presented with a summary of your changes, and have the
      option to save these changes to S3, return to the editor, or discard the changes.
    - Any validation issues will appear in the summary screen, and prevent you from saving until they are resolved.
- Properties that require a `cdk deploy` are now flagged, and the `cdk deploy` is performed after changing
  any of these properties.
- Properties are now grouped based on their context.
    - You can also filter properties by group in the admin client.
- Descriptions are now displayed above properties in the editor.
- Properties that cannot be changed (either they are system defined or they require redeploying the instance)
  are included in the validation checks when making changes in the editor.
- Added the following status reports to the admin client main menu:
    - Partitions.
    - Files.
    - Compaction jobs & tasks.
    - Ingest jobs & tasks.

Tests:

- Upgrade LocalStack and DynamoDB in Testcontainers tests.

Bugfixes:

- You can now deploy an EC2 environment into an existing VPC.
- The deploy script no longer fails to find a bucket to upload jars to after creating it.
- All records are now loaded for the compaction and ingest reports - some records were missing when there were
  too many records.
- The compaction performance test can now run with more than 100 data generation ECS tasks.
- Added transitive dependency declarations to built Maven artifacts.
- The partitions status report now displays the correct field name for the split field.
- CDK now references bulk import bucket correctly. Previously you could encounter deployment failures when
  switching bulk import stacks.
- Running the `connectToTable.sh` script no longer clear the generated directory if you encounter an AWS auth
  failure (this has been moved to  `scripts/utility/downloadConfig.sh`).
- The compaction performance test no longer fails if a job started before it was reported as created.
- The compaction performance test no longer fails if the partition splitting job queue size updates too slowly.

## Version 0.14.0

### 30th January, 2023

This contains the following improvements:

General code improvements:

- All Java modules have been upgraded to Java 11 and the project can now be built with Java 11 or 17. All
  code executed in lambdas, containers and on EMR now uses Amazon Corretto 11.
- The SleeperProperty enums have been converted into static constants. This will allow additional properties
  to be added to them more easily.
- Upgraded from JUnit 4 to 5.
- Updated versions of many dependencies, including EMR, Spark, Hadoop.

Compactions:

- The lambda that creates more ECS tasks to run compactions previously scaled up too quickly as the calculation
  of the number of tasks currently running ignored pending tasks. This meant that occasionally tasks would start
  up and find they had no work to do.

Standard ingest:

- Fixed bug where the asynchronous file uploader could fail if a file was greater than 5GB.
- Split ingest modules into submodules so that code needed for lambda to start jobs is smaller.

System tests:

- Made system tests more deterministic by explicitly triggering compactions.

Clients:

- Reports now report durations in human-readable format.

Docker CLI:

- Added a CLI for setting up an environment to deploy Sleeper
- Uploaded an image for deploying a fixed, built version of Sleeper to be used in the future

## Version 0.13.0

### 6th January, 2023

This contains the following improvements:

General code improvements:

- The various compaction related modules are now all submodules of one parent compaction module.
- Simplified the names of Cloudwatch log groups.

Standard ingest:

- Refactored standard ingest code to simplify it and make it easier to use.
- Observability of ingest jobs: it is now possible to see the status of ingest jobs (i.e. whether they are queued,
  in progress, finished) and how long they took to run.
- Fixed bug where standard ingest would fail if it needed to upload a file greater than 5GB to S3. This was done
  by replacing the use of put object with transfer manager.
- The minimum part size to be used for uploads is now configurable and defaults to 128MB.
- Changed the default value of `sleeper.ingest.arrow.max.local.store.bytes` from 16GB to 2GB to reduce the latency
  before data is uploaded to S3.
- Various integration tests were converted to unit tests to speed up the build process.

Bulk import:

- Added new Dataframe based approach to bulk import that uses a custom partitioner so that Spark partitions the
  data according to Sleeper's leaf partitions. The data is then sorted within those partitions. This avoids the
  global sort required by the other Dataframe based approach, and means there is one fewer pass through the data
  to be loaded. This reduced the time of a test bulk import job from 24 to 14 minutes.
- EBS storage can be configured for EMR clusters created for bulk import jobs.
- Bumped default EMR version to 6.8.0 and Spark version to 3.3.0.

Compactions:

- Compactions can now be run on Graviton Fargate containers.

Scripts:

- The script to report information about the partitions now reports more detailed information about the number of
  elements in a partition and whether it needs splitting.
- System test script reports elapsed time.

Build:

- Various improvments to github actions reliability.
- Created a Docker image that can be used to deploy Sleeper. This avoids the user needing to install multiple tools
  locally.

## Version 0.12.0

### 20th October, 2022

This contains the following improvements:

General code improvements:

- Added spotbugs.
- Added checkstyle.
- GitHub actions are now used for CI.
- Builders added to the Java BulkImportJob, CompactionJob, FileInfo, Partition, Query and Schema classes.
- Use AssertJ for test assertions, and enforce that this is used instead of Junit assertions.

Core:

- Improved testing of RangeCanonicaliser.
- Schema now checks that field names are unique.
- Top level pom now specifies source encoding.
- A UUID is now always used for the name of a partition.

Queries:

- SqsQueryProcessorLambda now allows the number of threads in the executor service to be configured.

Compactions:

- Recording of the status of compaction jobs in DynamoDB, with scripts to enable querying of the status of a job or all
  jobs.
- Recording of the status of compaction ECS tasks in DynamoDB, with scripts to enable querying of the status of a task
  or all tasks.
- Various integration tests converted to unit tests to speed up build process.
- Fixed error in `DeleteMessageAction` log message.

Bulk imports:

- Persistent EMR bulk import stack now uses a lambda to submit an EMR step to the cluster to run the bulk import job.
  The job is written
  to a file in S3 in the bulk import logs bucket.
- The default class to use for bulk imports can now be configured as an instance property.
- `spark.sql.shuffle.partitions` option is now set on Spark bulk import jobs.
- The Spark properties used across the EMR and persistent EMR stacks are now consistent.
- EMR clusters used in the (non-persistent) EMR stack now have the security group provided by the user added to allow
  ssh into the master.
- Bulk import stacks now always create a logs bucket.

State store:

- DynamoDB and S3 state stores refactored into smaller classes.

Ingest:

- Default value of `sleeper.ingest.arrow.working.buffer.bytes` has been increased to 256MB.
- Improved logging in `ArrowRecordBatchBase`.
- The documentation for the `sleeper.ingest.arrow.max.single.write.to.file.bytes` parameter in the example instance
  properties
  file was incorrectly described.
- The Arrow-based record batching approach now supports schemas with maps and lists.
- The `IngestCoordinator` class no longer makes an unnecessary request to list the partitions.

CDK:

- Added CDK stack to create an EC2 instance that can be used to deploy Sleeper from.
- Added optional instance property that allows a tag name to be provided that will be used to tag the different stacks
  with the tag name.
- The topic stack now checks that the email address provided is not the empty string.

Scripts:

- Added a script to regenerate the `generated` directory used in scripts.
- Files of split points added to system-test scripts directory to allow testing with different numbers of partitions.
- Fixed incorrect message in scripts that upload Docker images.
- Files status report script prints out number of records in a human readable form.
- Fixed issue with use of `declare -A` in scripts that only worked on bash version 4 and later.
- Fixed issue with use of `sed -i` that causes deploy scripts to fail on Macs.

Python API:

- Bulk import class name can now be configured when submitting a bulk import job from Python.
- Fixed bug in `create_batch_writer` method.

Documentation:

- Added note about CloudWatch metrics stack.
- Fixed various minor formatting issues.
- Improved documentation of bulk import process.
- Clarified required versions of command-line dependencies such as Maven, Java, etc.
- Corrected error in bulk import key pair property name in docs and `example/full/instance.properties`.
- Clarified documentation on `cdk bootstrap` process.

## Version 0.11.0

### 20th June, 2022

First public release.
