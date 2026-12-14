Common problems and their solutions
===================================

These instructions will assume you start in the project root directory and Sleeper has been built
(see [the developer guide](developer-guide.md) for how to set that up).

## Out of memory error from standard ingest tasks

Presently the implementation is based on Arrow. Previously it used an array list, and will work differently if that is
used. See details including how to configure this in the documentation
on [row batch types](design/ingest-row-batch-types.md). To change the configuration, use the
administration client described in the [usage guide](usage-guide.md#sleeper-administration-client).


### Arrow implementation

There are several cases that may occur, with different potential solutions adjusting the configuration.

#### Vector of indexes doesn't fit in the working buffer

This can occur when the rows are small enough that when the batch buffer is full, a vector of indexes would be too
long to fit in the working buffer. We need one index for each row to store its position in the sort order. For
example, if each row was a single integer, the vector of indexes would be a similar length to the batch buffer.

If this doesn't fit on its own, an OutOfMemoryException will be thrown when the vector of indexes is allocated. This can
be resolved by expanding the working buffer size and/or reducing the batch buffer size.

If it does fit, it can fill the working buffer enough that an Arrow row batch does not fit, causing errors described
in the section below.

#### Arrow row batch doesn't fit in the working buffer

The size of an Arrow row batch is configured as a number of rows, but this needs to fit in the working buffer,
which is configured as a number of bytes. If these don't relate as expected, this could cause a failure at any time
memory is allocated on the working buffer, either when writing or reading a local file. In both cases we hold one Arrow
row batch at a time in the working buffer.

When writing a local file, the Arrow row batch needs to fit alongside the vector of indexes for the sort order. An
exception can be thrown either when we allocate the row batch, or when we copy row data into the row batch. The
exception thrown is likely to be an OutOfMemoryException.

When reading a local file, Arrow requires some extra memory for the file's metadata. This is also held in the working
buffer. Any exception would come from Arrow. This is unlikely as a file would need to have been written first.

This can be resolved by increasing the size of the working buffer, or reducing the number of rows to write to a local
file at once. It's also possible that this failure can be caused by a large vector of indexes, which could be resolved
by reducing the batch buffer size, also see the section above.

#### One row doesn't fit into the whole batch buffer

This would occur if a single row is very large. An error is thrown when the row is written. This can be resolved
by expanding the batch buffer size. Alternatively, it may be possible to break the rows into more manageable chunks.


### Array list implementation

If standard ingest tasks fail with an out of memory error ("Exception in thread main java.lang.OutOfMemoryError: Java
heap space") then this is likely due to the tasks not being able to store the specified number of rows in memory.
Try reducing the number of rows that will be held in memory. When reducing this parameter it is a good idea to also
reduce the number of rows held on the local disk.

## Out of memory error from the compaction job status report

The compaction job status report can run out of memory for tables with a large number of compaction jobs. It will stop
with "Terminating due to java.lang.OutOfMemoryError: Java heap space".

By default the report reads all the jobs into memory, so that it can set the width of each field in the table to fit
the data. You can avoid this with `--table-widths FIXED`, for example:

```bash
./scripts/report/compactionJobStatusReport.sh ${INSTANCE_ID} ${TABLE_NAME} --all --table-widths FIXED
```

This writes each job as soon as it is read, with a preset width for each field. If a value is longer than its field,
it is written in full, and the rest of that row will be out of line with the table. This only applies to the standard
output format. The JSON format does not hold all the jobs in memory.

Alternatively, you can give the report more memory with the `--jvm-memory` option of the report script, for example:

```bash
./scripts/report/compactionJobStatusReport.sh ${INSTANCE_ID} ${TABLE_NAME} --all --jvm-memory 8g
```

The value is a whole number followed by `m` or `g`. If this is more than the memory currently available, you will be
asked to confirm before the report runs. You can skip this with `--force-memory`.

These options are only available when running the report script directly, not through the administration client.

## Sleeper instance re-creation failures

If you attempt to re-create a Sleeper instance using the same instance ID, but resources have been retained from the previous deployment, the deployment will fail.

The core issue is that the new deployment will attempt to create resources (like S3 buckets or log groups) that still exist from the previous instance, resulting in a "resource already exists" error.

To successfully recreate the instance with the same ID, you must manually ensure a complete cleanup of all remnant resources.

### Configuration when destroying an instance

The CDK deployment process offers two configuration options that can be set prior to deployment, if you wish to delete the deployment and start again:

- Data and Query Buckets: You can configure the deployment to delete the S3 buckets used for tables and query results. This is managed by setting the instance property `sleeper.retain.infra.after.destroy` to false.

- CloudWatch Log Groups: Similarly, you can ensure that the associated log groups are deleted after the deployment is destroyed. This is controlled by settng the instance property `sleeper.retain.logs.after.destroy` to false.

