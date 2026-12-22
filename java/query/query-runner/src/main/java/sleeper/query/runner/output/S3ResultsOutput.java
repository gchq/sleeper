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
package sleeper.query.runner.output;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.table.TableProperty;
import sleeper.core.row.Row;
import sleeper.core.schema.Schema;
import sleeper.core.util.LoggedDuration;
import sleeper.parquet.row.ParquetRowWriterFactory;
import sleeper.query.core.model.QueryOrLeafPartitionQuery;
import sleeper.query.core.output.ResultsFileOutput;
import sleeper.query.core.output.ResultsOutputInfo;
import sleeper.query.core.output.ResultsOutputLocation;

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.QUERY_RESULTS_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.instance.QueryProperty.DEFAULT_RESULTS_PAGE_SIZE;
import static sleeper.core.properties.instance.QueryProperty.DEFAULT_RESULTS_ROW_GROUP_SIZE;
import static sleeper.parquet.row.ParquetRowWriterFactory.parquetRowWriterBuilder;

/**
 * A query results output that writes results to Parquet files in an S3 bucket.
 */
public class S3ResultsOutput implements ResultsFileOutput {
    private static final Logger LOGGER = LoggerFactory.getLogger(S3ResultsOutput.class);

    public static final String S3 = "S3";
    public static final String S3_BUCKET = "bucket";
    public static final String COMPRESSION_CODEC = "compressionCodec";
    public static final String ROW_GROUP_SIZE = "rowGroupSize";
    public static final String PAGE_SIZE = "pageSize";
    private final InstanceProperties instanceProperties;
    private final TableProperties tableProperties;
    private final Configuration hadoopConf;
    private final Map<String, String> config;
    private String s3Bucket;
    private final String fileSystem;

    public S3ResultsOutput(InstanceProperties instanceProperties, TableProperties tableProperties, Configuration hadoopConf, Map<String, String> config) {
        this.instanceProperties = instanceProperties;
        this.tableProperties = tableProperties;
        this.hadoopConf = hadoopConf;
        this.config = config;
        this.s3Bucket = config.get(S3_BUCKET);
        if (null == this.s3Bucket) {
            this.s3Bucket = instanceProperties.get(QUERY_RESULTS_BUCKET);
        }
        if (null == this.s3Bucket) {
            throw new IllegalArgumentException("Bucket to output results to cannot be found in either the config or the instance properties");
        }
        this.fileSystem = instanceProperties.get(FILE_SYSTEM);
    }

    @Override
    public ResultsOutputInfo publish(QueryOrLeafPartitionQuery query, CloseableIterator<Row> results) {
        ResultsOutputLocation outputLocation = newOutputLocation(query);
        String outputFile = outputLocation.getLocation();

        LOGGER.info("Opening writer for results of query {} to {}", query.getQueryId(), outputFile);
        long count = 0L;
        try (ParquetWriter<Row> writer = buildParquetWriter(new Path(outputFile), query)) {
            Instant startTime = Instant.now();
            while (results.hasNext()) {
                writer.write(results.next());
                count++;
                if (0 == count % 1_000_000) {
                    LOGGER.info("Wrote {} results", count);
                }
            }
            LoggedDuration duration = LoggedDuration.withFullOutput(startTime, Instant.now());
            double rate = count / duration.getSecondsAsDouble();
            LOGGER.info("Wrote {} rows to {} in {} (rate of {})",
                    count, outputFile, duration, rate);
            return new ResultsOutputInfo(count, Collections.singletonList(outputLocation));
        } catch (RuntimeException | IOException e) {
            LOGGER.error("Exception writing results to S3", e);
            return new ResultsOutputInfo(count, Collections.singletonList(outputLocation), e);
        }
    }

    @Override
    public ResultsOutputLocation newResultsFile(QueryOrLeafPartitionQuery query) {
        if (config.containsKey(ROW_GROUP_SIZE)) {
            // See item 3 of https://github.com/gchq/sleeper/issues/1392
            // The row group size here is in bytes, but a file written directly by DataFusion limits row group size
            // by thw number of rows.
            LOGGER.warn("Results of query {} are written directly to a file, with the maximum rows in a row group set in the Sleeper table. " +
                    "Ignoring setting in the results publisher config: {}", query.getQueryId(), ROW_GROUP_SIZE);
        }
        return newOutputLocation(query);
    }

    @Override
    public TableProperties getResultsFileProperties() {
        String pageSizeFromPublisherConfig = config.get(PAGE_SIZE);
        String defaultPageSizeForResults = instanceProperties.get(DEFAULT_RESULTS_PAGE_SIZE);
        String pageSize = pageSizeFromPublisherConfig != null ? pageSizeFromPublisherConfig : defaultPageSizeForResults;
        String compressionCodecFromPublisherConfig = config.get(COMPRESSION_CODEC);

        TableProperties fileProperties = TableProperties.copyOf(tableProperties);
        fileProperties.set(TableProperty.PAGE_SIZE, pageSize);
        if (compressionCodecFromPublisherConfig != null) {
            fileProperties.set(TableProperty.COMPRESSION_CODEC, compressionCodecFromPublisherConfig);
        }
        return fileProperties;
    }

    private ResultsOutputLocation newOutputLocation(QueryOrLeafPartitionQuery query) {
        return new ResultsOutputLocation("s3", fileSystem + s3Bucket + "/query-" + query.getQueryId() + "/" + UUID.randomUUID() + ".parquet");
    }

    private ParquetWriter<Row> buildParquetWriter(Path path, QueryOrLeafPartitionQuery query) throws IOException {
        String defaultRowGroupSize = instanceProperties.get(DEFAULT_RESULTS_ROW_GROUP_SIZE);
        String defaultPageSize = instanceProperties.get(DEFAULT_RESULTS_PAGE_SIZE);
        ParquetRowWriterFactory.Builder builder = parquetRowWriterBuilder(path, writerSchema(query), tableProperties).withConf(hadoopConf)
                .withRowGroupSize(Long.parseLong(config.getOrDefault(ROW_GROUP_SIZE, defaultRowGroupSize)))
                .withPageSize(Integer.parseInt(config.getOrDefault(PAGE_SIZE, defaultPageSize)));
        Optional.ofNullable(config.get(COMPRESSION_CODEC)).ifPresent(builder::withCompressionCodec);
        return builder.build();
    }

    private Schema writerSchema(QueryOrLeafPartitionQuery query) {
        return query.getProcessingConfig().narrowToRequestedValueFields(tableProperties.getSchema());
    }
}
