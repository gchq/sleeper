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
package sleeper.spark;

import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.ColumnarToRowExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import scala.Option;
import scala.collection.JavaConverters;

import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.row.Row;
import sleeper.core.schema.type.ByteArray;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.testutils.FixedStateStoreProvider;
import sleeper.core.util.ObjectFactory;
import sleeper.ingest.runner.IngestFactory;
import sleeper.query.core.rowretrieval.QueryPlanner;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.instance.TableDefaultProperty.DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;

/**
 * Creates a local Spark session and a local Sleeper instance to test reading tables with Spark.
 */
public abstract class SleeperTableITBase {
    protected static final String KEY = "key";
    protected static final String SORT = "sort";
    protected static final String INT_VALUE = "intValue";
    protected static final String LONG_VALUE = "longValue";
    protected static final String STRING_VALUE = "stringValue";
    protected static final String BYTES_VALUE = "bytesValue";

    protected static SparkSession spark;

    @TempDir
    public Path tempDir;

    protected final InstanceProperties instanceProperties = createTestInstanceProperties();

    @BeforeAll
    static void startSpark() {
        spark = SparkSession.builder()
                .master("local[2]")
                .appName("sleeper-table-it")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "1")
                .getOrCreate();
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @BeforeEach
    void setUpInstanceProperties() throws Exception {
        instanceProperties.set(DEFAULT_INGEST_PARTITION_FILE_WRITER_TYPE, "direct");
        instanceProperties.set(FILE_SYSTEM, "file://");
        instanceProperties.set(DATA_BUCKET, createTempDirectory(tempDir, null).toString());
    }

    protected Dataset<org.apache.spark.sql.Row> sleeperTable(TableProperties tableProperties, StateStore stateStore) {
        return sleeperTable(instanceProperties, tableProperties, stateStore);
    }

    protected static Dataset<org.apache.spark.sql.Row> sleeperTable(InstanceProperties instanceProperties, TableProperties tableProperties, StateStore stateStore) {
        SleeperTable table = new SleeperTable(instanceProperties, tableProperties,
                new StructTypeFactoryCopy().getStructType(tableProperties.getSchema()), new QueryPlanner(tableProperties, stateStore));
        return Dataset.ofRows(spark, DataSourceV2Relation.create(table, Option.empty(), Option.empty(), CaseInsensitiveStringMap.empty()));
    }

    protected void ingest(TableProperties tableProperties, StateStore stateStore, List<Row> rows) throws Exception {
        ingest(instanceProperties, tempDir, tableProperties, stateStore, rows);
    }

    protected static void ingest(
            InstanceProperties instanceProperties, Path tempDir, TableProperties tableProperties, StateStore stateStore, List<Row> rows) throws Exception {
        IngestFactory factory = IngestFactory.builder()
                .objectFactory(ObjectFactory.noUserJars())
                .localDir(createTempDirectory(tempDir, null).toString())
                .instanceProperties(instanceProperties)
                .stateStoreProvider(FixedStateStoreProvider.singleTable(tableProperties, stateStore))
                .hadoopConfiguration(new Configuration())
                .build();
        factory.ingestFromRowIterator(tableProperties, rows.iterator());
    }

    protected static String key(int i) {
        return String.format("key-%03d", i);
    }

    protected static int index(Row row) {
        return Integer.parseInt(((String) row.get(KEY)).substring("key-".length()));
    }

    protected static String stringValue(int i) {
        return String.format("string-%02d", i % 25);
    }

    protected static byte[] bytes(int i) {
        return ("bytes-" + i).getBytes(StandardCharsets.UTF_8);
    }

    protected static List<List<Object>> expected(List<Row> rows, Predicate<Row> filter, List<String> fields) {
        return rows.stream().filter(filter).map(row -> comparable(row, fields)).toList();
    }

    protected static List<List<Object>> collect(Dataset<org.apache.spark.sql.Row> df, List<String> fields) {
        assertThat(df.columns()).containsExactlyElementsOf(fields);
        return df.collectAsList().stream()
                .map(row -> fields.stream().map(field -> comparable(row.getAs(field))).toList())
                .toList();
    }

    // Reads the number of columnar batches that Spark received from the table when the query was run.
    protected static long numInputBatches(Dataset<org.apache.spark.sql.Row> df) {
        return numInputBatches(df.queryExecution().executedPlan());
    }

    private static long numInputBatches(SparkPlan plan) {
        if (plan instanceof AdaptiveSparkPlanExec) {
            return numInputBatches(((AdaptiveSparkPlanExec) plan).executedPlan());
        }
        long batches = plan instanceof ColumnarToRowExec ? plan.metrics().apply("numInputBatches").value() : 0;
        for (SparkPlan child : JavaConverters.seqAsJavaList(plan.children())) {
            batches += numInputBatches(child);
        }
        return batches;
    }

    protected static List<Object> comparable(Row row, List<String> fields) {
        return fields.stream().map(field -> comparable(row.get(field))).toList();
    }

    private static Object comparable(Object value) {
        if (value instanceof byte[]) {
            return ByteArray.wrap((byte[]) value);
        }
        if (value instanceof scala.collection.Seq) {
            return comparable(JavaConverters.seqAsJavaList((scala.collection.Seq<?>) value));
        }
        if (value instanceof scala.collection.Map) {
            return comparable(JavaConverters.mapAsJavaMap((scala.collection.Map<?, ?>) value));
        }
        if (value instanceof List) {
            return ((List<?>) value).stream().map(SleeperTableITBase::comparable).toList();
        }
        if (value instanceof Map) {
            Map<Object, Object> map = new HashMap<>();
            ((Map<?, ?>) value).forEach((key, mapValue) -> map.put(comparable(key), comparable(mapValue)));
            return map;
        }
        return value;
    }
}
