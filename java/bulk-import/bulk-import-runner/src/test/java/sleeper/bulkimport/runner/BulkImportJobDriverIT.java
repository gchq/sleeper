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
package sleeper.bulkimport.runner;

import com.google.common.collect.Lists;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.spark.api.java.Optional;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import sleeper.bulkimport.core.job.BulkImportJob;
import sleeper.bulkimport.runner.dataframe.BulkImportJobDataframeDriver;
import sleeper.bulkimport.runner.dataframelocalsort.BulkImportDataframeLocalSortDriver;
import sleeper.bulkimport.runner.partitions.BulkImportPartitionsStrategies;
import sleeper.bulkimport.runner.rdd.BulkImportJobRDDDriver;
import sleeper.bulkimport.runner.sketches.GenerateSketchesDriver;
import sleeper.core.partition.Partition;
import sleeper.core.partition.PartitionTree;
import sleeper.core.partition.PartitionsFromSplitPoints;
import sleeper.core.properties.instance.InstanceProperties;
import sleeper.core.properties.model.BulkImportPartitionsStrategyType;
import sleeper.core.properties.table.TableProperties;
import sleeper.core.properties.table.TablePropertiesProvider;
import sleeper.core.properties.table.TablePropertiesStore;
import sleeper.core.properties.testutils.InMemoryTableProperties;
import sleeper.core.row.Row;
import sleeper.core.row.RowComparator;
import sleeper.core.schema.Field;
import sleeper.core.schema.Schema;
import sleeper.core.schema.type.ByteArrayType;
import sleeper.core.schema.type.IntType;
import sleeper.core.schema.type.ListType;
import sleeper.core.schema.type.LongType;
import sleeper.core.schema.type.MapType;
import sleeper.core.schema.type.PrimitiveType;
import sleeper.core.schema.type.StringType;
import sleeper.core.statestore.FileReference;
import sleeper.core.statestore.StateStore;
import sleeper.core.statestore.StateStoreProvider;
import sleeper.core.statestore.commit.StateStoreCommitRequest;
import sleeper.core.statestore.testutils.InMemoryTransactionLogStateStore;
import sleeper.core.statestore.testutils.InMemoryTransactionLogsPerTable;
import sleeper.core.tracker.ingest.job.InMemoryIngestJobTracker;
import sleeper.core.tracker.ingest.job.IngestJobTracker;
import sleeper.ingest.core.job.IngestJob;
import sleeper.parquet.row.ParquetRowReaderFactory;
import sleeper.parquet.row.ParquetRowWriterFactory;
import sleeper.sketches.store.LocalFileSystemSketchesStore;
import sleeper.sketches.store.SketchesStore;
import sleeper.sketches.testutils.SketchesDeciles;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.BULK_IMPORT_BUCKET;
import static sleeper.core.properties.instance.CdkDefinedInstanceProperty.DATA_BUCKET;
import static sleeper.core.properties.instance.CommonProperty.FILE_SYSTEM;
import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_MIN_LEAF_PARTITION_COUNT;
import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET;
import static sleeper.core.properties.table.TableProperty.BULK_IMPORT_PARTITIONS_STRATEGY;
import static sleeper.core.properties.table.TableProperty.PARTITION_SPLIT_MIN_ROWS;
import static sleeper.core.properties.table.TableProperty.TABLE_ID;
import static sleeper.core.properties.table.TableProperty.TABLE_NAME;
import static sleeper.core.properties.testutils.InstancePropertiesTestHelper.createTestInstanceProperties;
import static sleeper.core.properties.testutils.TablePropertiesTestHelper.createTestTableProperties;
import static sleeper.core.statestore.testutils.StateStoreUpdatesWrapper.update;
import static sleeper.core.testutils.SupplierTestHelper.supplyNumberedIdsWithPrefix;
import static sleeper.core.tracker.ingest.job.IngestJobStatusTestData.ingestFinishedStatus;
import static sleeper.core.tracker.job.run.JobRunSummaryTestHelper.summary;
import static sleeper.core.tracker.job.run.JobRunTestData.jobRunOnTask;
import static sleeper.ingest.core.job.IngestJobStatusFromJobTestData.ingestAcceptedStatus;
import static sleeper.ingest.core.job.IngestJobStatusFromJobTestData.ingestJobStatus;
import static sleeper.ingest.core.job.IngestJobStatusFromJobTestData.validatedIngestStartedStatus;

class BulkImportJobDriverIT {

    private static Stream<Named<BulkImportJobRunner>> getBulkImportJobRunners() {
        return Stream.of(
                Named.of("BulkImportJobDataframeDriver",
                        (BulkImportJobRunner) BulkImportJobDataframeDriver::createFileReferences),
                Named.of("BulkImportJobRDDDriver",
                        (BulkImportJobRunner) BulkImportJobRDDDriver::createFileReferences),
                Named.of("BulkImportDataframeLocalSortDriver",
                        (BulkImportJobRunner) BulkImportDataframeLocalSortDriver::createFileReferences));
    }

    private static Stream<Arguments> getStreamOfBulkImportJobRunners() {
        return getBulkImportJobRunners().map(Arguments::of);
    }

    private static Stream<Arguments> getStreamOfBulkImportJobRunnersAndKeyTypes() {
        return getBulkImportJobRunners().flatMap(runner -> Stream.of(
                Arguments.of(runner, Named.of("LongType", new KeyTypeTestData(
                        new LongType(), 1L, 2L))),
                Arguments.of(runner, Named.of("StringType", new KeyTypeTestData(
                        new StringType(), "A", "B"))),
                Arguments.of(runner, Named.of("ByteArrayType", new KeyTypeTestData(
                        new ByteArrayType(), new byte[]{1}, new byte[]{2})))));
    }

    @TempDir
    public java.nio.file.Path tempDir;
    private final Schema schema = getSchema();
    private final IngestJobTracker tracker = new InMemoryIngestJobTracker();
    private final String taskId = "test-bulk-import-spark-cluster";
    private final String jobRunId = "test-run";
    private final Instant validationTime = Instant.parse("2023-04-05T16:00:01Z");
    private final Instant startTime = Instant.parse("2023-04-05T16:01:01Z");
    private final Instant endTime = Instant.parse("2023-04-05T16:01:11Z");
    private final InstanceProperties instanceProperties = createTestInstanceProperties();
    private final TableProperties tableProperties = createTestTableProperties(instanceProperties, schema);
    private final SketchesStore sketchesStore = new LocalFileSystemSketchesStore();
    private final StateStoreProvider stateStoreProvider = InMemoryTransactionLogStateStore.createProvider(instanceProperties, new InMemoryTransactionLogsPerTable());
    private final TablePropertiesStore tablePropertiesStore = InMemoryTableProperties.getStoreReturningExactInstance();
    private final List<StateStoreCommitRequest> sentCommits = new ArrayList<>();
    private String dataDir;

    @BeforeAll
    public static void setSparkProperties() {
        System.setProperty("spark.master", "local");
        System.setProperty("spark.app.name", "bulk import");
    }

    @AfterAll
    public static void clearSparkProperties() {
        System.clearProperty("spark.master");
        System.clearProperty("spark.app.name");
    }

    @BeforeEach
    void setUp() {
        instanceProperties.set(FILE_SYSTEM, "file://");
        instanceProperties.set(DATA_BUCKET, createDir("data"));
        instanceProperties.set(BULK_IMPORT_BUCKET, createDir("bulk-import"));
        dataDir = instanceProperties.get(DATA_BUCKET);

        tableProperties.setNumber(BULK_IMPORT_MIN_LEAF_PARTITION_COUNT, 1);
        tablePropertiesStore.save(tableProperties);
        update(stateStoreProvider.getStateStore(tableProperties)).initialise(tableProperties);
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportDataSinglePartition(BulkImportJobRunner runner) throws Exception {
        // Given
        // - Write some data to be imported
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        List<String> inputFiles = new ArrayList<>();
        inputFiles.add(dataDir + "/import/a.parquet");

        // When
        BulkImportJob job = jobForTable().id("my-job").files(inputFiles).build();
        runJob(runner, job);

        // Then
        List<FileReference> fileReferences = stateStore().getFileReferences();
        assertThat(fileReferences).singleElement().satisfies(fileReference -> {
            assertThat(SketchesDeciles.fromFile(schema, fileReference, sketchesStore))
                    .isEqualTo(SketchesDeciles.builder()
                            .field("key", deciles -> deciles
                                    .min(0).max(99)
                                    .rank(0.1, 10).rank(0.2, 20).rank(0.3, 30)
                                    .rank(0.4, 40).rank(0.5, 50).rank(0.6, 60)
                                    .rank(0.7, 70).rank(0.8, 80).rank(0.9, 90))
                            .build());
        });
        assertThat(readRowsInPartitionTreeOrder()).isEqualTo(sorted(rows));
        IngestJob ingestJob = job.toIngestJob();
        assertThat(tracker.getAllJobs(tableProperties.get(TABLE_ID)))
                .containsExactly(ingestJobStatus(ingestJob, jobRunOnTask(taskId,
                        ingestAcceptedStatus(ingestJob, validationTime),
                        validatedIngestStartedStatus(ingestJob, startTime),
                        ingestFinishedStatus(summary(startTime, endTime, 200, 200), 1))));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunnersAndKeyTypes")
    void shouldImportDataWithSupportedRowAndSortKeyTypes(
            BulkImportJobRunner runner, KeyTypeTestData keyType) throws Exception {
        // Given
        tableProperties.setSchema(getSchemaWithKeyType(keyType.type()));
        update(stateStore()).initialise(tableProperties);
        List<Row> rows = getRows(keyType);
        writeRowsToFile(rows, dataDir + "/import/a.parquet");

        // When
        BulkImportJob job = jobForTable().id("my-job")
                .files(List.of(dataDir + "/import/a.parquet")).build();
        runJob(runner, job);

        // Then
        assertThat(readRowsInPartitionTreeOrder()).isEqualTo(sorted(rows));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportDataSinglePartitionIdenticalRowKeyDifferentSortKeys(BulkImportJobRunner runner) throws Exception {
        // Given
        // - Write some data to be imported
        List<Row> rows = getRowsIdenticalRowKey();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        List<String> inputFiles = new ArrayList<>();
        inputFiles.add(dataDir + "/import/a.parquet");

        // When
        BulkImportJob job = jobForTable().id("my-job").files(inputFiles).build();
        runJob(runner, job);

        // Then
        IngestJob ingestJob = job.toIngestJob();
        assertThat(tracker.getAllJobs(tableProperties.get(TABLE_ID)))
                .containsExactly(ingestJobStatus(ingestJob, jobRunOnTask(taskId,
                        ingestAcceptedStatus(ingestJob, validationTime),
                        validatedIngestStartedStatus(ingestJob, startTime),
                        ingestFinishedStatus(summary(startTime, endTime, 100, 100), 1))));
        assertThat(readRowsInPartitionTreeOrder()).isEqualTo(sorted(rows));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportDataMultiplePartitions(BulkImportJobRunner runner) throws Exception {
        // Given
        // - Write some data to be imported
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        List<String> inputFiles = new ArrayList<>();
        inputFiles.add(dataDir + "/import/a.parquet");
        update(stateStore()).initialise(partitionTreeFromSplitPoints(List.of(50)));

        // When
        BulkImportJob job = jobForTable().id("my-job").files(inputFiles).build();
        runJob(runner, job);

        // Then
        List<Row> leftPartition = rows.stream()
                .filter(row -> ((int) row.get("key")) < 50)
                .collect(Collectors.toList());
        sortRows(leftPartition);
        List<Row> rightPartition = rows.stream()
                .filter(row -> ((int) row.get("key")) >= 50)
                .collect(Collectors.toList());
        sortRows(rightPartition);
        assertThat(stateStore().getFileReferences())
                .extracting(FileReference::getNumberOfRows, this::readRows)
                .containsExactlyInAnyOrder(
                        tuple(100L, leftPartition),
                        tuple(100L, rightPartition));
        IngestJob ingestJob = job.toIngestJob();
        assertThat(tracker.getAllJobs(tableProperties.get(TABLE_ID)))
                .containsExactly(ingestJobStatus(ingestJob, jobRunOnTask(taskId,
                        ingestAcceptedStatus(ingestJob, validationTime),
                        validatedIngestStartedStatus(ingestJob, startTime),
                        ingestFinishedStatus(summary(startTime, endTime, 200, 200), 2))));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportLargeAmountOfDataMultiplePartitions(BulkImportJobRunner runner) throws Exception {
        // Given
        // - Write some data to be imported
        List<Row> rows = getLotsOfRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        List<String> inputFiles = new ArrayList<>();
        inputFiles.add(dataDir + "/import/a.parquet");
        update(stateStore()).initialise(partitionTreeFromSplitPoints(getSplitPointsForLotsOfRows()));

        // When
        BulkImportJob job = jobForTable().id("my-job").files(inputFiles).build();
        runJob(runner, job);

        // Then
        List<FileReference> fileReferences = stateStore().getFileReferences();
        List<Partition> leafPartitions = stateStore().getLeafPartitions();
        for (Partition leaf : leafPartitions) {
            Integer minRowKey = (Integer) leaf.getRegion().getRange(schema.getRowKeyFieldNames().get(0)).getMin();
            if (Integer.MIN_VALUE == minRowKey) {
                continue;
            }
            List<FileReference> relevantFiles = fileReferences.stream()
                    .filter(af -> af.getPartitionId().equals(leaf.getId()))
                    .collect(Collectors.toList());

            long totalRows = relevantFiles.stream()
                    .mapToLong(FileReference::getNumberOfRows)
                    .reduce(Long::sum)
                    .orElseThrow();

            assertThat(totalRows).isEqualTo(2000L);

            relevantFiles.stream()
                    .map(af -> {
                        try {
                            return ParquetRowReaderFactory.parquetRowReaderBuilder(new Path(af.getFilename()), schema).build();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .map(reader -> {
                        List<Row> rowsRead = new ArrayList<>();
                        Row row;
                        try {
                            row = reader.read();
                            while (row != null) {
                                rowsRead.add(row);
                                row = reader.read();
                            }
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }

                        return rowsRead;
                    })
                    .forEach(read -> assertThat(read).isSortedAccordingTo(new RowComparator(getSchema())));
        }
        IngestJob ingestJob = job.toIngestJob();
        assertThat(tracker.getAllJobs(tableProperties.get(TABLE_ID)))
                .containsExactly(ingestJobStatus(ingestJob, jobRunOnTask(taskId,
                        ingestAcceptedStatus(ingestJob, validationTime),
                        validatedIngestStartedStatus(ingestJob, startTime),
                        ingestFinishedStatus(summary(startTime, endTime, 100000, 100000), 50))));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldNotThrowExceptionIfProvidedWithDirectoryWhichContainsParquetAndNonParquetFiles(BulkImportJobRunner runner) throws Exception {
        // Given
        // - Write some data to be imported
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        // - Write a dummy file
        try (BufferedWriter bufferedWriter = new BufferedWriter(new FileWriter(dataDir + "/import/b.txt", StandardCharsets.UTF_8))) {
            bufferedWriter.append("test");
        }

        // When
        BulkImportJob job = jobForTable().id("my-job")
                .files(Lists.newArrayList(dataDir + "/import/")).build();
        runJob(runner, job);

        // Then
        String expectedPartitionId = stateStore().getAllPartitions().get(0).getId();
        assertThat(stateStore().getFileReferences())
                .extracting(FileReference::getNumberOfRows, FileReference::getPartitionId, this::readRows)
                .containsExactly(tuple(200L, expectedPartitionId, sorted(rows)));
        IngestJob ingestJob = job.toIngestJob();
        assertThat(tracker.getAllJobs(tableProperties.get(TABLE_ID)))
                .containsExactly(ingestJobStatus(ingestJob, jobRunOnTask(taskId,
                        ingestAcceptedStatus(ingestJob, validationTime),
                        validatedIngestStartedStatus(ingestJob, startTime),
                        ingestFinishedStatus(summary(startTime, endTime, 200, 200), 1))));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportDataWithNullableValueField(BulkImportJobRunner runner) throws Exception {
        // Given
        tableProperties.setSchema(Schema.builder()
                .rowKeyFields(new Field("key", new IntType()))
                .sortKeyFields(new Field("sort", new LongType()))
                .valueFields(new Field("value", new StringType(), true), new Field("value2", new ByteArrayType(), false))
                .build());
        tableProperties.setNumber(BULK_IMPORT_MIN_LEAF_PARTITION_COUNT, 1);
        update(stateStore()).initialise(tableProperties);
        Row rowWithValue = new Row();
        rowWithValue.put("key", 1);
        rowWithValue.put("sort", 100L);
        rowWithValue.put("value", "hello");
        rowWithValue.put("value2", "hello2".getBytes(StandardCharsets.UTF_8));
        Row rowWithNull = new Row();
        rowWithNull.put("key", 2);
        rowWithNull.put("sort", 0L);
        rowWithNull.put("value", null);
        rowWithNull.put("value2", "not-null".getBytes(StandardCharsets.UTF_8));
        List<Row> rows = List.of(rowWithValue, rowWithNull);
        writeRowsToFile(rows, dataDir + "/import/nullable.parquet");

        // When
        BulkImportJob job = jobForTable().id("nullable-test-job")
                .files(List.of(dataDir + "/import/nullable.parquet"))
                .build();
        runJob(runner, job);

        // Then
        assertThat(readRowsInPartitionTreeOrder()).isEqualTo(sorted(rows));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldPreSplitPartitionsBeforeBulkImport(BulkImportJobRunner runner) throws Exception {
        // Given
        tableProperties.setNumber(BULK_IMPORT_MIN_LEAF_PARTITION_COUNT, 2);
        tableProperties.setNumber(PARTITION_SPLIT_MIN_ROWS, 1);
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        List<String> inputFiles = new ArrayList<>();
        inputFiles.add(dataDir + "/import/a.parquet");

        // When
        BulkImportJob job = jobForTable().id("my-job").files(inputFiles).build();
        runJob(runner, job);

        // Then
        assertThat(stateStore().getFileReferences()).hasSize(2);
        assertThat(new PartitionTree(stateStore().getAllPartitions()).getLeafPartitions()).hasSize(2);
        assertThat(readRowsInPartitionTreeOrder()).isEqualTo(sorted(rows));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportToPartitionsHigherUpTheTree(BulkImportJobRunner runner) throws Exception {
        // Given
        tableProperties.setEnum(BULK_IMPORT_PARTITIONS_STRATEGY, BulkImportPartitionsStrategyType.LEVEL_BY_LEVEL);
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 2);
        tablePropertiesStore.save(tableProperties);
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        PartitionTree tree = partitionTreeFromSplitPoints(List.of(25, 50, 75));
        update(stateStore()).initialise(tree);
        List<String> rootChildIds = tree.getRootPartition().getChildPartitionIds();

        // When
        BulkImportJob job = jobForTable().id("my-job").files(List.of(dataDir + "/import/a.parquet")).build();
        runJob(runner, job);

        // Then
        List<Row> leftPartition = sorted(rows.stream().filter(row -> ((int) row.get("key")) < 50).toList());
        List<Row> rightPartition = sorted(rows.stream().filter(row -> ((int) row.get("key")) >= 50).toList());
        assertThat(tree.getLeafPartitions()).hasSize(4);
        assertThat(stateStore().getFileReferences())
                .extracting(FileReference::getPartitionId, FileReference::getNumberOfRows, this::readRows)
                .containsExactlyInAnyOrder(
                        tuple(rootChildIds.get(0), 100L, leftPartition),
                        tuple(rootChildIds.get(1), 100L, rightPartition));
        assertThat(stateStore().getAllPartitions()).containsExactlyInAnyOrderElementsOf(tree.getAllPartitions());
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportToRootPartitionWhenTargetIsOnePartition(BulkImportJobRunner runner) throws Exception {
        // Given
        tableProperties.setEnum(BULK_IMPORT_PARTITIONS_STRATEGY, BulkImportPartitionsStrategyType.LEVEL_BY_LEVEL);
        tableProperties.setNumber(BULK_IMPORT_PARTITIONS_LEVEL_BY_LEVEL_TARGET, 1);
        tablePropertiesStore.save(tableProperties);
        List<Row> rows = getRows();
        writeRowsToFile(rows, dataDir + "/import/a.parquet");
        PartitionTree tree = partitionTreeFromSplitPoints(List.of(25, 50, 75));
        update(stateStore()).initialise(tree);

        // When
        BulkImportJob job = jobForTable().id("my-job").files(List.of(dataDir + "/import/a.parquet")).build();
        runJob(runner, job);

        // Then
        assertThat(stateStore().getFileReferences())
                .extracting(FileReference::getPartitionId, FileReference::getNumberOfRows, this::readRows)
                .containsExactly(tuple(tree.getRootPartition().getId(), 200L, sorted(rows)));
    }

    @ParameterizedTest
    @MethodSource("getStreamOfBulkImportJobRunners")
    void shouldImportRowsWithByteOf128OrMoreInKeyToPartitionAboveSplitPoint(BulkImportJobRunner runner) throws Exception {
        // Given
        tableProperties.setSchema(getSchemaWithKeyType(new ByteArrayType()));
        update(stateStore()).initialise(partitionTreeFromSplitPoints(List.of(new byte[]{60})));
        Row row10 = byteArrayKeyRow(10, 1);
        Row row30 = byteArrayKeyRow(30, 1);
        Row row110 = byteArrayKeyRow(110, 1);
        Row row130 = byteArrayKeyRow(130, 1);
        Row row200 = byteArrayKeyRow(200, 1);
        Row row250 = byteArrayKeyRow(250, 1);
        writeRowsToFile(List.of(row250, row10, row130, row30, row200, row110), dataDir + "/import/a.parquet");

        // When
        BulkImportJob job = jobForTable().id("my-job")
                .files(List.of(dataDir + "/import/a.parquet")).build();
        runJob(runner, job);

        // Then
        assertThat(stateStore().getFileReferences())
                .extracting(this::readRows)
                .containsExactlyInAnyOrder(
                        List.of(row10, row30),
                        List.of(row110, row130, row200, row250));
    }

    private static Row byteArrayKeyRow(int firstByte, int secondByte) {
        return row(new byte[]{(byte) firstByte, (byte) secondByte}, new byte[]{1}, "value-" + firstByte);
    }

    private List<Row> readRowsInPartitionTreeOrder() {
        StateStore stateStore = stateStore();
        PartitionTree partitions = new PartitionTree(stateStore.getAllPartitions());
        List<FileReference> files = stateStore.getFileReferences();

        // Read files in order of their position in the partition tree.
        // If there's one file per partition, this should result in the rows being fully ordered in the resulting list.
        Map<String, List<FileReference>> partitionIdToFiles = files.stream().collect(groupingBy(FileReference::getPartitionId));
        return partitions.streamLeavesInTreeOrder()
                .map(Partition::getId)
                .flatMap(partitionId -> Optional.ofNullable(partitionIdToFiles.get(partitionId)).orElse(List.of()).stream())
                .flatMap(file -> readRows(file).stream())
                .toList();
    }

    private List<Row> readRows(FileReference file) {
        try (ParquetReader<Row> reader = ParquetRowReaderFactory.parquetRowReaderBuilder(
                new Path(file.getFilename()), tableProperties.getSchema()).build()) {
            List<Row> readRows = new ArrayList<>();
            Row row = reader.read();
            while (null != row) {
                readRows.add(new Row(row));
                row = reader.read();
            }
            return readRows;
        } catch (IOException e) {
            throw new RuntimeException("Failed reading rows", e);
        }
    }

    private void sortRows(List<Row> rows) {
        RowComparator rowComparator = new RowComparator(tableProperties.getSchema());
        rows.sort(rowComparator);
    }

    private List<Row> sorted(List<Row> rows) {
        List<Row> sorted = new ArrayList<>(rows);
        sorted.sort(new RowComparator(tableProperties.getSchema()));
        return sorted;
    }

    private static Schema getSchema() {
        return Schema.builder()
                .rowKeyFields(new Field("key", new IntType()))
                .sortKeyFields(new Field("sort", new LongType()))
                .valueFields(
                        new Field("value1", new StringType()),
                        new Field("value2", new ListType(new IntType())),
                        new Field("value3", new MapType(new StringType(), new LongType())),
                        new Field("value4", new ByteArrayType()))
                .build();
    }

    private static Schema getSchemaWithKeyType(PrimitiveType keyType) {
        return Schema.builder()
                .rowKeyFields(new Field("key", keyType))
                .sortKeyFields(new Field("sort", keyType))
                .valueFields(new Field("value", new StringType()))
                .build();
    }

    private static List<Row> getRows(KeyTypeTestData keyType) {
        return List.of(
                row(keyType.higherValue(), keyType.higherValue(), "higher key"),
                row(keyType.lowerValue(), keyType.higherValue(), "higher sort"),
                row(keyType.lowerValue(), keyType.lowerValue(), "lower sort"));
    }

    private static Row row(Object key, Object sort, String value) {
        Row row = new Row();
        row.put("key", key);
        row.put("sort", sort);
        row.put("value", value);
        return row;
    }

    private static List<Row> getRows() {
        List<Row> rows = new ArrayList<>(200);
        for (int i = 0; i < 100; i++) {
            Row row = new Row();
            row.put("key", i);
            row.put("sort", (long) i);
            row.put("value1", "" + i);
            row.put("value2", Arrays.asList(1, 2, 3));
            Map<String, Long> map = new HashMap<>();
            map.put("A", 1L);
            row.put("value3", map);
            row.put("value4", ("" + i).getBytes(StandardCharsets.UTF_8));
            rows.add(row);
            // Add row again but with the sort field set to a different value
            Row row2 = new Row(row);
            row2.put("sort", ((long) row.get("sort")) - 1L);
            rows.add(row2);
        }
        Collections.shuffle(rows);
        return rows;
    }

    private static List<Row> getRowsIdenticalRowKey() {
        List<Row> rows = new ArrayList<>(100);
        for (int i = 0; i < 100; i++) {
            Row row = new Row();
            row.put("key", 1);
            row.put("sort", (long) i);
            row.put("value1", "" + i);
            row.put("value2", Arrays.asList(1, 2, 3));
            Map<String, Long> map = new HashMap<>();
            map.put("A", 1L);
            row.put("value3", map);
            row.put("value4", ("" + i).getBytes(StandardCharsets.UTF_8));
            rows.add(row);
        }
        Collections.shuffle(rows);
        return rows;
    }

    private static List<Row> getLotsOfRows() {
        List<Row> rows = new ArrayList<>(100000);
        for (int i = 0; i < 50000; i++) {
            Row row = new Row();
            row.put("key", i);
            row.put("sort", (long) i);
            row.put("value1", "" + i);
            row.put("value2", Arrays.asList(1, 2, 3));
            Map<String, Long> map = new HashMap<>();
            map.put("A", 1L);
            row.put("value3", map);
            row.put("value4", ("" + i).getBytes(StandardCharsets.UTF_8));
            rows.add(row);
            // Add row again but with the sort field set to a different value
            Row row2 = new Row(row);
            row2.put("sort", ((long) row.get("sort")) - 1L);
            rows.add(row2);
        }
        Collections.shuffle(rows);
        return rows;
    }

    private static List<Object> getSplitPointsForLotsOfRows() {
        List<Object> splitPoints = new ArrayList<>();
        for (int i = 0; i < 50000; i++) {
            if (i % 1000 == 0) {
                splitPoints.add(i);
            }
        }
        return splitPoints;
    }

    private void writeRowsToFile(List<Row> rows, String file) throws IllegalArgumentException, IOException {
        ParquetWriter<Row> writer = ParquetRowWriterFactory.createParquetRowWriter(new Path(file), tableProperties.getSchema());
        for (Row row : rows) {
            writer.write(row);
        }
        writer.close();
    }

    private PartitionTree partitionTreeFromSplitPoints(List<Object> splitPoints) {
        return new PartitionTree(new PartitionsFromSplitPoints(tableProperties.getSchema(), splitPoints).construct());
    }

    private StateStore stateStore() {
        return stateStoreProvider.getStateStore(tableProperties);
    }

    private void runJob(BulkImportJobRunner runner, BulkImportJob job) throws Exception {
        tracker.jobValidated(job.toIngestJob().acceptedEventBuilder(validationTime).jobRunId(jobRunId).build());
        TablePropertiesProvider tablePropertiesProvider = new TablePropertiesProvider(instanceProperties, tablePropertiesStore);
        BulkImportJobDriver<BulkImportSparkContext> driver = new BulkImportJobDriver<>(
                BulkImportSparkContext.creator(instanceProperties), GenerateSketchesDriver::generatePartitionIdToSketches,
                BulkImportPartitionsStrategies::forTable, runner.asImporter(),
                tablePropertiesProvider, stateStoreProvider, tracker, sentCommits::add, startAndEndTime(), supplyNumberedIdsWithPrefix("P"));
        driver.run(job, jobRunId, taskId);
    }

    private Supplier<Instant> startAndEndTime() {
        return List.of(startTime, endTime).iterator()::next;
    }

    private BulkImportJob.Builder jobForTable() {
        return BulkImportJob.builder()
                .tableId(tableProperties.get(TABLE_ID))
                .tableName(tableProperties.get(TABLE_NAME));
    }

    private String createDir(String name) {
        java.nio.file.Path path = tempDir.resolve(name);
        try {
            Files.createDirectories(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return path.toString();
    }

    private record KeyTypeTestData(PrimitiveType type, Object lowerValue, Object higherValue) {
    }
}
