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
package sleeper.arrow;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;

import sleeper.core.iterator.closeable.CloseableIterator;
import sleeper.core.row.Row;

import java.io.IOException;
import java.util.NoSuchElementException;

/**
 * Reads through rows read into memory with Arrow. This is a {@link CloseableIterator} of {@link Row}s, where
 * those rows are read from a {@link ArrowReader}.
 * <p>
 * The rows are read from the file in small batches, which correspond to the small batches that were used when the file
 * was orginally written.
 */
public class RowIteratorFromArrowReader implements CloseableIterator<Row> {
    private final ArrowReader arrowReader;
    private ArrowRowReader batchReader;
    private final boolean orderedRows;
    private int currentRowNumInBatch;

    public RowIteratorFromArrowReader(ArrowReader arrowReader) throws IOException {
        this(arrowReader, false);
    }

    private RowIteratorFromArrowReader(ArrowReader arrowReader, boolean orderedRows) throws IOException {
        this.arrowReader = arrowReader;
        this.orderedRows = orderedRows;
        this.loadNextBatch();
    }

    /**
     * Creates an iterator whose rows hold their fields in the order they are held in the batch. This is used when the
     * fields are not the same as the fields in the schema of the table, e.g. when an SQL query on top of a query
     * returns different fields.
     *
     * @param  arrowReader the reader to read rows from
     * @return             the iterator
     * @throws IOException if there was a failure
     */
    public static RowIteratorFromArrowReader withOrderedRows(ArrowReader arrowReader) throws IOException {
        return new RowIteratorFromArrowReader(arrowReader, true);
    }

    /**
     * Read the next small batch of rows from the source file. Instruct the {@link ArrowReader} to read into its
     * internal {@link VectorSchemaRoot}.
     *
     * @throws IOException if there was a failure reading a batch from the source file
     */
    private void loadNextBatch() throws IOException {
        batchReader = null;
        currentRowNumInBatch = 0;
        // A batch with no rows does not mean there are no more rows, so move on until a batch has rows
        while (arrowReader.loadNextBatch()) {
            VectorSchemaRoot batch = arrowReader.getVectorSchemaRoot();
            if (batch.getRowCount() > 0) {
                ArrowRowReader reader = ArrowRowReader.forBatch(batch, arrowReader);
                batchReader = orderedRows ? reader.withOrderedRows() : reader;
                return;
            }
        }
    }

    @Override
    public boolean hasNext() {
        return batchReader != null;
    }

    @Override
    public Row next() throws NoSuchElementException {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        try {
            // Read the values from the current small batch and use these values to construct a row object.
            Row row = batchReader.readRow(currentRowNumInBatch);
            currentRowNumInBatch++;
            // Load a new batch when this one has been read fully
            if (currentRowNumInBatch >= batchReader.getRowCount()) {
                loadNextBatch();
            }
            return row;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() throws IOException {
        arrowReader.close();
    }
}
