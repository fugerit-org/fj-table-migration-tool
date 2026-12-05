package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;

/**
 * Destination sink responsible for writing transformed {@link MigrationRecord} instances.
 */
@FunctionalInterface
public interface RecordWriter {

    /**
     * Writes (or enqueues in batch mode) a single destination record.
     */
    void write(MigrationRecord destinationRecord, RecordPipelineContext context) throws SQLException;

    /**
     * Flushes any buffered batch statements. Non-batching writers may leave this as a no-op.
     */
    default void flushBatch(int expectedCount, long batchNumber, RecordPipelineContext context) throws SQLException {
        // No-op by default for non-batching writers.
    }

    /**
     * Releases any underlying resources (such as JDBC {@link java.sql.PreparedStatement}s).
     */
    default void close() throws SQLException {
        // No-op by default.
    }

}
