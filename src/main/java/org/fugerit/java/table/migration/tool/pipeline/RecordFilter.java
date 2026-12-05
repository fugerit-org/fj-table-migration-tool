package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;

/**
 * Filter applicable to {@link RecordPipeline} record processing operations.
 * Implementations may inspect, reject, enrich, or perform post-processing actions
 * (such as deleting a successfully migrated source record) around {@link RecordFilterChain#proceed}.
 */
@FunctionalInterface
public interface RecordFilter {

    /**
     * Filters or intercepts processing of a single {@link MigrationRecord}.
     */
    RecordStatus doFilter(MigrationRecord sourceRecord, RecordPipelineContext context, RecordFilterChain chain)
            throws SQLException;

    /**
     * Flushes any batched operations accumulated by this filter.
     */
    default void flushBatch(int expectedCount, long batchNumber, RecordPipelineContext context) throws SQLException {
        // No-op by default for non-batching filters.
    }

    /**
     * Releases any underlying resources held by this filter.
     */
    default void close() throws SQLException {
        // No-op by default.
    }

}
