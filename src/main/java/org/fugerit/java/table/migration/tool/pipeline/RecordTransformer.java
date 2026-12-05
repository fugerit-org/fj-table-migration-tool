package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;

/**
 * Evaluates and transforms a source {@link MigrationRecord} into a destination {@link MigrationRecord}.
 * Returning {@code null} instructs the pipeline to skip the record.
 */
@FunctionalInterface
public interface RecordTransformer {

    /**
     * Transforms the given record.
     *
     * @param record the current record state
     * @param context the pipeline execution context
     * @return the transformed destination record, or {@code null} to skip writing this record
     * @throws SQLException if a database error occurs during evaluation or transformation
     */
    MigrationRecord transform(MigrationRecord record, RecordPipelineContext context) throws SQLException;

    /**
     * Returns an identity transformer that passes records through unchanged.
     */
    static RecordTransformer identity() {
        return (record, context) -> record;
    }

}
