package org.fugerit.java.table.migration.tool.pipeline;

/**
 * Outcome of processing a single {@link MigrationRecord} through a {@link RecordPipeline}.
 */
public enum RecordStatus {

    /**
     * The record was successfully evaluated, transformed, and written to the destination.
     */
    PROCESSED,

    /**
     * The record was filtered out or skipped and was not written to the destination.
     */
    SKIPPED

}
