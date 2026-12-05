package org.fugerit.java.table.migration.tool.pipeline;

import java.sql.SQLException;

/**
 * Invocation handle used by a {@link RecordFilter} to pass control to the next filter
 * or to the core transformation and destination write stage of a {@link RecordPipeline}.
 */
@FunctionalInterface
public interface RecordFilterChain {

    RecordStatus proceed(MigrationRecord record, RecordPipelineContext context) throws SQLException;

}
