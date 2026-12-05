package org.fugerit.java.table.migration.tool.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.fugerit.java.core.db.connect.ConnectionFactoryCloseable;
import org.fugerit.java.table.migration.tool.MigrationConfig;
import org.fugerit.java.table.migration.tool.MigrationQueries;
import org.fugerit.java.table.migration.tool.SqlScriptRunner;
import org.fugerit.java.table.migration.tool.TableMigrationApp;
import org.junit.jupiter.api.Test;

class RecordPipelineTest {

    private MigrationConfig newIsolatedConfig() {
        String dbName = "pipeline_test_" + UUID.randomUUID().toString().replace("-", "");
        return MigrationConfig.builder()
                .jdbcUrl("jdbc:h2:mem:" + dbName + ";MODE=Oracle;DB_CLOSE_DELAY=-1")
                .build();
    }

    private MigrationRecord sampleRecord(BigDecimal id, String externalOpId, int httpStatus) {
        return MigrationRecord.builder()
                .put("id", id)
                .put("EXTERNAL_OP_ID", externalOpId)
                .put("TRANSACTION_ID", "TXN-" + id)
                .put("START_TIME", Timestamp.valueOf("2026-01-10 08:15:30"))
                .put("END_TIME", Timestamp.valueOf("2026-01-10 08:15:32"))
                .put("TENANT_ID", 100L)
                .put("OUTCOME_CODE", 0)
                .put("HTTP_URL", "https://api.example.com/v1/test")
                .put("HTTP_METHOD", "POST")
                .put("HTTP_STATUS", httpStatus)
                .put("USERNAME", "tester")
                .put("NOTES", "original-note")
                .put("ERROR_MESSAGE", null)
                .put("ARCHIVE_MODE", 1)
                .put("APP_NAME", "TEST-APP")
                .put("LIB_VERSION", "1.0.0")
                .put("SERVICE_VERSION", "1.0.0")
                .put("OPERATION_TYPE_ID", 500L)
                .build();
    }

    @Test
    void shouldSupportCaseInsensitiveImmutableMigrationRecordOperations() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("id", BigDecimal.ONE);
        raw.put("notes", "hello");

        MigrationRecord record = MigrationRecord.of(raw);
        assertEquals(BigDecimal.ONE, record.get("ID"));
        assertEquals(BigDecimal.ONE, record.get("id"));
        assertTrue(record.containsColumn("NOTES"));
        assertFalse(record.containsColumn("MISSING"));
        assertThrows(UnsupportedOperationException.class, () -> record.asMap().put("X", 1));
        assertThrows(IllegalArgumentException.class, () -> record.get("  "));

        MigrationRecord updated = record.withColumn("notes", "world").withColumn("extra", 42);
        assertEquals("hello", record.get("NOTES"));
        assertEquals("world", updated.get("NOTES"));
        assertEquals(42, updated.get("EXTRA"));
        assertNotEquals(record, updated);

        MigrationRecord stripped = updated.withoutColumn("extra");
        assertFalse(stripped.containsColumn("EXTRA"));
        assertEquals(record.withColumn("notes", "world"), stripped);
        assertEquals(record.withColumn("notes", "world").hashCode(), stripped.hashCode());
        assertTrue(stripped.toString().contains("world"));
    }

    @Test
    void shouldTransformRecordThroughChainedTransformersAndFiltersInOrder() throws Exception {
        List<String> events = new ArrayList<>();
        List<MigrationRecord> written = new ArrayList<>();

        RecordFilter auditFilter = (record, ctx, chain) -> {
            events.add("before-filter-1");
            RecordStatus status = chain.proceed(record, ctx);
            events.add("after-filter-1:" + status);
            return status;
        };
        RecordFilter enrichFilter = (record, ctx, chain) -> {
            events.add("before-filter-2");
            ctx.setAttribute("seen", Boolean.TRUE);
            RecordStatus status = chain.proceed(record.withColumn("USERNAME", "enriched-user"), ctx);
            events.add("after-filter-2:" + status);
            return status;
        };

        RecordTransformer appendNote = (record, ctx) -> record.withColumn("NOTES", record.get("NOTES") + "-v2");

        try (RecordPipeline pipeline = RecordPipeline.builder()
                .addFilters(Arrays.asList(auditFilter, enrichFilter))
                .addTransformers(Arrays.asList(RecordTransformer.identity(), appendNote))
                .writer((record, ctx) -> {
                    events.add("write");
                    written.add(record);
                })
                .build()) {

            RecordPipelineContext context = RecordPipelineContext.builder().build();
            RecordStatus status = pipeline.process(sampleRecord(BigDecimal.ONE, "EXT-1", 200), context);

            assertEquals(RecordStatus.PROCESSED, status);
            assertEquals(Boolean.TRUE, context.getAttribute("seen"));
            assertEquals(1, written.size());
            assertEquals("enriched-user", written.get(0).get("USERNAME"));
            assertEquals("original-note-v2", written.get(0).get("NOTES"));
            assertEquals(Arrays.asList(
                    "before-filter-1",
                    "before-filter-2",
                    "write",
                    "after-filter-2:PROCESSED",
                    "after-filter-1:PROCESSED"), events);
        }
    }

    @Test
    void shouldSkipWriteAndPostProcessingWhenTransformerOrFilterSkipsRecord() throws Exception {
        List<MigrationRecord> written = new ArrayList<>();
        List<RecordStatus> observedStatuses = new ArrayList<>();

        RecordFilter observerFilter = (record, ctx, chain) -> {
            RecordStatus status = chain.proceed(record, ctx);
            observedStatuses.add(status);
            return status;
        };
        RecordFilter statusGateFilter = (record, ctx, chain) -> {
            Integer httpStatus = (Integer) record.get("HTTP_STATUS");
            if (httpStatus != null && httpStatus >= 500) {
                return RecordStatus.SKIPPED;
            }
            return chain.proceed(record, ctx);
        };
        RecordTransformer dropTestUser = (record, ctx) -> "drop-me".equals(record.get("USERNAME")) ? null : record;

        try (RecordPipeline pipeline = RecordPipeline.builder()
                .addFilter(observerFilter)
                .addFilter(statusGateFilter)
                .addTransformer(dropTestUser)
                .writer((record, ctx) -> written.add(record))
                .build()) {

            RecordPipelineContext context = RecordPipelineContext.builder().build();
            assertEquals(RecordStatus.SKIPPED, pipeline.process(sampleRecord(BigDecimal.ONE, "EXT-1", 500), context));
            assertEquals(RecordStatus.SKIPPED,
                    pipeline.process(sampleRecord(BigDecimal.valueOf(2), "EXT-2", 200).withColumn("USERNAME", "drop-me"),
                            context));
            assertEquals(RecordStatus.PROCESSED,
                    pipeline.process(sampleRecord(BigDecimal.valueOf(3), "EXT-3", 200), context));

            assertEquals(1, written.size());
            assertEquals(BigDecimal.valueOf(3), written.get(0).get("ID"));
            assertEquals(Arrays.asList(RecordStatus.SKIPPED, RecordStatus.SKIPPED, RecordStatus.PROCESSED),
                    observedStatuses);
        }
    }

    @Test
    void shouldDeleteSourceRecordImmediatelyUsingDefaultIdKeyAndCustomKey() throws Exception {
        MigrationConfig config = newIsolatedConfig();
        try (ConnectionFactoryCloseable cf = config.createConnectionFactory()) {
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SCHEMA_SCRIPT);
            SqlScriptRunner.executeClasspathScript(cf, TableMigrationApp.SAMPLE_DATA_SCRIPT);

            try (Connection conn = cf.getConnection()) {
                RecordPipelineContext context = RecordPipelineContext.builder()
                        .config(config)
                        .destinationConnection(conn)
                        .batchMode(false)
                        .build();
                assertTrue(context.isSharedDataSource());
                assertFalse(context.isBatchMode());

                DeleteSourceRecordFilter defaultKeyFilter = new DeleteSourceRecordFilter();
                assertEquals("id", defaultKeyFilter.getDeleteKey());
                assertEquals(MigrationQueries.DELETE_SOURCE_SQL, defaultKeyFilter.getDeleteSql());

                try (RecordPipeline defaultKeyPipeline = RecordPipeline.builder()
                        .addFilter(defaultKeyFilter)
                        .writer(new JdbcBatchRecordWriter(MigrationQueries.TABLE_HISTORY))
                        .build()) {
                    MigrationRecord first = sampleRecord(new BigDecimal("10000000000000000001"), "EXT-OP-001", 200);
                    assertEquals(RecordStatus.PROCESSED, defaultKeyPipeline.process(first, context));
                }

                assertEquals(2L, countRows(conn, MigrationQueries.TABLE_SOURCE));
                assertEquals(1L, countRows(conn, MigrationQueries.TABLE_HISTORY));

                DeleteSourceRecordFilter customKeyFilter = new DeleteSourceRecordFilter("EXTERNAL_OP_ID");
                assertEquals("EXTERNAL_OP_ID", customKeyFilter.getDeleteKey());
                assertEquals("DELETE FROM APP_DATA.OPERATION_LOG WHERE EXTERNAL_OP_ID = ?",
                        customKeyFilter.getDeleteSql());

                try (RecordPipeline customKeyPipeline = RecordPipeline.builder()
                        .addFilter(customKeyFilter)
                        .writer(new JdbcBatchRecordWriter(MigrationQueries.TABLE_HISTORY))
                        .build()) {
                    MigrationRecord second = sampleRecord(new BigDecimal("10000000000000000002"), "EXT-OP-002", 422);
                    assertEquals(RecordStatus.PROCESSED, customKeyPipeline.process(second, context));
                }

                assertEquals(1L, countRows(conn, MigrationQueries.TABLE_SOURCE));
                assertEquals(2L, countRows(conn, MigrationQueries.TABLE_HISTORY));
            }
        }
    }

    @Test
    void shouldRejectInvalidDeleteFilterInputsAndMissingOrNullKeys() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> new DeleteSourceRecordFilter("ID; DROP TABLE X"));
        assertThrows(IllegalArgumentException.class, () -> new DeleteSourceRecordFilter("BAD TABLE", "id"));

        DeleteSourceRecordFilter filter = new DeleteSourceRecordFilter("EXTERNAL_OP_ID");
        RecordPipelineContext noConnContext = RecordPipelineContext.builder().batchMode(false).build();

        MigrationRecord missingCol = MigrationRecord.of(Collections.singletonMap("ID", BigDecimal.ONE));
        SQLException missingEx = assertThrows(SQLException.class,
                () -> filter.doFilter(missingCol, noConnContext, (r, c) -> RecordStatus.PROCESSED));
        assertTrue(missingEx.getMessage().contains("EXTERNAL_OP_ID"));

        MigrationRecord nullKey = MigrationRecord.builder().put("EXTERNAL_OP_ID", null).build();
        SQLException nullEx = assertThrows(SQLException.class,
                () -> filter.doFilter(nullKey, noConnContext, (r, c) -> RecordStatus.PROCESSED));
        assertTrue(nullEx.getMessage().contains("null"));

        MigrationRecord validKey = MigrationRecord.builder().put("EXTERNAL_OP_ID", "EXT-999").build();
        SQLException noConnEx = assertThrows(SQLException.class,
                () -> filter.doFilter(validKey, noConnContext, (r, c) -> RecordStatus.PROCESSED));
        assertTrue(noConnEx.getMessage().contains("connection"));
    }

    @Test
    void shouldValidateBatchUpdateCountsCorrectly() throws Exception {
        BatchCountValidator.validate(new int[] { 1, Statement.SUCCESS_NO_INFO, 2 }, 3, "INSERT", 1L);

        assertThrows(SQLException.class, () -> BatchCountValidator.validate(null, 1, "INSERT", 1L));
        assertThrows(SQLException.class, () -> BatchCountValidator.validate(new int[] { 1 }, 2, "INSERT", 1L));
        assertThrows(SQLException.class,
                () -> BatchCountValidator.validate(new int[] { 1, Statement.EXECUTE_FAILED }, 2, "DELETE", 2L));
        assertThrows(SQLException.class, () -> BatchCountValidator.validate(new int[] { 1, 0 }, 2, "DELETE", 2L));
    }

    @Test
    void shouldSuppressSecondaryCloseExceptionsInRecordPipeline() {
        RecordWriter failingWriter = new RecordWriter() {
            @Override
            public void write(MigrationRecord destinationRecord, RecordPipelineContext context) {
                // no-op
            }

            @Override
            public void close() throws SQLException {
                throw new SQLException("writer close failure");
            }
        };
        RecordFilter failingFilter = new RecordFilter() {
            @Override
            public RecordStatus doFilter(MigrationRecord sourceRecord, RecordPipelineContext context,
                    RecordFilterChain chain) throws SQLException {
                return chain.proceed(sourceRecord, context);
            }

            @Override
            public void close() throws SQLException {
                throw new SQLException("filter close failure");
            }
        };

        RecordPipeline pipeline = RecordPipeline.builder()
                .addFilter(failingFilter)
                .writer(failingWriter)
                .build();

        SQLException ex = assertThrows(SQLException.class, pipeline::close);
        assertEquals("writer close failure", ex.getMessage());
        assertEquals(1, ex.getSuppressed().length);
        assertEquals("filter close failure", ex.getSuppressed()[0].getMessage());
        assertNull(RecordPipelineContext.builder().build().getDestinationConnection());
    }

    private long countRows(Connection conn, String tableName) throws SQLException {
        try (Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + tableName)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

}
