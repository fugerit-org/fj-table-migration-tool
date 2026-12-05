package org.fugerit.java.table.migration.tool.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Clob;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.fugerit.java.table.migration.tool.MigrationConfig;
import org.fugerit.java.table.migration.tool.ShrinkConfig;
import org.fugerit.java.table.migration.tool.TableMigrationService;
import org.junit.jupiter.api.Test;

class ShrinkFieldRecordFilterTest {

    @Test
    void shouldTruncateStringsInCutModeForGreaterEqualAndShorterLengths() throws Exception {
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Collections.singletonList("request_body"), 5, ShrinkMode.CUT);

        MigrationRecord longer = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 1).put("REQUEST_BODY", "123456789").put("OTHER", "keep-me").build());
        assertEquals("12345", longer.get("REQUEST_BODY"));
        assertEquals("keep-me", longer.get("OTHER"));

        MigrationRecord exact = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 2).put("REQUEST_BODY", "12345").build());
        assertEquals("12345", exact.get("REQUEST_BODY"));

        MigrationRecord shorter = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 3).put("REQUEST_BODY", "123").build());
        assertEquals("123", shorter.get("REQUEST_BODY"));
    }

    @Test
    void shouldSetNullInIgnoreModeWhenLengthExceedsSizeAndPreserveWhenWithinLimit() throws Exception {
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Collections.singletonList("response_body"), 5, ShrinkMode.IGNORE);
        assertNull(filter.getIgnoreMessage());

        MigrationRecord longer = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 1).put("RESPONSE_BODY", "123456").put("OTHER", "untouched").build());
        assertTrue(longer.containsColumn("RESPONSE_BODY"));
        assertNull(longer.get("RESPONSE_BODY"));
        assertEquals("untouched", longer.get("OTHER"));

        MigrationRecord exact = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 2).put("RESPONSE_BODY", "12345").build());
        assertEquals("12345", exact.get("RESPONSE_BODY"));

        MigrationRecord shorter = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 3).put("RESPONSE_BODY", "12").build());
        assertEquals("12", shorter.get("RESPONSE_BODY"));
    }

    @Test
    void shouldUseConfiguredIgnoreMessageWhenIgnoreModeActivatesForStringAndClob() throws Exception {
        String message = "#ignored because size too big";
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Collections.singletonList("response_body"), 5, ShrinkMode.IGNORE, " " + message + " ");
        assertEquals(message, filter.getIgnoreMessage());

        MigrationRecord longer = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 1).put("RESPONSE_BODY", "123456").put("OTHER", "keep").build());
        assertEquals(message, longer.get("RESPONSE_BODY"));
        assertEquals("keep", longer.get("OTHER"));

        MigrationRecord exact = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 2).put("RESPONSE_BODY", "12345").build());
        assertEquals("12345", exact.get("RESPONSE_BODY"));

        MigrationRecord nullVal = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 3).put("RESPONSE_BODY", null).build());
        assertNull(nullVal.get("RESPONSE_BODY"));

        MigrationRecord emptyVal = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 4).put("RESPONSE_BODY", "").build());
        assertEquals("", emptyVal.get("RESPONSE_BODY"));

        AtomicBoolean clobClosed = new AtomicBoolean(false);
        Clob bigClob = stubClob(trackingReader("0123456789", clobClosed));
        MigrationRecord clobResult = runSingleRecord(filter,
                MigrationRecord.builder().put("ID", 5).put("RESPONSE_BODY", bigClob).build());
        assertEquals(message, clobResult.get("RESPONSE_BODY"));
        assertTrue(clobClosed.get(), "CLOB stream must be closed when ignoreMessage activates");
    }

    @Test
    void shouldProcessMultipleCommaSeparatedFieldsWithWhitespaceAndCaseVariations() throws Exception {
        ShrinkConfig shrinkConfig = ShrinkConfig.builder()
                .enabled(true)
                .fields("  request_body ,  RESPONSE_BODY , , notes  ")
                .maxSize(4)
                .mode(ShrinkMode.CUT)
                .build();
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(shrinkConfig);

        assertEquals(3, filter.getFields().size());
        assertEquals(4, filter.getMaxSize());
        assertEquals(ShrinkMode.CUT, filter.getMode());

        MigrationRecord source = MigrationRecord.builder()
                .put("id", 10L)
                .put("request_body", "ABCDEF")
                .put("response_body", "123456")
                .put("NOTES", "xy")
                .put("UNTOUCHED", "should-stay-full-length")
                .build();

        MigrationRecord output = runSingleRecord(filter, source);
        assertEquals("ABCD", output.get("REQUEST_BODY"));
        assertEquals("1234", output.get("RESPONSE_BODY"));
        assertEquals("xy", output.get("NOTES"));
        assertEquals("should-stay-full-length", output.get("UNTOUCHED"));
        assertEquals(10L, output.get("ID"));
    }

    @Test
    void shouldHandleNullEmptyNonTextAndMissingFieldsSafely() throws Exception {
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Arrays.asList("NULL_COL", "EMPTY_COL", "NUM_COL", "CHAR_SEQ_COL", "MISSING_COL"),
                4,
                ShrinkMode.CUT);

        MigrationRecord source = MigrationRecord.builder()
                .put("NULL_COL", null)
                .put("EMPTY_COL", "")
                .put("NUM_COL", BigDecimal.valueOf(123456789))
                .put("CHAR_SEQ_COL", new StringBuilder("hello-world"))
                .build();

        MigrationRecord output = runSingleRecord(filter, source);
        assertNull(output.get("NULL_COL"));
        assertEquals("", output.get("EMPTY_COL"));
        assertEquals(BigDecimal.valueOf(123456789), output.get("NUM_COL"));
        assertEquals("hell", output.get("CHAR_SEQ_COL"));
        assertFalse(output.containsColumn("MISSING_COL"));
    }

    @Test
    void shouldReadClobValuesSafelyAndAlwaysCloseCharacterStream() throws Exception {
        AtomicBoolean cutClosed = new AtomicBoolean(false);
        Clob longClobCut = stubClob(trackingReader("0123456789ABCDEF", cutClosed));
        ShrinkFieldRecordFilter cutFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 6, ShrinkMode.CUT);
        MigrationRecord cutResult = runSingleRecord(cutFilter,
                MigrationRecord.builder().put("BODY", longClobCut).build());
        assertEquals("012345", cutResult.get("BODY"));
        assertTrue(cutClosed.get(), "CLOB character stream must be closed after CUT read");

        AtomicBoolean ignoreClosed = new AtomicBoolean(false);
        Clob longClobIgnore = stubClob(trackingReader("0123456789", ignoreClosed));
        ShrinkFieldRecordFilter ignoreFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 6, ShrinkMode.IGNORE);
        MigrationRecord ignoreResult = runSingleRecord(ignoreFilter,
                MigrationRecord.builder().put("BODY", longClobIgnore).build());
        assertNull(ignoreResult.get("BODY"));
        assertTrue(ignoreClosed.get(), "CLOB character stream must be closed after IGNORE read");

        AtomicBoolean shortClosed = new AtomicBoolean(false);
        Clob shortClob = stubClob(trackingReader("ok", shortClosed));
        MigrationRecord shortResult = runSingleRecord(ignoreFilter,
                MigrationRecord.builder().put("BODY", shortClob).build());
        assertEquals("ok", shortResult.get("BODY"));
        assertTrue(shortClosed.get(), "CLOB character stream must be closed after short read");

        Clob nullStreamClob = stubClob(null);
        MigrationRecord nullStreamResult = runSingleRecord(cutFilter,
                MigrationRecord.builder().put("BODY", nullStreamClob).build());
        assertNull(nullStreamResult.get("BODY"));

        AtomicBoolean failingClosed = new AtomicBoolean(false);
        Clob failingClob = stubClob(failingReader(failingClosed));
        MigrationRecord failingRec = MigrationRecord.builder().put("BODY", failingClob).build();
        SQLException ex = assertThrows(SQLException.class, () -> runSingleRecord(cutFilter, failingRec));
        assertTrue(ex.getMessage().contains("BODY"));
        assertTrue(failingClosed.get(), "CLOB character stream must be closed even on IOException");
    }

    @Test
    void shouldNormalizeClobSqlTypesForTargetedFieldsOnly() throws Exception {
        Map<String, Integer> sqlTypes = new LinkedHashMap<>();
        sqlTypes.put("REQ_CLOB", Types.CLOB);
        sqlTypes.put("RES_NCLOB", Types.NCLOB);
        sqlTypes.put("OTHER_CLOB", Types.CLOB);

        RecordPipelineContext context = RecordPipelineContext.builder()
                .columnTypes(sqlTypes)
                .build();

        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Arrays.asList("REQ_CLOB", "RES_NCLOB"), 5, ShrinkMode.IGNORE);
        MigrationRecord source = MigrationRecord.builder()
                .put("REQ_CLOB", "123456")
                .put("RES_NCLOB", "123")
                .put("OTHER_CLOB", "123456789")
                .build();

        AtomicReference<MigrationRecord> captured = new AtomicReference<>();
        filter.doFilter(source, context, (rec, ctx) -> {
            captured.set(rec);
            return RecordStatus.PROCESSED;
        });

        assertNotNull(captured.get());
        assertNull(captured.get().get("REQ_CLOB"));
        assertEquals("123", captured.get().get("RES_NCLOB"));
        assertEquals("123456789", captured.get().get("OTHER_CLOB"));
        assertEquals(Integer.valueOf(Types.VARCHAR), context.getColumnTypes().get("REQ_CLOB"));
        assertEquals(Integer.valueOf(Types.NVARCHAR), context.getColumnTypes().get("RES_NCLOB"));
        assertEquals(Integer.valueOf(Types.CLOB), context.getColumnTypes().get("OTHER_CLOB"));
    }

    @Test
    void shouldPassThroughOriginalRecordUnmodifiedWhenNoFieldsConfiguredOrNoChangesNeeded() throws Exception {
        ShrinkFieldRecordFilter emptyFieldsFilter = new ShrinkFieldRecordFilter(
                Collections.emptyList(), 5, ShrinkMode.CUT);
        MigrationRecord source = MigrationRecord.builder().put("BODY", "123456789").build();
        assertSame(source, runSingleRecord(emptyFieldsFilter, source));

        ShrinkFieldRecordFilter cutFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 20, ShrinkMode.CUT);
        assertSame(source, runSingleRecord(cutFilter, source));
    }

    @Test
    void shouldWireShrinkFilterInDefaultPipelineOnlyWhenEnabled() throws Exception {
        MigrationConfig disabledConfig = MigrationConfig.builder()
                .shrinkEnabled(false)
                .shrinkFields("NOTES")
                .shrinkSize(10)
                .build();
        try (RecordPipeline disabledPipeline = TableMigrationService.buildDefaultPipeline(disabledConfig)) {
            assertEquals(1, disabledPipeline.getFilters().size());
            assertInstanceOf(DeleteSourceRecordFilter.class, disabledPipeline.getFilters().get(0));
        }

        MigrationConfig enabledConfig = MigrationConfig.builder()
                .shrinkEnabled(true)
                .shrinkFields(Collections.singletonList("NOTES"))
                .shrinkSize(10)
                .shrinkMode("ignore")
                .shrinkIgnoreMessage("#ignored because size too big")
                .build();
        try (RecordPipeline enabledPipeline = TableMigrationService.buildDefaultPipeline(enabledConfig)) {
            assertEquals(2, enabledPipeline.getFilters().size());
            assertInstanceOf(DeleteSourceRecordFilter.class, enabledPipeline.getFilters().get(0));
            ShrinkFieldRecordFilter shrinkFilter = assertInstanceOf(
                    ShrinkFieldRecordFilter.class, enabledPipeline.getFilters().get(1));
            assertEquals("#ignored because size too big", shrinkFilter.getIgnoreMessage());
        }
    }

    @Test
    void shouldValidateShrinkFilterArgumentsAndModes() {
        List<String> fields = Collections.singletonList("BODY");
        assertThrows(IllegalArgumentException.class, () -> new ShrinkFieldRecordFilter(fields, 0, ShrinkMode.CUT));
        assertThrows(IllegalArgumentException.class, () -> new ShrinkFieldRecordFilter(fields, -5, ShrinkMode.CUT));
        assertThrows(NullPointerException.class, () -> new ShrinkFieldRecordFilter(null));
        assertThrows(IllegalArgumentException.class, () -> ShrinkMode.fromString("truncate"));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString(null));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString("  "));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString(" cut "));
        assertEquals(ShrinkMode.IGNORE, ShrinkMode.fromString("IGNORE"));
    }

    private MigrationRecord runSingleRecord(ShrinkFieldRecordFilter filter, MigrationRecord input)
            throws SQLException {
        List<MigrationRecord> written = new ArrayList<>();
        try (RecordPipeline pipeline = RecordPipeline.builder()
                .addFilter(filter)
                .writer((rec, ctx) -> written.add(rec))
                .build()) {
            RecordStatus status = pipeline.process(input, RecordPipelineContext.builder().build());
            assertEquals(RecordStatus.PROCESSED, status);
        }
        assertEquals(1, written.size());
        return written.get(0);
    }

    private Clob stubClob(Reader reader) {
        return (Clob) Proxy.newProxyInstance(
                Clob.class.getClassLoader(),
                new Class<?>[] { Clob.class },
                (proxy, method, args) -> {
                    if ("getCharacterStream".equals(method.getName())) {
                        return reader;
                    }
                    throw new UnsupportedOperationException("Unexpected Clob method: " + method.getName());
                });
    }

    private Reader trackingReader(String content, AtomicBoolean closedFlag) {
        StringReader delegate = new StringReader(content);
        return new Reader() {
            @Override
            public int read(char[] cbuf, int off, int len) throws IOException {
                return delegate.read(cbuf, off, len);
            }

            @Override
            public void close() {
                closedFlag.set(true);
                delegate.close();
            }
        };
    }

    private Reader failingReader(AtomicBoolean closedFlag) {
        return new Reader() {
            @Override
            public int read(char[] cbuf, int off, int len) throws IOException {
                throw new IOException("Simulated CLOB stream error");
            }

            @Override
            public void close() {
                closedFlag.set(true);
            }
        };
    }

}
