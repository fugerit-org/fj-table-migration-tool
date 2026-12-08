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
import java.nio.charset.StandardCharsets;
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

    private static final String EMOJI_GRIN = "\uD83D\uDE00"; // 4-byte UTF-8
    private static final String EMOJI_ROCKET = "\uD83D\uDE80"; // 4-byte UTF-8

    @Test
    void shouldDefaultToBytesUnitAndUtf8CharsetWhenNotConfigured() throws Exception {
        ShrinkConfig defaultConfig = ShrinkConfig.builder()
                .enabled(true)
                .fields("BODY")
                .maxSize(5)
                .build();
        assertEquals(ShrinkUnit.BYTES, defaultConfig.getUnit());
        assertEquals(StandardCharsets.UTF_8, defaultConfig.getCharset());

        ShrinkFieldRecordFilter filterFromConfig = new ShrinkFieldRecordFilter(defaultConfig);
        assertEquals(ShrinkUnit.BYTES, filterFromConfig.getUnit());
        assertEquals(StandardCharsets.UTF_8, filterFromConfig.getCharset());

        ShrinkFieldRecordFilter filterFromCtor = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 5, ShrinkMode.CUT);
        assertEquals(ShrinkUnit.BYTES, filterFromCtor.getUnit());
        assertEquals(StandardCharsets.UTF_8, filterFromCtor.getCharset());

        // "èàèà" is 4 chars (<= 5 chars) but 8 UTF-8 bytes (> 5 bytes): must shrink to "èà" (4 bytes) by default
        MigrationRecord out = runSingleRecord(filterFromConfig,
                MigrationRecord.builder().put("BODY", "\u00E8\u00E0\u00E8\u00E0").build());
        assertEquals("\u00E8\u00E0", out.get("BODY"));
        assertTrue(ShrinkTextUtils.byteLength((String) out.get("BODY"), StandardCharsets.UTF_8) <= 5);
    }

    @Test
    void shouldTruncateMultiByteUtf8StringsSafelyWithinByteLimit() throws Exception {
        ShrinkFieldRecordFilter filter = new ShrinkFieldRecordFilter(
                Collections.singletonList("TEXT"), 8, ShrinkMode.CUT);

        // 2-byte accented Latin (è, à) and Cyrillic (Ж, д)
        String accentedAndCyrillic = "\u00E8\u00E0\u0416\u0434\u00E8"; // 5 chars, 10 bytes
        MigrationRecord out1 = runSingleRecord(filter,
                MigrationRecord.builder().put("TEXT", accentedAndCyrillic).build());
        String val1 = (String) out1.get("TEXT");
        assertEquals("\u00E8\u00E0\u0416\u0434", val1); // 8 bytes
        assertValidUtf8WithinLimit(val1, 8);

        // 3-byte symbols (€, ™) and CJK (中)
        String threeByte = "\u20AC\u2122\u4E2D"; // 3 chars, 9 bytes
        MigrationRecord out2 = runSingleRecord(filter,
                MigrationRecord.builder().put("TEXT", threeByte).build());
        String val2 = (String) out2.get("TEXT");
        assertEquals("\u20AC\u2122", val2); // 6 bytes <= 8
        assertValidUtf8WithinLimit(val2, 8);

        // 4-byte emojis (surrogate pairs)
        String emojis = EMOJI_GRIN + EMOJI_ROCKET + EMOJI_GRIN; // 6 UTF-16 chars, 12 bytes
        MigrationRecord out3 = runSingleRecord(filter,
                MigrationRecord.builder().put("TEXT", emojis).build());
        String val3 = (String) out3.get("TEXT");
        assertEquals(EMOJI_GRIN + EMOJI_ROCKET, val3); // 8 bytes
        assertValidUtf8WithinLimit(val3, 8);
    }

    @Test
    void shouldRetreatCleanlyWhenMultiByteCharacterSpansByteLimitBoundary() throws Exception {
        // 1-byte 'a' + 2-byte 'è' + 3-byte '€' + 4-byte '😀' = 10 bytes total
        String mixed = "a\u00E8\u20AC" + EMOJI_GRIN;

        // Limit 2 splits 'è' (starts at byte 1, ends at byte 3) -> retreats to "a" (1 byte)
        ShrinkFieldRecordFilter limit2 = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 2, ShrinkMode.CUT);
        String res2 = (String) runSingleRecord(limit2, MigrationRecord.builder().put("BODY", mixed).build())
                .get("BODY");
        assertEquals("a", res2);
        assertValidUtf8WithinLimit(res2, 2);

        // Limit 5 splits '€' (starts at byte 3, ends at byte 6) -> retreats to "aè" (3 bytes)
        ShrinkFieldRecordFilter limit5 = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 5, ShrinkMode.CUT);
        String res5 = (String) runSingleRecord(limit5, MigrationRecord.builder().put("BODY", mixed).build())
                .get("BODY");
        assertEquals("a\u00E8", res5);
        assertValidUtf8WithinLimit(res5, 5);

        // Limit 9 splits '😀' (starts at byte 6, ends at byte 10) -> retreats to "aè€" (6 bytes), no half-surrogate
        ShrinkFieldRecordFilter limit9 = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 9, ShrinkMode.CUT);
        String res9 = (String) runSingleRecord(limit9, MigrationRecord.builder().put("BODY", mixed).build())
                .get("BODY");
        assertEquals("a\u00E8\u20AC", res9);
        assertValidUtf8WithinLimit(res9, 9);

        // Limit 1 smaller than leading 4-byte emoji -> retreats cleanly to ""
        ShrinkFieldRecordFilter limit1 = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 1, ShrinkMode.CUT);
        String res1 = (String) runSingleRecord(limit1, MigrationRecord.builder().put("BODY", EMOJI_GRIN).build())
                .get("BODY");
        assertEquals("", res1);
        assertValidUtf8WithinLimit(res1, 1);
    }

    @Test
    void shouldUseCharacterCountLegacyBehaviorWhenUnitIsChars() throws Exception {
        ShrinkConfig charsConfig = ShrinkConfig.builder()
                .enabled(true)
                .fields("BODY")
                .maxSize(5)
                .mode(ShrinkMode.CUT)
                .unit("chars")
                .build();
        ShrinkFieldRecordFilter charsFilter = new ShrinkFieldRecordFilter(charsConfig);
        assertEquals(ShrinkUnit.CHARS, charsFilter.getUnit());

        // 5 accented chars = 5 chars (<= 5) but 10 UTF-8 bytes: preserved untouched in CHARS mode
        String fiveAccented = "\u00E8\u00E0\u00E8\u00E0\u00E8";
        MigrationRecord exactChars = runSingleRecord(charsFilter,
                MigrationRecord.builder().put("BODY", fiveAccented).build());
        assertEquals(fiveAccented, exactChars.get("BODY"));

        // 6 accented chars = 6 chars (> 5): truncated to 5 chars in CHARS mode
        String sixAccented = fiveAccented + "\u00E0";
        MigrationRecord cutChars = runSingleRecord(charsFilter,
                MigrationRecord.builder().put("BODY", sixAccented).build());
        assertEquals(fiveAccented, cutChars.get("BODY"));

        // IGNORE mode with CHARS: 4 accented chars (8 bytes) fits within 5 chars -> preserved
        ShrinkConfig charsIgnoreConfig = ShrinkConfig.builder()
                .enabled(true)
                .fields("BODY")
                .maxSize(5)
                .mode(ShrinkMode.IGNORE)
                .unit(ShrinkUnit.CHARS)
                .build();
        ShrinkFieldRecordFilter charsIgnoreFilter = new ShrinkFieldRecordFilter(charsIgnoreConfig);
        MigrationRecord preserved = runSingleRecord(charsIgnoreFilter,
                MigrationRecord.builder().put("BODY", "\u00E8\u00E0\u00E8\u00E0").build());
        assertEquals("\u00E8\u00E0\u00E8\u00E0", preserved.get("BODY"));
    }

    @Test
    void shouldIgnoreValueInIgnoreModeWhenCharCountFitsButByteCountExceedsLimit() throws Exception {
        // "èàè" has 3 chars (<= 5) but 6 UTF-8 bytes (> 5)
        String multiByteInput = "\u00E8\u00E0\u00E8";
        assertTrue(multiByteInput.length() <= 5);
        assertTrue(multiByteInput.getBytes(StandardCharsets.UTF_8).length > 5);

        ShrinkFieldRecordFilter ignoreNullFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 5, ShrinkMode.IGNORE);
        MigrationRecord ignoredNull = runSingleRecord(ignoreNullFilter,
                MigrationRecord.builder().put("BODY", multiByteInput).build());
        assertTrue(ignoredNull.containsColumn("BODY"));
        assertNull(ignoredNull.get("BODY"));

        String placeholder = "#ignored-byte-overflow";
        ShrinkFieldRecordFilter ignoreMsgFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 5, ShrinkMode.IGNORE, placeholder);
        MigrationRecord ignoredMsg = runSingleRecord(ignoreMsgFilter,
                MigrationRecord.builder().put("BODY", multiByteInput).build());
        assertEquals(placeholder, ignoredMsg.get("BODY"));

        // "èàa" has 3 chars and 5 UTF-8 bytes (== 5): must be preserved
        MigrationRecord exactBytes = runSingleRecord(ignoreNullFilter,
                MigrationRecord.builder().put("BODY", "\u00E8\u00E0a").build());
        assertEquals("\u00E8\u00E0a", exactBytes.get("BODY"));
    }

    @Test
    void shouldSupportCustomCharsetWhenMeasuringAndTruncatingByBytes() throws Exception {
        // In ISO-8859-1, "èàèà" is 4 bytes (fits in 5); in UTF-8 it is 8 bytes (truncated)
        ShrinkConfig latin1Config = ShrinkConfig.builder()
                .enabled(true)
                .fields("BODY")
                .maxSize(5)
                .mode(ShrinkMode.CUT)
                .unit(ShrinkUnit.BYTES)
                .charset("ISO-8859-1")
                .build();
        ShrinkFieldRecordFilter latin1Filter = new ShrinkFieldRecordFilter(latin1Config);
        assertEquals(StandardCharsets.ISO_8859_1, latin1Filter.getCharset());

        MigrationRecord preserved = runSingleRecord(latin1Filter,
                MigrationRecord.builder().put("BODY", "\u00E8\u00E0\u00E8\u00E0").build());
        assertEquals("\u00E8\u00E0\u00E8\u00E0", preserved.get("BODY"));

        MigrationRecord truncated = runSingleRecord(latin1Filter,
                MigrationRecord.builder().put("BODY", "\u00E8\u00E0\u00E8\u00E0\u00E8\u00E0").build());
        assertEquals("\u00E8\u00E0\u00E8\u00E0\u00E8", truncated.get("BODY"));
    }

    @Test
    void shouldHandleMultiByteClobsSafelyInBytesMode() throws Exception {
        // CLOB with 3 ASCII chars + 4-byte emoji = 5 UTF-16 chars, 7 UTF-8 bytes; maxSize = 4 bytes
        AtomicBoolean cutClosed = new AtomicBoolean(false);
        Clob emojiClob = stubClob(trackingReader("AAA" + EMOJI_GRIN + "ZZZ", cutClosed));
        ShrinkFieldRecordFilter cutFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 4, ShrinkMode.CUT);
        MigrationRecord cutResult = runSingleRecord(cutFilter,
                MigrationRecord.builder().put("BODY", emojiClob).build());
        assertEquals("AAA", cutResult.get("BODY"));
        assertValidUtf8WithinLimit((String) cutResult.get("BODY"), 4);
        assertTrue(cutClosed.get(), "CLOB stream must be closed after multi-byte CUT read");

        // CLOB where surrogate pair straddles maxSize+1 char boundary (AAAA + 😀 = 6 chars, maxSize = 4)
        AtomicBoolean boundaryClosed = new AtomicBoolean(false);
        Clob boundaryClob = stubClob(trackingReader("AAAA" + EMOJI_GRIN, boundaryClosed));
        MigrationRecord boundaryResult = runSingleRecord(cutFilter,
                MigrationRecord.builder().put("BODY", boundaryClob).build());
        assertEquals("AAAA", boundaryResult.get("BODY"));
        assertTrue(boundaryClosed.get());

        // IGNORE mode on multi-byte CLOB where char length <= 5 but byte length > 5
        AtomicBoolean ignoreClosed = new AtomicBoolean(false);
        Clob multiByteClob = stubClob(trackingReader("\u00E8\u00E0\u00E8", ignoreClosed));
        ShrinkFieldRecordFilter ignoreFilter = new ShrinkFieldRecordFilter(
                Collections.singletonList("BODY"), 5, ShrinkMode.IGNORE);
        MigrationRecord ignoreResult = runSingleRecord(ignoreFilter,
                MigrationRecord.builder().put("BODY", multiByteClob).build());
        assertNull(ignoreResult.get("BODY"));
        assertTrue(ignoreClosed.get());
    }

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
        assertEquals(ShrinkUnit.BYTES, filter.getUnit());
        assertEquals(StandardCharsets.UTF_8, filter.getCharset());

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
                .shrinkUnit("chars")
                .shrinkCharset("ISO-8859-1")
                .build();
        try (RecordPipeline enabledPipeline = TableMigrationService.buildDefaultPipeline(enabledConfig)) {
            assertEquals(2, enabledPipeline.getFilters().size());
            assertInstanceOf(DeleteSourceRecordFilter.class, enabledPipeline.getFilters().get(0));
            ShrinkFieldRecordFilter shrinkFilter = assertInstanceOf(
                    ShrinkFieldRecordFilter.class, enabledPipeline.getFilters().get(1));
            assertEquals("#ignored because size too big", shrinkFilter.getIgnoreMessage());
            assertEquals(ShrinkUnit.CHARS, shrinkFilter.getUnit());
            assertEquals(StandardCharsets.ISO_8859_1, shrinkFilter.getCharset());
        }
    }

    @Test
    void shouldValidateShrinkFilterArgumentsModesUnitsAndCharsets() {
        List<String> fields = Collections.singletonList("BODY");
        assertThrows(IllegalArgumentException.class, () -> new ShrinkFieldRecordFilter(fields, 0, ShrinkMode.CUT));
        assertThrows(IllegalArgumentException.class, () -> new ShrinkFieldRecordFilter(fields, -5, ShrinkMode.CUT));
        assertThrows(NullPointerException.class, () -> new ShrinkFieldRecordFilter(null));
        assertThrows(IllegalArgumentException.class, () -> ShrinkMode.fromString("truncate"));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString(null));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString("  "));
        assertEquals(ShrinkMode.CUT, ShrinkMode.fromString(" cut "));
        assertEquals(ShrinkMode.IGNORE, ShrinkMode.fromString("IGNORE"));

        assertEquals(ShrinkUnit.BYTES, ShrinkUnit.fromString(null));
        assertEquals(ShrinkUnit.BYTES, ShrinkUnit.fromString("  "));
        assertEquals(ShrinkUnit.BYTES, ShrinkUnit.fromString("bytes"));
        assertEquals(ShrinkUnit.BYTES, ShrinkUnit.fromString(" BYTE "));
        assertEquals(ShrinkUnit.CHARS, ShrinkUnit.fromString("chars"));
        assertEquals(ShrinkUnit.CHARS, ShrinkUnit.fromString("char"));
        assertEquals(ShrinkUnit.CHARS, ShrinkUnit.fromString("CHARACTERS"));
        assertThrows(IllegalArgumentException.class, () -> ShrinkUnit.fromString("codepoints"));

        assertEquals(StandardCharsets.UTF_8, ShrinkConfig.parseCharset(null));
        assertEquals(StandardCharsets.UTF_8, ShrinkConfig.parseCharset("   "));
        assertEquals(StandardCharsets.UTF_8, ShrinkConfig.parseCharset("utf-8"));
        assertEquals(StandardCharsets.ISO_8859_1, ShrinkConfig.parseCharset(" ISO-8859-1 "));
        assertThrows(IllegalArgumentException.class, () -> ShrinkConfig.parseCharset("NOT-A-VALID-CHARSET-999"));
    }

    private static void assertValidUtf8WithinLimit(String value, int maxBytes) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        assertTrue(bytes.length <= maxBytes,
                "Expected UTF-8 byte length <= " + maxBytes + " but was " + bytes.length);
        assertFalse(value.contains("\uFFFD"), "Output must not contain replacement character U+FFFD");
        assertEquals(value, new String(bytes, StandardCharsets.UTF_8), "UTF-8 round-trip must be lossless");
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isHighSurrogate(c)) {
                assertTrue(i + 1 < value.length() && Character.isLowSurrogate(value.charAt(i + 1)),
                        "Unpaired high surrogate at index " + i);
                i++;
            } else {
                assertFalse(Character.isLowSurrogate(c), "Unpaired low surrogate at index " + i);
            }
        }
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
