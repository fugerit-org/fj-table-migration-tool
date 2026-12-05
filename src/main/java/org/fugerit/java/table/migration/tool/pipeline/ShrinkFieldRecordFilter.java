package org.fugerit.java.table.migration.tool.pipeline;

import java.io.IOException;
import java.io.Reader;
import java.sql.Clob;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.fugerit.java.table.migration.tool.ShrinkConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pre-processing {@link RecordFilter} that shrinks or filters oversized text/CLOB field values
 * into size-constrained destination columns before the record is written.
 */
public final class ShrinkFieldRecordFilter implements RecordFilter {

    private static final Logger LOGGER = LoggerFactory.getLogger(ShrinkFieldRecordFilter.class);
    private static final int MAX_BUFFER_SIZE = 4096;

    private final Set<String> fields;
    private final int maxSize;
    private final ShrinkMode mode;
    private final String ignoreMessage;

    public ShrinkFieldRecordFilter(ShrinkConfig shrinkConfig) {
        this(Objects.requireNonNull(shrinkConfig, "shrinkConfig must not be null").getFields(),
                shrinkConfig.getMaxSize(),
                shrinkConfig.getMode(),
                shrinkConfig.getIgnoreMessage());
    }

    public ShrinkFieldRecordFilter(Collection<String> fields, int maxSize, ShrinkMode mode) {
        this(fields, maxSize, mode, null);
    }

    public ShrinkFieldRecordFilter(Collection<String> fields, int maxSize, ShrinkMode mode, String ignoreMessage) {
        if (maxSize <= 0) {
            throw new IllegalArgumentException("maxSize must be greater than zero: " + maxSize);
        }
        this.fields = normalizeFields(fields);
        this.maxSize = maxSize;
        this.mode = mode != null ? mode : ShrinkMode.CUT;
        this.ignoreMessage = normalizeOptional(ignoreMessage);
        LOGGER.info("Initialized ShrinkFieldRecordFilter: fields={}, maxSize={}, mode={}, ignoreMessage={}",
                this.fields, this.maxSize, this.mode, this.ignoreMessage);
    }

    @Override
    public RecordStatus doFilter(MigrationRecord sourceRecord, RecordPipelineContext context, RecordFilterChain chain)
            throws SQLException {
        Objects.requireNonNull(sourceRecord, "sourceRecord must not be null");
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(chain, "chain must not be null");
        if (fields.isEmpty()) {
            return chain.proceed(sourceRecord, context);
        }
        normalizeTargetColumnTypes(context);
        MigrationRecord processedRecord = shrinkRecord(sourceRecord);
        return chain.proceed(processedRecord, context);
    }

    public Set<String> getFields() {
        return fields;
    }

    public int getMaxSize() {
        return maxSize;
    }

    public ShrinkMode getMode() {
        return mode;
    }

    public String getIgnoreMessage() {
        return ignoreMessage;
    }

    private MigrationRecord shrinkRecord(MigrationRecord sourceRecord) throws SQLException {
        Map<String, Object> updatedValues = null;
        for (String field : fields) {
            if (!sourceRecord.containsColumn(field)) {
                continue;
            }
            Object original = sourceRecord.get(field);
            Object evaluated = evaluateField(field, original);
            if (evaluated != original && !Objects.equals(evaluated, original)) {
                if (updatedValues == null) {
                    updatedValues = new LinkedHashMap<>(sourceRecord.asMap());
                }
                updatedValues.put(field, evaluated);
            }
        }
        return updatedValues == null ? sourceRecord : MigrationRecord.of(updatedValues);
    }

    private Object evaluateField(String fieldName, Object value) throws SQLException {
        if (value == null) {
            return null;
        }
        if (value instanceof CharSequence) {
            return applyShrinkPolicy(value.toString());
        }
        if (value instanceof Clob) {
            String extracted = readClobBounded((Clob) value, fieldName);
            return extracted == null ? null : applyShrinkPolicy(extracted);
        }
        return value;
    }

    private String applyShrinkPolicy(String text) {
        if (text.length() <= maxSize) {
            return text;
        }
        return mode == ShrinkMode.CUT ? text.substring(0, maxSize) : ignoreMessage;
    }

    private String readClobBounded(Clob clob, String fieldName) throws SQLException {
        try (Reader reader = clob.getCharacterStream()) {
            if (reader == null) {
                return null;
            }
            return readCharsUpToLimit(reader);
        } catch (IOException ex) {
            throw new SQLException("Failed to read CLOB value for field: " + fieldName, ex);
        }
    }

    private String readCharsUpToLimit(Reader reader) throws IOException {
        int limit = maxSize == Integer.MAX_VALUE ? Integer.MAX_VALUE : maxSize + 1;
        char[] buffer = new char[Math.min(limit, MAX_BUFFER_SIZE)];
        StringBuilder sb = new StringBuilder(Math.min(limit, 256));
        int remaining = limit;
        while (remaining > 0) {
            int toRead = Math.min(buffer.length, remaining);
            int read = reader.read(buffer, 0, toRead);
            if (read < 0) {
                break;
            }
            sb.append(buffer, 0, read);
            remaining -= read;
        }
        return sb.toString();
    }

    private void normalizeTargetColumnTypes(RecordPipelineContext context) {
        Map<String, Integer> types = context.getColumnTypes();
        if (types.isEmpty()) {
            return;
        }
        for (String field : fields) {
            Integer sqlType = types.get(field);
            if (sqlType != null) {
                if (sqlType == Types.CLOB) {
                    context.overrideColumnType(field, Types.VARCHAR);
                } else if (sqlType == Types.NCLOB) {
                    context.overrideColumnType(field, Types.NVARCHAR);
                }
            }
        }
    }

    private static Set<String> normalizeFields(Collection<String> rawFields) {
        if (rawFields == null || rawFields.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> normalized = new LinkedHashSet<>();
        for (String field : rawFields) {
            if (field != null && !field.trim().isEmpty()) {
                normalized.add(MigrationRecord.normalizeKey(field));
            }
        }
        return Collections.unmodifiableSet(normalized);
    }

    private static String normalizeOptional(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        return value.trim();
    }

}
