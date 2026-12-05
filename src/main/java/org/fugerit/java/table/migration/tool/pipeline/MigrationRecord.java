package org.fugerit.java.table.migration.tool.pipeline;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable representation of a single database record flowing through a {@link RecordPipeline}.
 * Column lookups are case-insensitive (keys are normalized to uppercase).
 */
public final class MigrationRecord {

    private final Map<String, Object> columns;

    private MigrationRecord(Map<String, Object> columns) {
        this.columns = Collections.unmodifiableMap(columns);
    }

    public static MigrationRecord of(Map<String, Object> values) {
        Objects.requireNonNull(values, "values must not be null");
        Map<String, Object> normalized = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : values.entrySet()) {
            normalized.put(normalizeKey(entry.getKey()), entry.getValue());
        }
        return new MigrationRecord(normalized);
    }

    public static Builder builder() {
        return new Builder();
    }

    public Object get(String columnName) {
        return columns.get(normalizeKey(columnName));
    }

    public boolean containsColumn(String columnName) {
        return columns.containsKey(normalizeKey(columnName));
    }

    public Map<String, Object> asMap() {
        return columns;
    }

    /**
     * Returns a new {@link MigrationRecord} with the specified column set to {@code value}.
     */
    public MigrationRecord withColumn(String columnName, Object value) {
        Map<String, Object> copy = new LinkedHashMap<>(columns);
        copy.put(normalizeKey(columnName), value);
        return new MigrationRecord(copy);
    }

    /**
     * Returns a new {@link MigrationRecord} without the specified column.
     */
    public MigrationRecord withoutColumn(String columnName) {
        Map<String, Object> copy = new LinkedHashMap<>(columns);
        copy.remove(normalizeKey(columnName));
        return new MigrationRecord(copy);
    }

    public static String normalizeKey(String columnName) {
        if (columnName == null || columnName.trim().isEmpty()) {
            throw new IllegalArgumentException("columnName must not be null or empty");
        }
        return columnName.trim().toUpperCase(Locale.ROOT);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MigrationRecord)) {
            return false;
        }
        MigrationRecord that = (MigrationRecord) o;
        return Objects.equals(columns, that.columns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(columns);
    }

    @Override
    public String toString() {
        return "MigrationRecord" + columns;
    }

    public static final class Builder {

        private final Map<String, Object> values = new LinkedHashMap<>();

        private Builder() {
        }

        public Builder put(String columnName, Object value) {
            values.put(normalizeKey(columnName), value);
            return this;
        }

        public Builder putAll(Map<String, Object> map) {
            Objects.requireNonNull(map, "map must not be null");
            for (Map.Entry<String, Object> entry : map.entrySet()) {
                put(entry.getKey(), entry.getValue());
            }
            return this;
        }

        public MigrationRecord build() {
            return new MigrationRecord(new LinkedHashMap<>(values));
        }

    }

}
