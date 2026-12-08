package org.fugerit.java.table.migration.tool;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import org.fugerit.java.table.migration.tool.pipeline.MigrationRecord;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkMode;
import org.fugerit.java.table.migration.tool.pipeline.ShrinkUnit;

/**
 * Immutable configuration for the optional {@code db.shrink.*} pipeline filter that truncates
 * or filters oversized text/CLOB values into size-constrained destination columns.
 */
public final class ShrinkConfig {

    public static final boolean DEFAULT_ENABLED = false;
    public static final int DEFAULT_SIZE = 2048;
    public static final ShrinkMode DEFAULT_MODE = ShrinkMode.CUT;
    public static final ShrinkUnit DEFAULT_UNIT = ShrinkUnit.BYTES;
    public static final Charset DEFAULT_CHARSET = StandardCharsets.UTF_8;

    private static final ShrinkConfig DISABLED = builder().build();

    private final boolean enabled;
    private final Set<String> fields;
    private final int maxSize;
    private final ShrinkMode mode;
    private final String ignoreMessage;
    private final ShrinkUnit unit;
    private final Charset charset;

    private ShrinkConfig(Builder builder) {
        this.enabled = builder.enabled;
        this.fields = normalizeFields(builder.fields);
        this.maxSize = requirePositiveSize(builder.maxSize);
        this.mode = builder.mode != null ? builder.mode : DEFAULT_MODE;
        this.ignoreMessage = DataSourceConfig.normalizeOptional(builder.ignoreMessage);
        this.unit = builder.unit != null ? builder.unit : DEFAULT_UNIT;
        this.charset = builder.charset != null ? builder.charset : DEFAULT_CHARSET;
    }

    public static ShrinkConfig disabled() {
        return DISABLED;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Parses a comma-separated list of field names into an ordered, case-normalized (uppercase)
     * immutable set, trimming whitespace and skipping blank entries.
     */
    public static Set<String> parseFields(String rawFields) {
        if (rawFields == null || rawFields.trim().isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> parsed = new LinkedHashSet<>();
        for (String token : rawFields.split(",")) {
            String trimmed = token.trim();
            if (!trimmed.isEmpty()) {
                parsed.add(MigrationRecord.normalizeKey(trimmed));
            }
        }
        return Collections.unmodifiableSet(parsed);
    }

    /**
     * Parses a charset name into a {@link Charset}, defaulting to {@link #DEFAULT_CHARSET}
     * ({@code UTF-8}) when {@code rawCharset} is {@code null} or blank.
     *
     * @param rawCharset charset name (e.g., {@code "UTF-8"}, {@code "ISO-8859-1"})
     * @return the resolved {@link Charset}
     * @throws IllegalArgumentException if {@code rawCharset} is invalid or unsupported
     */
    public static Charset parseCharset(String rawCharset) {
        if (rawCharset == null || rawCharset.trim().isEmpty()) {
            return DEFAULT_CHARSET;
        }
        String trimmed = rawCharset.trim();
        try {
            return Charset.forName(trimmed);
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException("Unsupported shrink charset: '" + rawCharset + "'", ex);
        }
    }

    public boolean isEnabled() {
        return enabled;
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

    public ShrinkUnit getUnit() {
        return unit;
    }

    public Charset getCharset() {
        return charset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ShrinkConfig)) {
            return false;
        }
        ShrinkConfig that = (ShrinkConfig) o;
        return enabled == that.enabled
                && maxSize == that.maxSize
                && Objects.equals(fields, that.fields)
                && mode == that.mode
                && Objects.equals(ignoreMessage, that.ignoreMessage)
                && unit == that.unit
                && Objects.equals(charset, that.charset);
    }

    @Override
    public int hashCode() {
        return Objects.hash(enabled, fields, maxSize, mode, ignoreMessage, unit, charset);
    }

    @Override
    public String toString() {
        return "ShrinkConfig{enabled=" + enabled
                + ", fields=" + fields
                + ", maxSize=" + maxSize
                + ", mode=" + mode
                + ", ignoreMessage=" + ignoreMessage
                + ", unit=" + unit
                + ", charset=" + charset.name() + "}";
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

    private static int requirePositiveSize(int value) {
        if (value <= 0) {
            throw new IllegalArgumentException("shrinkSize must be greater than zero: " + value);
        }
        return value;
    }

    public static final class Builder {

        private boolean enabled = DEFAULT_ENABLED;
        private Set<String> fields = Collections.emptySet();
        private int maxSize = DEFAULT_SIZE;
        private ShrinkMode mode = DEFAULT_MODE;
        private String ignoreMessage;
        private ShrinkUnit unit = DEFAULT_UNIT;
        private Charset charset = DEFAULT_CHARSET;

        private Builder() {
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder fields(String commaSeparatedFields) {
            this.fields = parseFields(commaSeparatedFields);
            return this;
        }

        public Builder fields(Collection<String> fields) {
            this.fields = normalizeFields(fields);
            return this;
        }

        public Builder maxSize(int maxSize) {
            this.maxSize = maxSize;
            return this;
        }

        public Builder mode(ShrinkMode mode) {
            this.mode = mode;
            return this;
        }

        public Builder mode(String rawMode) {
            this.mode = ShrinkMode.fromString(rawMode);
            return this;
        }

        public Builder ignoreMessage(String ignoreMessage) {
            this.ignoreMessage = ignoreMessage;
            return this;
        }

        public Builder unit(ShrinkUnit unit) {
            this.unit = unit;
            return this;
        }

        public Builder unit(String rawUnit) {
            this.unit = ShrinkUnit.fromString(rawUnit);
            return this;
        }

        public Builder charset(Charset charset) {
            this.charset = charset;
            return this;
        }

        public Builder charset(String rawCharset) {
            this.charset = parseCharset(rawCharset);
            return this;
        }

        public ShrinkConfig build() {
            return new ShrinkConfig(this);
        }

    }

}
