package org.fugerit.java.table.migration.tool.pipeline;

import java.util.Locale;

/**
 * Unit used by {@link ShrinkFieldRecordFilter} to measure and enforce the configured
 * maximum length of targeted text/CLOB field values.
 */
public enum ShrinkUnit {

    /**
     * Measures and truncates values by encoded byte length in the configured charset
     * (safe default for databases using byte-length semantics such as Oracle {@code VARCHAR2(N BYTE)}).
     */
    BYTES,

    /**
     * Measures and truncates values by UTF-16 character count ({@link String#length()}).
     */
    CHARS;

    /**
     * Parses a configuration value into a {@link ShrinkUnit}, defaulting to {@link #BYTES}
     * when {@code rawUnit} is {@code null} or blank.
     *
     * @param rawUnit configuration value ({@code "bytes"}/{@code "byte"} or
     *        {@code "chars"}/{@code "char"}/{@code "characters"}, case-insensitive)
     * @return the resolved {@link ShrinkUnit}
     * @throws IllegalArgumentException if {@code rawUnit} is not a supported unit
     */
    public static ShrinkUnit fromString(String rawUnit) {
        if (rawUnit == null || rawUnit.trim().isEmpty()) {
            return BYTES;
        }
        String normalized = rawUnit.trim().toUpperCase(Locale.ROOT);
        switch (normalized) {
            case "BYTES":
            case "BYTE":
                return BYTES;
            case "CHARS":
            case "CHAR":
            case "CHARACTERS":
                return CHARS;
            default:
                throw new IllegalArgumentException(
                        "Unsupported shrink unit: '" + rawUnit + "' (supported values: bytes, chars)");
        }
    }

}
