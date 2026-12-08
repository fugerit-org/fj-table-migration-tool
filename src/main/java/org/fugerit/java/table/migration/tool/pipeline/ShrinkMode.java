package org.fugerit.java.table.migration.tool.pipeline;

import java.util.Locale;

/**
 * Strategy applied by {@link ShrinkFieldRecordFilter} when a targeted field's text length
 * exceeds the configured maximum length.
 */
public enum ShrinkMode {

    /**
     * Truncates text values exceeding the configured maximum length down to that length.
     */
    CUT,

    /**
     * Replaces text values exceeding the configured maximum length with {@code null}
     * (or the configured ignore message), copying only values whose length is less than
     * or equal to the limit.
     */
    IGNORE;

    /**
     * Parses a configuration value into a {@link ShrinkMode}, defaulting to {@link #CUT}
     * when {@code rawMode} is {@code null} or blank.
     *
     * @param rawMode configuration value ({@code "cut"} or {@code "ignore"}, case-insensitive)
     * @return the resolved {@link ShrinkMode}
     * @throws IllegalArgumentException if {@code rawMode} is not a supported strategy
     */
    public static ShrinkMode fromString(String rawMode) {
        if (rawMode == null || rawMode.trim().isEmpty()) {
            return CUT;
        }
        String normalized = rawMode.trim().toUpperCase(Locale.ROOT);
        if ("CUT".equals(normalized)) {
            return CUT;
        }
        if ("IGNORE".equals(normalized)) {
            return IGNORE;
        }
        throw new IllegalArgumentException(
                "Unsupported shrink mode: '" + rawMode + "' (supported values: cut, ignore)");
    }

}
