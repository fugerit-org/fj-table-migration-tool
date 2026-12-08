package org.fugerit.java.table.migration.tool.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class ShrinkTextUtilsTest {

    private static final String EMOJI_GRIN = "\uD83D\uDE00"; // U+1F600 (4 UTF-8 bytes)
    private static final String EMOJI_ROCKET = "\uD83D\uDE80"; // U+1F680 (4 UTF-8 bytes)

    @Test
    void shouldMeasureByteLengthForNullEmptyAsciiAndMultiByteStrings() {
        assertEquals(0, ShrinkTextUtils.byteLength(null, StandardCharsets.UTF_8));
        assertEquals(0, ShrinkTextUtils.byteLength("", StandardCharsets.UTF_8));
        assertEquals(5, ShrinkTextUtils.byteLength("hello", null));
        assertEquals(4, ShrinkTextUtils.byteLength("\u00E8\u00E0", StandardCharsets.UTF_8)); // èà (2+2)
        assertEquals(6, ShrinkTextUtils.byteLength("\u20AC\u4E2D", StandardCharsets.UTF_8)); // €中 (3+3)
        assertEquals(4, ShrinkTextUtils.byteLength(EMOJI_GRIN, StandardCharsets.UTF_8));
        assertEquals(2, ShrinkTextUtils.byteLength("\u00E8\u00E0", StandardCharsets.ISO_8859_1));
    }

    @Test
    void shouldCheckExceedsByteLimitAccuratelyAcrossCharWidthsAndCharsets() {
        assertFalse(ShrinkTextUtils.exceedsByteLimit(null, 5, StandardCharsets.UTF_8));
        assertFalse(ShrinkTextUtils.exceedsByteLimit("", 0, StandardCharsets.UTF_8));
        assertTrue(ShrinkTextUtils.exceedsByteLimit("a", 0, StandardCharsets.UTF_8));

        // 2-byte UTF-8: "èà" = 2 chars, 4 bytes
        assertFalse(ShrinkTextUtils.exceedsByteLimit("\u00E8\u00E0", 4, StandardCharsets.UTF_8));
        assertTrue(ShrinkTextUtils.exceedsByteLimit("\u00E8\u00E0", 3, StandardCharsets.UTF_8));
        assertFalse(ShrinkTextUtils.exceedsByteLimit("\u00E8\u00E0", 2, StandardCharsets.ISO_8859_1));

        // 4-byte UTF-8 surrogate pair: "A😀" = 3 UTF-16 chars, 5 bytes
        assertFalse(ShrinkTextUtils.exceedsByteLimit("A" + EMOJI_GRIN, 5, StandardCharsets.UTF_8));
        assertTrue(ShrinkTextUtils.exceedsByteLimit("A" + EMOJI_GRIN, 4, StandardCharsets.UTF_8));

        // Huge maxBytes must not fail or over-allocate
        assertFalse(ShrinkTextUtils.exceedsByteLimit("short", Integer.MAX_VALUE, StandardCharsets.UTF_8));

        assertThrows(IllegalArgumentException.class,
                () -> ShrinkTextUtils.exceedsByteLimit("abc", -1, StandardCharsets.UTF_8));
    }

    @Test
    void shouldTruncateSafelyAtMultiByteAndSurrogateBoundariesWithoutCorruption() {
        assertNull(ShrinkTextUtils.truncateToMaxBytes(null, 5, StandardCharsets.UTF_8));
        assertEquals("", ShrinkTextUtils.truncateToMaxBytes("", 5, StandardCharsets.UTF_8));
        assertEquals("", ShrinkTextUtils.truncateToMaxBytes("abc", 0, StandardCharsets.UTF_8));

        // Original reference preserved when string fits
        String fits = "A\u00E8\u20AC" + EMOJI_GRIN; // 1 + 2 + 3 + 4 = 10 UTF-8 bytes
        assertSame(fits, ShrinkTextUtils.truncateToMaxBytes(fits, 10, StandardCharsets.UTF_8));
        assertSame(fits, ShrinkTextUtils.truncateToMaxBytes(fits, Integer.MAX_VALUE, StandardCharsets.UTF_8));

        // Retreat cleanly at every single byte cut point from 0..10
        assertValidUtf8Truncation(fits, 0, "");
        assertValidUtf8Truncation(fits, 1, "A");
        assertValidUtf8Truncation(fits, 2, "A"); // è needs 2 bytes (total 3)
        assertValidUtf8Truncation(fits, 3, "A\u00E8");
        assertValidUtf8Truncation(fits, 4, "A\u00E8"); // € needs 3 bytes (total 6)
        assertValidUtf8Truncation(fits, 5, "A\u00E8");
        assertValidUtf8Truncation(fits, 6, "A\u00E8\u20AC");
        assertValidUtf8Truncation(fits, 7, "A\u00E8\u20AC"); // 😀 needs 4 bytes (total 10)
        assertValidUtf8Truncation(fits, 8, "A\u00E8\u20AC");
        assertValidUtf8Truncation(fits, 9, "A\u00E8\u20AC");
        assertValidUtf8Truncation(fits, 10, fits);

        // Max size smaller than first multi-byte char returns empty string
        assertValidUtf8Truncation(EMOJI_ROCKET, 3, "");
        assertValidUtf8Truncation("\u20AC", 2, "");
        assertValidUtf8Truncation("\u00E8", 1, "");

        assertThrows(IllegalArgumentException.class,
                () -> ShrinkTextUtils.truncateToMaxBytes("abc", -1, StandardCharsets.UTF_8));
    }

    @Test
    void shouldSupportNonUtf8AndStatefulCharsets() {
        // ISO-8859-1: è and à are 1 byte each
        String accented = "\u00E8\u00E0\u00F9";
        assertEquals("\u00E8\u00E0", ShrinkTextUtils.truncateToMaxBytes(accented, 2, StandardCharsets.ISO_8859_1));

        // UTF-16BE: 2 bytes per BMP char, 4 bytes per surrogate pair
        String mixed = "A" + EMOJI_GRIN + "B"; // 2 + 4 + 2 = 8 bytes in UTF-16BE
        assertEquals("A", ShrinkTextUtils.truncateToMaxBytes(mixed, 5, StandardCharsets.UTF_16BE));
        assertEquals("A" + EMOJI_GRIN, ShrinkTextUtils.truncateToMaxBytes(mixed, 6, StandardCharsets.UTF_16BE));

        // Stateful charset ISO-2022-JP (includes escape sequences on flush)
        Charset iso2022Jp = Charset.forName("ISO-2022-JP");
        String japanese = "\u65E5\u672C\u8A9E"; // 日本語 -> ESC$B (3) + 6 bytes + ESC(B (3) = 12 bytes
        assertTrue(ShrinkTextUtils.exceedsByteLimit(japanese, 11, iso2022Jp));
        assertFalse(ShrinkTextUtils.exceedsByteLimit(japanese, 12, iso2022Jp));
        String truncatedJp = ShrinkTextUtils.truncateToMaxBytes(japanese, 10, iso2022Jp);
        assertTrue(truncatedJp.getBytes(iso2022Jp).length <= 10);
        assertEquals("\u65E5\u672C", truncatedJp); // 3 + 4 + 3 = 10 bytes
    }

    private static void assertValidUtf8Truncation(String input, int maxBytes, String expected) {
        String actual = ShrinkTextUtils.truncateToMaxBytes(input, maxBytes, StandardCharsets.UTF_8);
        assertEquals(expected, actual);
        byte[] encoded = actual.getBytes(StandardCharsets.UTF_8);
        assertTrue(encoded.length <= maxBytes, "Encoded length must be <= " + maxBytes);
        assertFalse(actual.contains("\uFFFD"), "Truncated text must not contain replacement character");
        assertEquals(actual, new String(encoded, StandardCharsets.UTF_8), "UTF-8 round-trip must be lossless");
        assertNoDanglingSurrogates(actual);
    }

    private static void assertNoDanglingSurrogates(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isHighSurrogate(c)) {
                assertTrue(i + 1 < text.length() && Character.isLowSurrogate(text.charAt(i + 1)),
                        "Unpaired high surrogate at index " + i);
                i++;
            } else {
                assertFalse(Character.isLowSurrogate(c), "Unpaired low surrogate at index " + i);
            }
        }
    }

}
