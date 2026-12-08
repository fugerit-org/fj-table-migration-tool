package org.fugerit.java.table.migration.tool.pipeline;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.nio.charset.CharsetEncoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/**
 * Utility methods for measuring byte length and performing character-boundary-safe
 * byte truncation in a given {@link Charset} without splitting multi-byte sequences
 * or UTF-16 surrogate pairs.
 */
public final class ShrinkTextUtils {

    private static final double BUFFER_SAFETY_MARGIN = 16.0;

    private ShrinkTextUtils() {
    }

    /**
     * Returns the encoded byte length of {@code text} in the specified {@code charset}
     * (defaulting to UTF-8 if {@code charset} is {@code null}).
     */
    public static int byteLength(String text, Charset charset) {
        if (text == null || text.isEmpty()) {
            return 0;
        }
        return text.getBytes(resolveCharset(charset)).length;
    }

    /**
     * Returns {@code true} if the encoded byte length of {@code text} in {@code charset}
     * strictly exceeds {@code maxBytes}.
     */
    public static boolean exceedsByteLimit(String text, int maxBytes, Charset charset) {
        requireNonNegativeMaxBytes(maxBytes);
        if (text == null || text.isEmpty()) {
            return false;
        }
        if (maxBytes == 0) {
            return true;
        }
        Charset effectiveCharset = resolveCharset(charset);
        CharsetEncoder encoder = createEncoder(effectiveCharset);
        ByteBuffer out = ByteBuffer.allocate(
                computeBufferCapacity(text.length(), maxBytes, encoder.maxBytesPerChar()));
        CharBuffer in = CharBuffer.wrap(text);
        return !fitsWithinBuffer(encoder, in, out);
    }

    /**
     * Truncates {@code text} so that its encoded byte length in {@code charset} is strictly
     * {@code <= maxBytes}, retreating cleanly to the previous complete character/codepoint
     * boundary when cutting at {@code maxBytes} would split a multi-byte sequence or
     * surrogate pair.
     *
     * <p>
     * Returns the original {@code text} reference unchanged when it is {@code null}, empty,
     * or already fits within {@code maxBytes}.
     * </p>
     */
    public static String truncateToMaxBytes(String text, int maxBytes, Charset charset) {
        requireNonNegativeMaxBytes(maxBytes);
        if (text == null || text.isEmpty()) {
            return text;
        }
        if (maxBytes == 0) {
            return "";
        }
        Charset effectiveCharset = resolveCharset(charset);
        CharsetEncoder encoder = createEncoder(effectiveCharset);
        ByteBuffer out = ByteBuffer.allocate(
                computeBufferCapacity(text.length(), maxBytes, encoder.maxBytesPerChar()));
        CharBuffer in = CharBuffer.wrap(text);
        if (fitsWithinBuffer(encoder, in, out)) {
            return text;
        }
        int end = retreatIfSplitSurrogate(text, in.position());
        return retreatToFitByteLimit(text, end, maxBytes, effectiveCharset);
    }

    private static boolean fitsWithinBuffer(CharsetEncoder encoder, CharBuffer in, ByteBuffer out) {
        CoderResult encodeResult = encoder.encode(in, out, true);
        if (!encodeResult.isUnderflow()) {
            return false;
        }
        return encoder.flush(out).isUnderflow();
    }

    private static String retreatToFitByteLimit(String text, int initialEnd, int maxBytes, Charset charset) {
        int end = initialEnd;
        String candidate = text.substring(0, end);
        while (end > 0 && candidate.getBytes(charset).length > maxBytes) {
            end -= Character.charCount(Character.codePointBefore(text, end));
            candidate = text.substring(0, end);
        }
        return candidate;
    }

    private static int retreatIfSplitSurrogate(String text, int end) {
        if (end > 0 && end < text.length()
                && Character.isHighSurrogate(text.charAt(end - 1))
                && Character.isLowSurrogate(text.charAt(end))) {
            return end - 1;
        }
        return end;
    }

    private static int computeBufferCapacity(int textLength, int maxBytes, float maxBytesPerChar) {
        double estimated = Math.ceil((double) textLength * maxBytesPerChar) + BUFFER_SAFETY_MARGIN;
        if (estimated >= maxBytes) {
            return maxBytes;
        }
        return (int) estimated;
    }

    private static CharsetEncoder createEncoder(Charset charset) {
        return charset.newEncoder()
                .onMalformedInput(CodingErrorAction.REPLACE)
                .onUnmappableCharacter(CodingErrorAction.REPLACE);
    }

    private static Charset resolveCharset(Charset charset) {
        return charset != null ? charset : StandardCharsets.UTF_8;
    }

    private static void requireNonNegativeMaxBytes(int maxBytes) {
        if (maxBytes < 0) {
            throw new IllegalArgumentException("maxBytes must be greater than or equal to zero: " + maxBytes);
        }
    }

}
