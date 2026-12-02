package io.rociadb.sdk;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.Objects;

/**
 * A file date exactly as the server wrote it, parsed only when asked.
 *
 * <p>The two dates of {@link FileMetadata} are strings on the wire, and nothing in the contract
 * says which format the server writes them in. So a {@code statFile} call never fails over one:
 * {@link #asString()} and {@link #toString()} always work, while {@link #toInstant()} and
 * {@link #unixNanos()} parse <strong>RFC 3339</strong> and fail with a
 * {@link RociaDbException.Kind#DECODE} error (context {@code "file timestamp"}) otherwise.
 *
 * <p>Accepted: {@code 2026-09-19T14:03:07Z}, {@code 2026-09-19 14:03:07.250+02:00}. A {@code T} in
 * either case or one space separates date and time; the fraction is optional and may have any
 * number of digits (the first nine are kept); the offset is {@code Z}, {@code z} or
 * {@code ±hh:mm}. Every field is range-checked. A missing offset is rejected, and so is a leap
 * second ({@code :60}), which Unix time has no instant for. Instants before 1970 are supported.
 *
 * <p>Compare timestamps as instants, never as strings: two spellings of one instant are not the
 * same text.
 */
public final class FileTimestamp {
    private final String raw;

    private FileTimestamp(String raw) {
        this.raw = raw;
    }

    /**
     * Wraps a timestamp string without parsing it.
     *
     * @param raw the text
     * @return the timestamp
     */
    public static FileTimestamp of(String raw) {
        return new FileTimestamp(Objects.requireNonNull(raw, "raw"));
    }

    /**
     * The text the server sent, unparsed.
     *
     * @return the raw text
     */
    public String asString() {
        return raw;
    }

    /**
     * Parses the timestamp as RFC 3339.
     *
     * @return the instant, with nanosecond precision
     * @throws RociaDbException a {@code DECODE} error when the text is not RFC 3339
     */
    public Instant toInstant() {
        Parsed parsed = parse(raw);
        return Instant.ofEpochSecond(parsed.epochSecond, parsed.nanos);
    }

    /**
     * Parses the timestamp as RFC 3339 and returns nanoseconds since the Unix epoch — the form
     * that is easiest to order, subtract or store. Negative before 1970.
     *
     * @return nanoseconds since 1970-01-01T00:00:00Z
     * @throws RociaDbException a {@code DECODE} error when the text is not RFC 3339, or names an
     *     instant outside the range of a {@code long} of nanoseconds (years 1677 to 2262)
     */
    public long unixNanos() {
        Parsed parsed = parse(raw);
        try {
            return Math.addExact(Math.multiplyExact(parsed.epochSecond, 1_000_000_000L), parsed.nanos);
        } catch (ArithmeticException e) {
            throw RociaDbException.decode(
                    "file timestamp", quote(raw) + " is outside the range of a long of nanoseconds", null);
        }
    }

    /** @return the raw text, unparsed */
    @Override
    public String toString() {
        return raw;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof FileTimestamp that && raw.equals(that.raw);
    }

    @Override
    public int hashCode() {
        return raw.hashCode();
    }

    private record Parsed(long epochSecond, int nanos) {}

    private static RociaDbException invalid(String raw, String why) {
        return RociaDbException.decode("file timestamp", quote(raw) + " is not an RFC 3339 timestamp: " + why, null);
    }

    private static String quote(String raw) {
        return "\"" + raw + "\"";
    }

    private static Parsed parse(String s) {
        // YYYY-MM-DD
        if (s.length() < 20) {
            throw invalid(s, "too short");
        }
        int year = digits(s, 0, 4, "year");
        expect(s, 4, '-');
        int month = digits(s, 5, 2, "month");
        expect(s, 7, '-');
        int day = digits(s, 8, 2, "day");
        char separator = s.charAt(10);
        if (separator != 'T' && separator != 't' && separator != ' ') {
            throw invalid(s, "expected 'T' or a space between the date and the time");
        }
        int hour = digits(s, 11, 2, "hour");
        expect(s, 13, ':');
        int minute = digits(s, 14, 2, "minute");
        expect(s, 16, ':');
        int second = digits(s, 17, 2, "second");
        int position = 19;
        int nanos = 0;
        if (position < s.length() && s.charAt(position) == '.') {
            position++;
            int start = position;
            while (position < s.length() && isDigit(s.charAt(position))) {
                if (position - start < 9) {
                    nanos = nanos * 10 + (s.charAt(position) - '0');
                }
                position++;
            }
            int count = position - start;
            if (count == 0) {
                throw invalid(s, "a '.' must be followed by at least one digit");
            }
            for (int i = count; i < 9; i++) {
                nanos *= 10;
            }
        }
        if (position >= s.length()) {
            throw invalid(s, "missing offset (expected 'Z' or ±hh:mm)");
        }
        int offsetSeconds;
        char sign = s.charAt(position);
        if (sign == 'Z' || sign == 'z') {
            offsetSeconds = 0;
            position++;
        } else if (sign == '+' || sign == '-') {
            if (position + 6 != s.length()) {
                throw invalid(s, "malformed offset (expected ±hh:mm)");
            }
            int offsetHour = digits(s, position + 1, 2, "offset hour");
            expect(s, position + 3, ':');
            int offsetMinute = digits(s, position + 4, 2, "offset minute");
            if (offsetHour > 23) {
                throw invalid(s, "offset hour out of range");
            }
            if (offsetMinute > 59) {
                throw invalid(s, "offset minute out of range");
            }
            offsetSeconds = (offsetHour * 3600 + offsetMinute * 60) * (sign == '-' ? -1 : 1);
            position += 6;
        } else {
            throw invalid(s, "missing offset (expected 'Z' or ±hh:mm)");
        }
        if (position != s.length()) {
            throw invalid(s, "unexpected trailing characters");
        }
        if (month < 1 || month > 12) {
            throw invalid(s, "month out of range");
        }
        if (day < 1 || day > LocalDate.of(year, month, 1).lengthOfMonth()) {
            throw invalid(s, "day out of range");
        }
        if (hour > 23) {
            throw invalid(s, "hour out of range");
        }
        if (minute > 59) {
            throw invalid(s, "minute out of range");
        }
        if (second == 60) {
            throw invalid(s, "leap seconds are not supported");
        }
        if (second > 59) {
            throw invalid(s, "second out of range");
        }
        long epochDay;
        try {
            epochDay = LocalDate.of(year, month, day).toEpochDay();
        } catch (DateTimeException e) {
            throw invalid(s, e.getMessage());
        }
        long epochSecond = epochDay * 86_400L + hour * 3600L + minute * 60L + second - offsetSeconds;
        return new Parsed(epochSecond, nanos);
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static int digits(String s, int start, int count, String field) {
        if (start + count > s.length()) {
            throw invalid(s, "truncated " + field);
        }
        int value = 0;
        for (int i = start; i < start + count; i++) {
            char c = s.charAt(i);
            if (!isDigit(c)) {
                throw invalid(s, "expected a digit in the " + field);
            }
            value = value * 10 + (c - '0');
        }
        return value;
    }

    private static void expect(String s, int index, char expected) {
        if (index >= s.length() || s.charAt(index) != expected) {
            throw invalid(s, "expected '" + expected + "' at position " + index);
        }
    }
}
