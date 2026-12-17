package com.igot.cb.util;

import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Turns the completion date a partner sends into the form the enrolment progress consumer and the certificate step
 * need: an ISO-8601 UTC instant such as {@code 2026-11-26T10:15:30.000Z}.
 * <p>
 * Accepted: epoch seconds, milliseconds, microseconds or nanoseconds (also with decimals); {@code yyyyMMdd},
 * {@code yyyyMMddHHmmss} and {@code yyyyMMdd'T'HHmmss}; dates written as {@code 2026-11-25}, {@code 2026/11/25},
 * {@code 2026.11.25}, {@code 25-11-2026}, {@code 25.11.2026}, {@code 25-Nov-2026}, {@code 25 Nov 2026},
 * {@code Nov 25, 2026}, {@code November 25, 2026} and {@code Wed, 25 Nov 2026}; and {@code dd/MM/yyyy} or
 * {@code MM/dd/yyyy} when only one reading is possible. Each date may be followed by a time in 24-hour form
 * ({@code 17:22}, {@code 17:22:10}, {@code 17:22:10.123}) or 12-hour form ({@code 5:22 PM}), separated by {@code T} or a
 * space, and by an offset ({@code Z}, {@code +05:30}, {@code +0530}, {@code +05}) or one of {@code UTC}, {@code GMT},
 * {@code IST}. A time without an offset is read as UTC.
 * <p>
 * A date that is empty, in none of these forms, or ambiguous (such as {@code 01/02/2026}) is replaced by the
 * fallback, so that a completion is never lost because of its date.
 */
@Slf4j
public final class ProgressDateNormaliser {

    private static final DateTimeFormatter OUTPUT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
            .withZone(ZoneOffset.UTC);
    private static final Pattern NUMBER = Pattern.compile("\\d+(\\.\\d+)?([eE][+-]?\\d+)?");
    private static final Pattern COMPACT_DATE = Pattern.compile("\\d{8}");
    private static final Pattern COMPACT_DATE_TIME = Pattern.compile("\\d{14}");
    private static final String INDIA_OFFSET = "+05:30";
    /** Zone names accepted at the end of a date, and the offset each one stands for. */
    private static final Map<String, String> ZONE_NAME_OFFSETS = Map.of("UTC", "Z", "GMT", "Z", "IST", INDIA_OFFSET);
    private static final int MIN_EPOCH_DIGITS = 9;
    /** No real timestamp is longer; a longer text is not parsed at all, whatever it contains. */
    private static final int MAX_DATE_LENGTH = 64;
    private static final BigDecimal MILLIS_FROM = BigDecimal.valueOf(100_000_000_000L);
    private static final BigDecimal MICROS_FROM = BigDecimal.valueOf(100_000_000_000_000L);
    private static final BigDecimal NANOS_FROM = BigDecimal.valueOf(100_000_000_000_000_000L);
    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private static final DateTimeFormatter COMPACT_DATE_FORMAT = strictFormatter(caseInsensitiveBuilder()
            .appendPattern("uuuuMMdd"));
    private static final DateTimeFormatter COMPACT_DATE_TIME_FORMAT = strictFormatter(caseInsensitiveBuilder()
            .appendPattern("uuuuMMddHHmmss"));

    /** Date forms that can only be read one way. */
    private static final List<DateTimeFormatter> UNAMBIGUOUS_FORMATS = Stream.concat(
            formatsFor(List.of("uuuu-M-d", "uuuu/M/d", "uuuu.M.d", "d-M-uuuu", "d.M.uuuu", "d-MMM-uuuu", "d-MMMM-uuuu",
                    "d MMM uuuu", "d MMMM uuuu", "MMM d, uuuu", "MMMM d, uuuu", "MMM d uuuu", "EEE, d MMM uuuu")),
            Stream.of(compactDateTimeFormat())).toList();
    /** Slash-separated dates are read day first and month first, and used only when exactly one reading is valid. */
    private static final List<DateTimeFormatter> DAY_FIRST_SLASH_FORMATS = formatsFor(List.of("d/M/uuuu")).toList();
    private static final List<DateTimeFormatter> MONTH_FIRST_SLASH_FORMATS = formatsFor(List.of("M/d/uuuu")).toList();

    private ProgressDateNormaliser() {
    }

    /**
     * @param rawDate      the date as the partner sent it
     * @param fallbackDate used when {@code rawDate} is empty, ambiguous or not recognised, in any supported form;
     *                     the current time is used when this one cannot be read either
     * @return the date as an ISO-8601 UTC instant with milliseconds
     */
    public static String toIsoUtc(String rawDate, String fallbackDate) {
        Instant instant = parse(rawDate);
        if (instant == null) {
            log.warn("ProgressDateNormaliser::toIsoUtc: the date '{}' is empty, ambiguous or not recognised, using the fallback", rawDate);
            instant = parse(fallbackDate);
        }
        return OUTPUT.format(instant == null ? Instant.now() : instant);
    }

    private static Instant parse(String date) {
        if (StringUtils.isBlank(date)) {
            return null;
        }
        if (date.length() > MAX_DATE_LENGTH) {
            return null;
        }
        String value = offsetInsteadOfZoneName(date.trim().replaceAll("\\s+", " "));
        Instant instant = parseNumber(value);
        if (instant == null) {
            instant = firstParsed(UNAMBIGUOUS_FORMATS, value);
        }
        return instant != null ? instant : parseSlashSeparated(value);
    }

    /**
     * {@code UTC} and {@code GMT} at the end become {@code Z}, {@code IST} becomes {@code +05:30}. The name is matched
     * ignoring case, must follow something, and must not be glued to a preceding word ({@code xUTC}). The value has
     * been trimmed by the caller, so whatever precedes the name is never blank. Plain string
     * checks are used on purpose: the text comes from outside, and a regular expression for this could be made to run
     * for a very long time.
     */
    private static String offsetInsteadOfZoneName(String value) {
        for (Map.Entry<String, String> zone : ZONE_NAME_OFFSETS.entrySet()) {
            String name = zone.getKey();
            int nameStart = value.length() - name.length();
            if (nameStart > 0 && value.regionMatches(true, nameStart, name, 0, name.length())) {
                String beforeName = value.substring(0, nameStart);
                String dateTime = beforeName.stripTrailing();
                boolean gluedToWord = dateTime.length() == beforeName.length()
                        && Character.isLetter(beforeName.charAt(beforeName.length() - 1));
                if (!gluedToWord) {
                    return dateTime + zone.getValue();
                }
            }
        }
        return value;
    }

    private static Instant parseNumber(String value) {
        if (!NUMBER.matcher(value).matches()) {
            return null;
        }
        if (COMPACT_DATE.matcher(value).matches()) {
            return parseWith(COMPACT_DATE_FORMAT, value);
        }
        if (COMPACT_DATE_TIME.matcher(value).matches()) {
            return parseWith(COMPACT_DATE_TIME_FORMAT, value);
        }
        return parseEpoch(value);
    }

    /** Seconds, milliseconds, microseconds or nanoseconds since 1970, told apart by their size. */
    private static Instant parseEpoch(String value) {
        try {
            BigDecimal number = new BigDecimal(value);
            if (number.toBigInteger().toString().length() < MIN_EPOCH_DIGITS) {
                return null;
            }
            long nanos = number.multiply(BigDecimal.valueOf(nanosPerEpochUnit(number))).toBigInteger().longValueExact();
            return Instant.ofEpochSecond(Math.floorDiv(nanos, NANOS_PER_SECOND), Math.floorMod(nanos, NANOS_PER_SECOND));
        } catch (ArithmeticException | DateTimeException e) {
            return null;
        }
    }

    /** How many nanoseconds one unit of the epoch number is worth, judged by the size of the number. */
    private static long nanosPerEpochUnit(BigDecimal epochNumber) {
        if (epochNumber.compareTo(NANOS_FROM) >= 0) {
            return 1L;
        }
        if (epochNumber.compareTo(MICROS_FROM) >= 0) {
            return 1_000L;
        }
        if (epochNumber.compareTo(MILLIS_FROM) >= 0) {
            return 1_000_000L;
        }
        return NANOS_PER_SECOND;
    }

    private static Instant parseSlashSeparated(String value) {
        Instant dayFirst = firstParsed(DAY_FIRST_SLASH_FORMATS, value);
        Instant monthFirst = firstParsed(MONTH_FIRST_SLASH_FORMATS, value);
        if (dayFirst != null && monthFirst != null && !dayFirst.equals(monthFirst)) {
            return null;
        }
        return dayFirst != null ? dayFirst : monthFirst;
    }

    private static Instant firstParsed(List<DateTimeFormatter> formatters, String value) {
        for (DateTimeFormatter formatter : formatters) {
            Instant instant = parseWith(formatter, value);
            if (instant != null) {
                return instant;
            }
        }
        return null;
    }

    private static Instant parseWith(DateTimeFormatter formatter, String value) {
        try {
            TemporalAccessor parsed = formatter.parse(value);
            LocalDate date = parsed.query(TemporalQueries.localDate());
            LocalTime time = Objects.requireNonNullElse(parsed.query(TemporalQueries.localTime()), LocalTime.MIDNIGHT);
            ZoneOffset offset = Objects.requireNonNullElse(parsed.query(TemporalQueries.offset()), ZoneOffset.UTC);
            return LocalDateTime.of(date, time).toInstant(offset);
        } catch (DateTimeException e) {
            return null;
        }
    }

    /** For each date pattern: the date alone or followed by a 24-hour or a 12-hour time, and an optional offset. */
    private static Stream<DateTimeFormatter> formatsFor(List<String> datePatterns) {
        return datePatterns.stream().flatMap(datePattern -> Stream.of(false, true).map(twelveHourClock -> {
            DateTimeFormatterBuilder builder = caseInsensitiveBuilder().appendPattern(datePattern);
            appendTime(builder, twelveHourClock);
            appendOffset(builder);
            return strictFormatter(builder);
        }));
    }

    private static DateTimeFormatter compactDateTimeFormat() {
        DateTimeFormatterBuilder builder = caseInsensitiveBuilder().appendPattern("uuuuMMdd'T'HHmmss");
        appendOffset(builder);
        return strictFormatter(builder);
    }

    private static void appendTime(DateTimeFormatterBuilder builder, boolean twelveHourClock) {
        builder.optionalStart()
                .optionalStart().appendLiteral('T').optionalEnd()
                .optionalStart().appendLiteral(' ').optionalEnd()
                .appendValue(twelveHourClock ? ChronoField.CLOCK_HOUR_OF_AMPM : ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NOT_NEGATIVE)
                .appendLiteral(':').appendValue(ChronoField.MINUTE_OF_HOUR, 2)
                .optionalStart().appendLiteral(':').appendValue(ChronoField.SECOND_OF_MINUTE, 2)
                .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()
                .optionalEnd();
        if (twelveHourClock) {
            builder.optionalStart().appendLiteral(' ').optionalEnd().appendText(ChronoField.AMPM_OF_DAY);
        }
        builder.optionalEnd();
    }

    /** {@code Z} or {@code +05:30} (with colon), and {@code +0530} or {@code +05} (without), each after an optional space. */
    private static void appendOffset(DateTimeFormatterBuilder builder) {
        builder.optionalStart().optionalStart().appendLiteral(' ').optionalEnd().appendOffset("+HH:MM", "Z").optionalEnd()
                .optionalStart().optionalStart().appendLiteral(' ').optionalEnd().appendOffset("+HHmm", "Z").optionalEnd();
    }

    /** Case insensitivity only applies to what is appended after it, so every builder starts with it. */
    private static DateTimeFormatterBuilder caseInsensitiveBuilder() {
        return new DateTimeFormatterBuilder().parseCaseInsensitive();
    }

    private static DateTimeFormatter strictFormatter(DateTimeFormatterBuilder builder) {
        return builder.toFormatter(Locale.ENGLISH).withResolverStyle(ResolverStyle.STRICT);
    }
}
