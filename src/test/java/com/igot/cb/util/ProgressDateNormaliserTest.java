package com.igot.cb.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProgressDateNormaliserTest {

    private static final String FALLBACK = "2026-11-20T08:00:00.000Z";

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            // ISO-8601 with and without fractions and offsets
            "2026-11-26T10:15:30Z|2026-11-26T10:15:30.000Z",
            "2026-11-30T10:00:00Z|2026-11-30T10:00:00.000Z",
            "2026-11-25T17:45:59.103Z|2026-11-25T17:45:59.103Z",
            "2026-11-25T17:22:10.123456789Z|2026-11-25T17:22:10.123Z",
            "2026-11-26T15:45:30+05:30|2026-11-26T10:15:30.000Z",
            "2026-11-25T17:22:10+0000|2026-11-25T17:22:10.000Z",
            "2026-11-26T15:45:30.123+0530|2026-11-26T10:15:30.123Z",
            "2026-11-26T02:15:30-0800|2026-11-26T10:15:30.000Z",
            "2026-11-26T10:15:30+00|2026-11-26T10:15:30.000Z",
            "2026-11-26T15:45:30+05|2026-11-26T10:45:30.000Z",
            "2026-11-26T10:15:30|2026-11-26T10:15:30.000Z",
            // space separated, with an offset or a zone name
            "2026-11-26 10:15:30|2026-11-26T10:15:30.000Z",
            "2026-11-26 10:15|2026-11-26T10:15:00.000Z",
            "2026-11-26 10:15:30.250|2026-11-26T10:15:30.250Z",
            "2026-11-26 15:45:30 +0530|2026-11-26T10:15:30.000Z",
            "2026-11-26 15:45:30+05:30|2026-11-26T10:15:30.000Z",
            "2026-11-26 15:45:30 IST|2026-11-26T10:15:30.000Z",
            "2026-11-26 10:15:30 UTC|2026-11-26T10:15:30.000Z",
            "2026-11-26 10:15:30 gmt|2026-11-26T10:15:30.000Z",
            "2026-11-26 10:15:30Z|2026-11-26T10:15:30.000Z",
            "2026-11-26 10:15:30UTC|2026-11-26T10:15:30.000Z",
            "2026-11-26 15:45:30IST|2026-11-26T10:15:30.000Z",
            "26 Nov 2026 10:15 Utc|2026-11-26T10:15:00.000Z",
            // date only
            "2026-11-26|2026-11-26T00:00:00.000Z",
            "2026/11/26|2026-11-26T00:00:00.000Z",
            "2026.11.26|2026-11-26T00:00:00.000Z",
            "2026-1-5|2026-01-05T00:00:00.000Z",
            // other separators and day first
            "2026/11/26 10:15:30|2026-11-26T10:15:30.000Z",
            "26-11-2026|2026-11-26T00:00:00.000Z",
            "26-11-2026 10:15:30|2026-11-26T10:15:30.000Z",
            "26.11.2026 10:15|2026-11-26T10:15:00.000Z",
            // month names
            "26-Nov-2026|2026-11-26T00:00:00.000Z",
            "26-nov-2026 5:22:10 PM|2026-11-26T17:22:10.000Z",
            "26 Nov 2026 17:22:10|2026-11-26T17:22:10.000Z",
            "26 November 2026|2026-11-26T00:00:00.000Z",
            "Nov 26, 2026|2026-11-26T00:00:00.000Z",
            "November 26, 2026 5:22 PM|2026-11-26T17:22:00.000Z",
            "Nov 26, 2026 5:22:10 pm|2026-11-26T17:22:10.000Z",
            "Nov 26, 2026 12:05 AM|2026-11-26T00:05:00.000Z",
            "Thu, 26 Nov 2026 17:22:10 GMT|2026-11-26T17:22:10.000Z",
            // slash separated: used when only one reading is valid, or both readings are the same date
            "26/11/2026|2026-11-26T00:00:00.000Z",
            "11/26/2026|2026-11-26T00:00:00.000Z",
            "26/11/2026 17:22:10|2026-11-26T17:22:10.000Z",
            "11/26/2026 5:22 PM|2026-11-26T17:22:00.000Z",
            "5/5/2026|2026-05-05T00:00:00.000Z",
            // compact forms
            "20261126|2026-11-26T00:00:00.000Z",
            "20261126172210|2026-11-26T17:22:10.000Z",
            "20261126T172210Z|2026-11-26T17:22:10.000Z",
            "20261126T172210+0530|2026-11-26T11:52:10.000Z",
            // epoch in seconds, milliseconds, microseconds, nanoseconds, with decimals and as an exponent
            "1795688130|2026-11-26T10:15:30.000Z",
            "1795688130000|2026-11-26T10:15:30.000Z",
            "1795688130123456|2026-11-26T10:15:30.123Z",
            "1795688130123456789|2026-11-26T10:15:30.123Z",
            "1795688130.5|2026-11-26T10:15:30.500Z",
            "1.7956881305E9|2026-11-26T10:15:30.500Z",
            // surrounding and repeated spaces
            "  2026-11-26T10:15:30Z  |2026-11-26T10:15:30.000Z",
            "2026-11-26   10:15:30|2026-11-26T10:15:30.000Z"
    })
    void supportedFormats_becomeIsoUtc(String raw, String expected) {
        assertEquals(expected, ProgressDateNormaliser.toIsoUtc(raw, FALLBACK));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "not a date", "garbage 2026", "2026-13-45", "2026-02-30", "2026-11-31", "2026", "12345",
            "26/13/2026", "01/02/2026", "02/01/2026", "Mon, 26 Nov 2026 17:22:10 GMT", "26 Nov 2026 25:00:00", "-1795688130",
            "99999999999999999999999", "UTC", "IST", "IS", "2026-11-26 10:15:30 xUTC", " GMT"})
    void emptyAmbiguousOrUnrecognisedDate_isReplacedByTheFallback(String raw) {
        assertEquals(FALLBACK, ProgressDateNormaliser.toIsoUtc(raw, FALLBACK));
    }

    @Test
    void veryLongText_isNotParsed_andIsReplacedByTheFallback() {
        String longNumber = "1".repeat(100_000);
        String longText = "2026-11-25 " + " ".repeat(100) + "17:22:10";

        assertEquals(FALLBACK, ProgressDateNormaliser.toIsoUtc(longNumber, FALLBACK));
        assertEquals(FALLBACK, ProgressDateNormaliser.toIsoUtc(longText, FALLBACK));
    }

    @Test
    void fallbackInAnotherSupportedFormat_isNormalisedToo() {
        assertEquals("2026-11-20T08:00:00.000Z", ProgressDateNormaliser.toIsoUtc(null, "2026-11-20T08:00:00+0000"));
    }

    @Test
    void unreadableDateAndFallback_becomeTheCurrentTime() {
        Instant before = Instant.now().minusSeconds(1);

        String result = ProgressDateNormaliser.toIsoUtc("garbage", null);

        Instant parsed = assertDoesNotThrow(() -> Instant.parse(result));
        assertTrue(!parsed.isBefore(before) && !parsed.isAfter(Instant.now().plusSeconds(1)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"2026-11-25T17:22:10+0000", "25-Nov-2026 5:22:10 PM", "1795688130123456789", "20261125T172210Z"})
    void outputIsAlwaysParsableByTheCertificateStep(String raw) {
        String normalised = ProgressDateNormaliser.toIsoUtc(raw, FALLBACK);

        assertDoesNotThrow(() -> Instant.parse(normalised));
    }
}
