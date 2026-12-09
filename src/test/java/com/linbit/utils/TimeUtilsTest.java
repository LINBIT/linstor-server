package com.linbit.utils;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TimeUtilsTest
{
    @Test
    public void parseDuration()
    {
        assertThat(TimeUtils.parseDuration("500ms", null)).isEqualTo(Duration.ofMillis(500));
        assertThat(TimeUtils.parseDuration("90s", null)).isEqualTo(Duration.ofSeconds(90));
        assertThat(TimeUtils.parseDuration("40m", null)).isEqualTo(Duration.ofMinutes(40));
        assertThat(TimeUtils.parseDuration("2h", null)).isEqualTo(Duration.ofHours(2));
        assertThat(TimeUtils.parseDuration("1d", null)).isEqualTo(Duration.ofDays(1));
        assertThat(TimeUtils.parseDuration("0", null)).isEqualTo(Duration.ZERO);
        assertThat(TimeUtils.parseDuration("0s", null)).isEqualTo(Duration.ZERO);
        assertThat(TimeUtils.parseDuration("007m", null)).isEqualTo(Duration.ofMinutes(7));
    }

    @Test
    public void parseDurationCompound()
    {
        assertThat(TimeUtils.parseDuration("1h30m", null)).isEqualTo(Duration.ofMinutes(90));
        assertThat(TimeUtils.parseDuration("1m30s", null)).isEqualTo(Duration.ofSeconds(90));
        assertThat(TimeUtils.parseDuration("1d500ms", null)).isEqualTo(Duration.ofDays(1).plusMillis(500));
        assertThat(TimeUtils.parseDuration("1d2h3m4s5ms", null))
            .isEqualTo(Duration.ofDays(1).plusHours(2).plusMinutes(3).plusSeconds(4).plusMillis(5));
        // an amount may exceed the next longer unit
        assertThat(TimeUtils.parseDuration("1h90m", null)).isEqualTo(Duration.ofMinutes(150));
    }

    @Test
    public void parseDurationInvalid()
    {
        String[] invalid = {
            "", " ", "m", "ms", "5 m", " 5m", "5m ", "5M", "5w", "5us", "-5m", "+5m", "1.5h", "1h30", "1h 30m",
            // each unit at most once, the longer units first
            "30m1h", "1m1m", "1s1ms1s", "5ms1s"
        };
        for (String durationStr : invalid)
        {
            assertInvalid(durationStr, null);
            assertInvalid(durationStr, TimeUnit.SECONDS);
        }
    }

    @Test
    public void parseDurationNumberNeedsBaseUnit()
    {
        for (String durationStr : new String[] {"5", "-1", "00", "3600"})
        {
            if (!durationStr.equals("00"))
            {
                assertInvalid(durationStr, null);
            }
        }
        assertThat(TimeUtils.parseDuration("00", null)).isEqualTo(Duration.ZERO);

        assertThat(TimeUtils.parseDuration("3600", TimeUnit.SECONDS)).isEqualTo(Duration.ofHours(1));
        assertThat(TimeUtils.parseDuration("3600", TimeUnit.MILLISECONDS)).isEqualTo(Duration.ofMillis(3600));
        assertThat(TimeUtils.parseDuration("720", TimeUnit.MINUTES)).isEqualTo(Duration.ofHours(12));
        assertThat(TimeUtils.parseDuration("0", TimeUnit.MINUTES)).isEqualTo(Duration.ZERO);
        // e.g. "wait forever" or "opt out" of some properties
        assertThat(TimeUtils.parseDuration("-1", TimeUnit.MINUTES)).isEqualTo(Duration.ofMinutes(-1));
        // a unit wins over the base unit
        assertThat(TimeUtils.parseDuration("1h", TimeUnit.SECONDS)).isEqualTo(Duration.ofHours(1));
        assertThat(TimeUtils.parseDuration("90s", TimeUnit.SECONDS)).isEqualTo(Duration.ofSeconds(90));
    }

    @Test
    public void parseDurationUnitShorterThanBaseUnit()
    {
        assertInvalid("500ms", TimeUnit.SECONDS);
        assertInvalid("1m500ms", TimeUnit.SECONDS);
        assertInvalid("90s", TimeUnit.MINUTES);
        assertInvalid("1h30m", TimeUnit.HOURS);

        assertThat(TimeUtils.parseDuration("500ms", TimeUnit.MILLISECONDS)).isEqualTo(Duration.ofMillis(500));
        assertThat(TimeUtils.parseDuration("1h30m", TimeUnit.MINUTES)).isEqualTo(Duration.ofMinutes(90));
    }

    @Test
    public void parseDurationTooLong()
    {
        // the longest ones whose milliseconds still fit into a long
        long maxDays = Long.MAX_VALUE / TimeUnit.DAYS.toMillis(1);
        assertThat(TimeUtils.parseDuration(maxDays + "d", null).toMillis()).isEqualTo(TimeUnit.DAYS.toMillis(maxDays));
        assertThat(TimeUtils.parseDuration("999999999999999999", TimeUnit.MILLISECONDS).toMillis())
            .isEqualTo(999_999_999_999_999_999L);

        assertInvalid((maxDays + 1) + "d", null);
        assertInvalid(maxDays + "d24h", null);
        assertInvalid("999999999999999999d", null);
        assertInvalid("999999999999999999", TimeUnit.SECONDS);
        assertInvalid("999999999999999999", TimeUnit.DAYS);
        assertInvalid("-999999999999999999", TimeUnit.DAYS);
        // more digits than a long has
        assertInvalid("9999999999999999999s", null);
        assertInvalid("9999999999999999999", TimeUnit.MILLISECONDS);
    }

    @Test
    public void formatDuration()
    {
        assertThat(TimeUtils.formatDuration(Duration.ZERO)).isEqualTo("0s");
        assertThat(TimeUtils.formatDuration(Duration.ofMillis(999))).isEqualTo("0s");
        assertThat(TimeUtils.formatDuration(Duration.ofSeconds(45))).isEqualTo("45s");
        assertThat(TimeUtils.formatDuration(Duration.ofSeconds(90))).isEqualTo("1m30s");
        assertThat(TimeUtils.formatDuration(Duration.ofMinutes(30))).isEqualTo("30m");
        assertThat(TimeUtils.formatDuration(Duration.ofMinutes(90))).isEqualTo("1h30m");
        assertThat(TimeUtils.formatDuration(Duration.ofHours(49).plusSeconds(1))).isEqualTo("2d1h1s");
    }

    @Test
    public void formatDurationOfParsedDuration()
    {
        for (String durationStr : new String[] {"45s", "40m", "2h", "1d", "1h30m", "1d2h3m4s"})
        {
            assertThat(TimeUtils.formatDuration(TimeUtils.parseDuration(durationStr, null))).isEqualTo(durationStr);
        }
    }

    private static void assertInvalid(String durationStr, TimeUnit baseUnit)
    {
        assertThatThrownBy(() -> TimeUtils.parseDuration(durationStr, baseUnit))
            .as("'%s' with base unit %s", durationStr, baseUnit)
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("'" + durationStr + "'");
    }
}
