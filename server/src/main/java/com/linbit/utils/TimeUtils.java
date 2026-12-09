package com.linbit.utils;

import com.linbit.linstor.annotation.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class TimeUtils
{
    // this needs to stay the same since journalctl needs the date this way
    public static final DateTimeFormatter JOURNALCTL_DF = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    public static final DateTimeFormatter DTF_NO_SPACE = DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss");
    public static final DateTimeFormatter DTF_NO_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    public static final DateTimeFormatter DTF_ISO_8601_FOR_RENAME = DateTimeFormatter.ofPattern(
        "yyyy-MM-dd'T'HH-mm-ss-SSS"
    );
    /** callers count in milliseconds */
    private static final Duration MAX_DURATION = Duration.ofMillis(Long.MAX_VALUE);
    private static final Pattern DURATION_NUMBER_PATTERN = Pattern.compile("-?[0-9]{1,18}");
    private static final Pattern DURATION_PART_PATTERN = Pattern.compile("([0-9]{1,18})(ms|[smhd])");

    /**
     * ATTENTION: DateTimeFormatter.ofPattern("X") requires an {@link ChronoField#OFFSET_SECONDS} (which results in "Z"
     * or "+0100" string). LocalDateTime does NOT have such that {@link ChronoField}. If you want to use a format with
     * such an offset use {@link #toLocalZonedDateTime(long)} instead of this method.
     */
    public static LocalDateTime millisToDate(long millis)
    {
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneId.systemDefault());
    }

    public static ZonedDateTime toLocalZonedDateTime(long millis)
    {
        return millisToDate(millis).atZone(ZoneId.systemDefault());
    }

    public static long getEpochMillis(LocalDateTime date)
    {
        return date.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    public static String getRenameTime()
    {
        return getRenameTime(now());
    }

    public static String getRenameTime(LocalDateTime nowRef)
    {
        return DTF_ISO_8601_FOR_RENAME.format(nowRef);
    }

    public static LocalDateTime now()
    {
        return LocalDateTime.now(ZoneOffset.systemDefault());
    }

    /**
     * Parses a duration: numbers with the units d, h, m, s and ms, like "90s", "40m" or "1h30m". Each unit at most
     * once, the longer units first.
     *
     * <p>A number without unit counts in the given base unit, and may be negative for properties that give negative
     * numbers a meaning of their own. Units shorter than the base unit are not accepted then, instead of cutting them
     * off. Without a base unit a number needs its unit, only a plain "0" does not.</p>
     *
     * @param baseUnit null if a number without unit has no meaning
     * @return a duration whose milliseconds fit into a long
     * @throws IllegalArgumentException if the string is no such duration
     */
    public static Duration parseDuration(String durationStr, @Nullable TimeUnit baseUnit)
    {
        Duration ret = Duration.ZERO;
        try
        {
            if (DURATION_NUMBER_PATTERN.matcher(durationStr).matches())
            {
                long amount = Long.parseLong(durationStr);
                if (baseUnit != null)
                {
                    ret = Duration.of(amount, baseUnit.toChronoUnit());
                }
                else
                if (amount != 0)
                {
                    throw invalidDuration(durationStr, "the number needs a unit");
                }
            }
            else
            {
                Matcher matcher = DURATION_PART_PATTERN.matcher(durationStr);
                @Nullable TimeUnit previousUnit = null;
                int pos = 0;
                while (pos < durationStr.length())
                {
                    matcher.region(pos, durationStr.length());
                    if (!matcher.lookingAt())
                    {
                        throw invalidDuration(durationStr, "numbers with the units d, h, m, s or ms expected");
                    }
                    TimeUnit unit = durationUnit(matcher.group(2));
                    if (previousUnit != null && unit.compareTo(previousUnit) >= 0)
                    {
                        throw invalidDuration(durationStr, "each unit at most once, the longer units first");
                    }
                    if (baseUnit != null && unit.compareTo(baseUnit) < 0)
                    {
                        throw invalidDuration(durationStr, "'" + matcher.group(2) + "' is too short a unit here");
                    }
                    ret = ret.plus(Duration.of(Long.parseLong(matcher.group(1)), unit.toChronoUnit()));
                    previousUnit = unit;
                    pos = matcher.end();
                }
                if (previousUnit == null)
                {
                    throw invalidDuration(durationStr, "numbers with the units d, h, m, s or ms expected");
                }
            }
            if (ret.abs().compareTo(MAX_DURATION) > 0)
            {
                throw invalidDuration(durationStr, "it is too long");
            }
        }
        catch (ArithmeticException exc)
        {
            throw invalidDuration(durationStr, "it is too long");
        }
        return ret;
    }

    private static TimeUnit durationUnit(String unitStr)
    {
        return switch (unitStr)
        {
            case "ms" -> TimeUnit.MILLISECONDS;
            case "s" -> TimeUnit.SECONDS;
            case "m" -> TimeUnit.MINUTES;
            case "h" -> TimeUnit.HOURS;
            default -> TimeUnit.DAYS;
        };
    }

    private static IllegalArgumentException invalidDuration(String durationStr, String reason)
    {
        return new IllegalArgumentException("'" + durationStr + "' is not a valid duration: " + reason);
    }

    /**
     * Formats a duration with the units of {@link #parseDuration}, down to seconds: "1h30m", "45s", "0s".
     */
    public static String formatDuration(Duration duration)
    {
        StringBuilder sb = new StringBuilder();
        appendDurationPart(sb, duration.toDays(), "d");
        appendDurationPart(sb, duration.toHoursPart(), "h");
        appendDurationPart(sb, duration.toMinutesPart(), "m");
        appendDurationPart(sb, duration.toSecondsPart(), "s");
        return sb.isEmpty() ? "0s" : sb.toString();
    }

    private static void appendDurationPart(StringBuilder sb, long amount, String unit)
    {
        if (amount > 0)
        {
            sb.append(amount).append(unit);
        }
    }

    private TimeUtils()
    {
        // utils-class, do not allow instance
    }


}
