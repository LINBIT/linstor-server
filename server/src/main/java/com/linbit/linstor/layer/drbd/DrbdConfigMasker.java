package com.linbit.linstor.layer.drbd;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Hides secret values in DRBD configuration text, such as the content of a resource file, before it ends up in logs
 * or ErrorReports. Currently this is the value of the {@code shared-secret} option ({@code shared-secret "value";}).
 */
public final class DrbdConfigMasker
{
    public static final String MASK = "***";

    private static final String QUOTED = "\"(?:[^\"\\\\]|\\\\.)*\"?|'[^']*'?";
    /**
     * {@code shared-secret "value";}. Unquoted values only count when the statement ends after them, so that a message
     * merely mentioning shared-secret keeps its next word.
     */
    private static final Pattern SHARED_SECRET = Pattern.compile(
        "(shared-secret\\s+)(" + QUOTED + "|[^\\s;\"']+(?=\\s*;))"
    );

    private DrbdConfigMasker()
    {
    }

    public static String mask(String text)
    {
        Matcher matcher = SHARED_SECRET.matcher(text);
        StringBuilder sb = new StringBuilder();
        while (matcher.find())
        {
            String value = matcher.group(2);
            String masked;
            if (value.startsWith("\""))
            {
                masked = "\"" + MASK + "\"";
            }
            else if (value.startsWith("'"))
            {
                masked = "'" + MASK + "'";
            }
            else
            {
                masked = MASK;
            }
            matcher.appendReplacement(sb, Matcher.quoteReplacement(matcher.group(1) + masked));
        }
        matcher.appendTail(sb);
        return sb.toString();
    }
}
