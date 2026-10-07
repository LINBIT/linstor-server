package com.linbit.utils;

import com.linbit.linstor.annotation.Nullable;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.StringJoiner;

/**
 * Utility methods for string manipulation.
 *
 * @author rpeinthor
 */
public class StringUtils
{
    private static final char[] ALPHA_NUM = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890"
        .toCharArray();

    /**
     * Joins a collection into a string with the given delimeter.
     * @param col collection to join.
     * @param delim delimeter to use or separation.
     * @return A string concatenated with the specified delim.
     */
    public static String join(Collection<?> col, String delim)
    {
        StringBuilder sb = new StringBuilder();
        Iterator<?> iter = col.iterator();
        if (iter.hasNext())
        {
            sb.append(Objects.toString(iter.next()));
        }
        while (iter.hasNext())
        {
            sb.append(delim);
            sb.append(Objects.toString(iter.next()));
        }
        return sb.toString();
    }

    /**
     * Shorthand version to join a collection, separater is ",".
     */
    public static String join(Collection<?> col)
    {
        return join(col, ",");
    }

    /**
     * Convenience method delegating the call to {@link #join(String, Object...)} in a
     * typesafe way
     *
     */
    public static String join(String delimiter, String... array)
    {
        return join(delimiter, (Object[]) array);
    }

    public static String join(String delimiter, Object... array)
    {
        StringBuilder sb = new StringBuilder();
        for (Object element : array)
        {
            sb.append(element).append(delimiter);
        }
        sb.setLength(sb.length() - delimiter.length());
        return sb.toString();
    }

    public static String firstLetterCaps(String string)
    {
        return string.substring(0, 1).toUpperCase() + string.substring(1);
    }

    public static boolean isEmpty(@Nullable String string)
    {
        return string == null || string.isEmpty();
    }

    public static String[] concat(String[] array, Collection<String> list)
    {
        List<String> result = new ArrayList<>(Arrays.asList(array));
        result.addAll(list);
        return result.toArray(new String[result.size()]);
    }

    public static String[] concat(String[] array1, String... array2)
    {
        String[] result = new String[array1.length + array2.length];
        System.arraycopy(array1, 0, result, 0, array1.length);
        System.arraycopy(array2, 0, result, array1.length, array2.length);
        return result;
    }

    public static String repeat(String repeatedElement, String glue, int times)
    {
        StringBuilder sb = new StringBuilder();
        if (times > 0)
        {
            sb.append(repeatedElement);
        }
        for (int idx = 1; idx < times; ++idx)
        {
            sb.append(glue).append(repeatedElement);
        }
        return sb.toString();
    }

    public static List<String> asStrList(Collection<?> collection)
    {
        List<String> ret = new ArrayList<>();
        if (collection != null)
        {
            for (Object obj : collection)
            {
                ret.add(Objects.toString(obj));
            }
        }
        return ret;
    }

    /**
     * Check if the given propValue is "true" or "yes".
     * @param propValue Linstor property string
     * @return true if value is "Yes" or "True" case-insensitive
     */
    public static boolean propTrueOrYes(@Nullable String propValue)
    {
        return propValue != null && (propValue.equalsIgnoreCase("true") || propValue.equalsIgnoreCase("yes"));
    }

    /**
     * Check if the given propValue is null or "true" (case-insensitive)
     * @param propValue Linstor property string
     * @return true if value is "true" (case-insensitive) or {@code null}
     */
    public static boolean propTrueOrNull(@Nullable String propValue)
    {
        return propValue == null || "true".equalsIgnoreCase(propValue);
    }

    /**
     * Check if the given propValue is null or "false"
     * @param propValue Linstor property string
     * @return true if value is null or "FaLsE" case-insensitive
     */
    public static boolean propFalseOrNull(@Nullable String propValue)
    {
        return propValue == null || "false".equalsIgnoreCase(propValue);
    }

    /**
     * Create a random string from candidateChars
     * @param candidateChars chars to take in the random string
     * @param length length of the resulting string
     * @return random string
     */
    public static String randomString(char[] candidateChars, int length)
    {
        StringBuilder sb = new StringBuilder();
        Random random = new SecureRandom();
        for (int i = 0; i < length; i++)
        {
            sb.append(candidateChars[random.nextInt(candidateChars.length)]);
        }

        return sb.toString();
    }

    /**
     * Create a random string with only alphanumeric[a-zA-Z0-9] characters.
     * @param length length of the resulting string
     * @return random string
     */
    public static String randomAlphaNumString(int length)
    {
        return randomString(ALPHA_NUM, length);
    }

    /**
     * sorts in this order:
     * "a", "b", null
     */
    public static int compareToNullable(@Nullable String a, @Nullable String b)
    {
        int cmp;
        if (a != null)
        {
            if (b != null)
            {
                cmp = a.compareTo(b);
            }
            else
            {
                cmp = -1;
            }
        }
        else
        {
            if (b != null)
            {
                cmp = 1;
            }
            else
            {
                cmp = 0;
            }
        }
        return cmp;
    }

    public static List<String> toUpperList(List<String> listRef)
    {
        List<String> ret = new ArrayList<>();
        for (String str : listRef)
        {
            ret.add(str.toUpperCase());
        }
        return ret;
    }

    public static class ConditionalStringJoiner
    {
        private final StringJoiner stringJoiner;

        public ConditionalStringJoiner(CharSequence delimiter)
        {
            stringJoiner = new StringJoiner(delimiter);
        }

        public ConditionalStringJoiner addIf(boolean condition, CharSequence charSequence)
        {
            if (condition)
            {
                stringJoiner.add(charSequence);
            }
            return this;
        }

        @Override
        public String toString()
        {
            return stringJoiner.toString();
        }
    }

    /**
     * Splits a string by the given regex, preserving trailing empty strings.
     * Unlike {@link String#split(String)}, this method uses a limit of -1 so
     * trailing empty strings are not discarded.
     */
    public static String[] split(String str, String regex)
    {
        return str.split(regex, -1);
    }

    private StringUtils()
    {
    }
}
