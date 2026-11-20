package com.linbit.linstor.layer.drbd;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DrbdConfigMaskerTest
{
    private static final String SECRET = "Xq3vR7pLm2Zt9wKs";

    @Test
    public void resFileStatement()
    {
        String resFile = """
            resource "rsc"
            {
                net
                {
                    cram-hmac-alg     sha1;
                    shared-secret     "%s";
                }
                connection
                {
                    net
                    {
                        shared-secret "other secret";
                    }
                }
            }
            """.formatted(SECRET);

        String masked = DrbdConfigMasker.mask(resFile);

        assertFalse(masked.contains(SECRET));
        assertFalse(masked.contains("other secret"));
        assertTrue(masked.contains("shared-secret     \"***\";"));
        assertTrue(masked.contains("shared-secret \"***\";"));
        assertTrue(masked.contains("cram-hmac-alg     sha1;"));
    }

    @Test
    public void quotedValueWithEscapes()
    {
        assertEquals("shared-secret \"***\";", DrbdConfigMasker.mask("shared-secret \"a \\\"b\\\" c\";"));
    }

    @Test
    public void unquotedStatement()
    {
        assertEquals("shared-secret ***;", DrbdConfigMasker.mask("shared-secret " + SECRET + ";"));
    }

    @Test
    public void textMerelyMentioningTheOptionIsKept()
    {
        String text = "The shared-secret option was changed on the peer";

        assertEquals(text, DrbdConfigMasker.mask(text));
    }
}
