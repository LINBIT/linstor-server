package com.linbit.linstor.dbdrivers;

import java.io.File;
import java.nio.channels.FileChannel;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.h2.store.fs.FilePath;
import org.h2.store.fs.FilePathWrapper;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class H2DsyncFilePathTest
{
    @Rule
    public TemporaryFolder tmpDir = new TemporaryFolder();

    @Before
    public void setUp()
    {
        H2DsyncFilePath.register();
    }

    @Test
    public void toDsyncUrlRewritesFileUrls()
    {
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb",
            H2FormatUtils.toDsyncUrl("jdbc:h2:/var/lib/linstor/linstordb")
        );
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb;WRITE_DELAY=0",
            H2FormatUtils.toDsyncUrl("jdbc:h2:file:/var/lib/linstor/linstordb;WRITE_DELAY=0")
        );
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb",
            H2FormatUtils.toDsyncUrl("jdbc:h2:dsync:/var/lib/linstor/linstordb")
        );
    }

    @Test
    public void toDsyncUrlKeepsNonFileUrls()
    {
        assertEquals("jdbc:h2:mem:linstor", H2FormatUtils.toDsyncUrl("jdbc:h2:mem:linstor"));
        assertEquals("jdbc:h2:tcp://host/db", H2FormatUtils.toDsyncUrl("jdbc:h2:tcp://host/db"));
        assertEquals("jdbc:postgresql://host/db", H2FormatUtils.toDsyncUrl("jdbc:postgresql://host/db"));
    }

    @Test
    public void durabilityOptionsAreAppendedAndSelectDsync()
    {
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb;WRITE_DELAY=0;RETENTION_TIME=0",
            H2FormatUtils.withDurabilityOptions("jdbc:h2:/var/lib/linstor/linstordb", 0, 0)
        );
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb;WRITE_DELAY=0;RETENTION_TIME=1000",
            H2FormatUtils.withDurabilityOptions("jdbc:h2:/var/lib/linstor/linstordb", 0, 1000)
        );
    }

    @Test
    public void nonZeroWriteDelayDoesNotSelectDsync()
    {
        assertEquals(
            "jdbc:h2:/var/lib/linstor/linstordb;WRITE_DELAY=500;RETENTION_TIME=45000",
            H2FormatUtils.withDurabilityOptions("jdbc:h2:/var/lib/linstor/linstordb", 500, 45000)
        );
    }

    @Test
    public void optionsInTheUrlTakePrecedence()
    {
        assertEquals(
            "jdbc:h2:/var/lib/linstor/linstordb;write_delay=500;RETENTION_TIME=0",
            H2FormatUtils.withDurabilityOptions("jdbc:h2:/var/lib/linstor/linstordb;write_delay=500", 0, 0)
        );
        assertEquals(
            "jdbc:h2:dsync:/var/lib/linstor/linstordb;RETENTION_TIME=45000;WRITE_DELAY=0",
            H2FormatUtils.withDurabilityOptions("jdbc:h2:/var/lib/linstor/linstordb;RETENTION_TIME=45000", 0, 0)
        );
    }

    @Test
    public void durabilityOptionsKeepNonFileUrls()
    {
        assertEquals("jdbc:h2:mem:linstor", H2FormatUtils.withDurabilityOptions("jdbc:h2:mem:linstor", 0, 0));
        assertEquals(
            "jdbc:postgresql://host/db",
            H2FormatUtils.withDurabilityOptions("jdbc:postgresql://host/db", 0, 0)
        );
    }

    @Test
    public void basePathIgnoresDsyncPrefix()
    {
        assertEquals(
            Paths.get("/var/lib/linstor/linstordb"),
            H2FormatUtils.h2DbBasePathFromUrl("jdbc:h2:dsync:/var/lib/linstor/linstordb;WRITE_DELAY=0")
        );
    }

    @Test
    public void databaseFileIsOpenedWithDsyncMode() throws Exception
    {
        RecordingFilePath.OPENED.clear();
        FilePath.register(new RecordingFilePath());

        // dsync: on top of the recording file system, so that the mode passed down is visible
        String dbPath = new File(tmpDir.getRoot(), "db").getAbsolutePath();
        try (
            Connection con = DriverManager.getConnection(
                "jdbc:h2:dsync:" + RecordingFilePath.SCHEME + ":" + dbPath + ";WRITE_DELAY=0"
            );
            Statement stmt = con.createStatement())
        {
            stmt.execute("CREATE TABLE T (ID INT PRIMARY KEY)");
        }

        assertTrue(RecordingFilePath.OPENED.toString(), RecordingFilePath.OPENED.contains("db.mv.db:rwd"));
        assertFalse(RecordingFilePath.OPENED.toString(), RecordingFilePath.OPENED.contains("db.mv.db:rw"));
    }

    @Test
    public void databaseWrittenWithDsyncIsReadableWithoutPrefix() throws Exception
    {
        String dbPath = new File(tmpDir.getRoot(), "db").getAbsolutePath();
        try (
            Connection con = DriverManager.getConnection(
                H2FormatUtils.toDsyncUrl("jdbc:h2:" + dbPath + ";WRITE_DELAY=0;RETENTION_TIME=0")
            );
            Statement stmt = con.createStatement())
        {
            stmt.execute("CREATE TABLE T (ID INT PRIMARY KEY)");
            stmt.execute("INSERT INTO T VALUES (42)");
        }
        assertTrue(new File(dbPath + H2FormatUtils.MV_DB_SUFFIX).isFile());

        try (
            Connection con = DriverManager.getConnection("jdbc:h2:" + dbPath);
            Statement stmt = con.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT ID FROM T"))
        {
            assertTrue(rs.next());
            assertEquals(42, rs.getInt(1));
        }
    }

    /**
     * Records "fileName:mode" of every opened file
     */
    public static class RecordingFilePath extends FilePathWrapper
    {
        static final String SCHEME = "recording";
        static final List<String> OPENED = new ArrayList<>();

        @Override
        public FileChannel open(String mode) throws java.io.IOException
        {
            synchronized (OPENED)
            {
                OPENED.add(getBase().getName() + ":" + mode);
            }
            return super.open(mode);
        }

        @Override
        public String getScheme()
        {
            return SCHEME;
        }
    }
}
