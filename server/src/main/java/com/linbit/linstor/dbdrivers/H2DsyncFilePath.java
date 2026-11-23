package com.linbit.linstor.dbdrivers;

import java.io.IOException;
import java.nio.channels.FileChannel;

import org.h2.store.fs.FilePath;
import org.h2.store.fs.FilePathWrapper;

/**
 * H2 file system that opens the database file with O_DSYNC, so that every write H2 issues is on stable
 * storage before the write call returns. This gives the database file the behavior of a "sync" mount
 * without depending on how (or if) the directory of the database is mounted.
 *
 * <p>H2 accepts but ignores "ACCESS_MODE_DATA=rwd", the MVStore always opens its file with mode "rw".
 * Therefore the mode is changed here, one level below the MVStore.</p>
 *
 * <p>The file system is selected with the "dsync:" prefix in front of the database path, i.e.
 * "jdbc:h2:dsync:/var/lib/linstor/linstordb". The prefix is not part of the name of the file on disk,
 * the same file can still be opened without the prefix.</p>
 *
 * <p>Only useful together with "WRITE_DELAY=0", as otherwise H2 does not write on commit.</p>
 */
public class H2DsyncFilePath extends FilePathWrapper
{
    public static final String SCHEME = "dsync";

    private static final String MODE_RW = "rw";
    private static final String MODE_RW_DSYNC = "rwd";

    /**
     * H2 creates new instances through this constructor (see {@link FilePathWrapper#getPath(String)})
     */
    public H2DsyncFilePath()
    {
    }

    /**
     * Makes the "dsync:" prefix known to H2. Has to be called before the first connection is opened,
     * calling it more than once is harmless.
     */
    public static void register()
    {
        FilePath.register(new H2DsyncFilePath());
    }

    @Override
    public FileChannel open(String mode) throws IOException
    {
        String effectiveMode = mode;
        // only the database file itself, not H2's temporary files
        if (MODE_RW.equals(mode) && name.endsWith(H2FormatUtils.MV_DB_SUFFIX))
        {
            effectiveMode = MODE_RW_DSYNC;
        }
        return getBase().open(effectiveMode);
    }

    @Override
    public String getScheme()
    {
        return SCHEME;
    }
}
