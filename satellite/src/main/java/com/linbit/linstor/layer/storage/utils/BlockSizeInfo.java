package com.linbit.linstor.layer.storage.utils;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.utils.MathUtils;
import com.linbit.utils.SymbolicLinkResolver;

import static com.linbit.linstor.layer.storage.BlockSizeConsts.DFLT_DISC_GRAN;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.DFLT_LOG_BLK_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.DFLT_OPT_IO_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.DFLT_PHY_IO_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MAX_DISC_GRAN;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MAX_LOG_BLK_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MAX_OPT_IO_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MAX_PHY_IO_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MIN_DISC_GRAN;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MIN_LOG_BLK_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MIN_OPT_IO_SIZE;
import static com.linbit.linstor.layer.storage.BlockSizeConsts.MIN_PHY_IO_SIZE;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

public class BlockSizeInfo
{
    private static final int DFLT_BUF_SIZE_FOR_NUMBERS = 32;
    private static final Path SYS_CLASS_BLOCK = Path.of("/sys/class/block");
    private static final Path SYS_DEV_BLOCK = Path.of("/sys/dev/block");
    private static final int S_IFMT = 0170000;
    private static final int S_IFBLK = 0060000;
    private static final String QUEUE_DIR = "queue";
    private static final String PARTITION_FILE = "partition";
    private static final String QUEUE_LOG_BLK_SIZE = "logical_block_size";
    private static final String QUEUE_PHY_BLK_SIZE = "physical_block_size";
    private static final String QUEUE_OPT_IO_SIZE = "optimal_io_size";
    private static final String QUEUE_DISC_GRAN = "discard_granularity";

    /**
     * Determines the blocksize, aka minimum I/O size, for the specified backing storage path.
     *
     * See {@link #getPhysicalBlockSize(Path)}.
     *
     * @param storageObjPath Backing storage path
     * @return Block size, aka minimum I/O size, where 512L &lt;= blocksize &lt;= 4096L
     */
    public static long getPhysicalBlockSize(final String storageObjPath)
    {
        final Path storageObj = Path.of(storageObjPath);
        return getPhysicalBlockSize(storageObj);
    }

    /**
     * <p>Determines the block size, aka minimum I/O size, for the specified backing storage path.</p>
     *
     * <p>If the specified path is a symbolic link, then an attempt is made to resolve symbolic links
     * until the actual block device special file is found. The file name of this file (or, if that is not a
     * kernel device name, its device number) is then used to find the
     * <code>/sys/class/block/.../queue/physical_block_size</code> file in the Linux kernel
     * pseudo-filesystem (of the containing disk, if the block device is a partition).
     * We deliberately do <b>not</b> use <code>minimum_io_size</code> since (by documentation, see
     * https://raw.githubusercontent.com/torvalds/linux/refs/heads/master/Documentation/ABI/stable/sysfs-block
     * for more information) that is the "preferred minimum I/O size".</p>
     *
     * <p>A default block size of IO_SIZE_DFLT is returned in case of a failure to determine a valid block size.</p>
     *
     * @param storageObjRef Backing storage Path
     * @return Block size, aka minimum I/O size, where MIN_IO_SIZE &lt;= blocksize &lt;= MAX_IO_SIZE
     */
    public static long getPhysicalBlockSize(final Path storageObjRef)
    {
        return getSize(storageObjRef, QUEUE_PHY_BLK_SIZE, DFLT_PHY_IO_SIZE, MIN_PHY_IO_SIZE, MAX_PHY_IO_SIZE);
    }

    /**
     * Returns <code>/sys/class/block/.../queue/logical_block_size</code> of the given device. This is the unit the
     * kernel requires for the offset and the length of O_DIRECT IO on that device.
     *
     * <p>DFLT_LOG_BLK_SIZE is returned if the value cannot be determined, for example because the given path is
     * not a block device.</p>
     */
    public static long getLogicalBlockSize(final Path storageObjRef)
    {
        return getSize(storageObjRef, QUEUE_LOG_BLK_SIZE, DFLT_LOG_BLK_SIZE, MIN_LOG_BLK_SIZE, MAX_LOG_BLK_SIZE);
    }

    /**
     * Returns <code>/sys/class/block/.../queue/optimal_io_size</code> of the given device.
     *
     */
    public static long getOptimalIoSize(final Path storageObjRef)
    {
        return getSize(storageObjRef, QUEUE_OPT_IO_SIZE, DFLT_OPT_IO_SIZE, MIN_OPT_IO_SIZE, MAX_OPT_IO_SIZE);
    }

    /**
     * Returns <code>/sys/class/block/.../queue/discard_granularity</code> of the given device.
     * A value of 0 means the device does not support discard operations.
     */
    public static long getDiscardGranularity(final Path storageObjRef)
    {
        return getSize(storageObjRef, QUEUE_DISC_GRAN, DFLT_DISC_GRAN, MIN_DISC_GRAN, MAX_DISC_GRAN);
    }

    /**
     * Reads all queue limits from one resolved sysfs directory before returning a measurement.
     * Unlike the individual getters, this never substitutes defaults for unreadable or malformed values.
     * A zero optimal I/O size or discard granularity is a valid measured value.
     *
     * @throws IOException if the device cannot be resolved or any queue limit cannot be read
     */
    public static BlockSizes readBlockSizes(final Path storageObjRef) throws IOException
    {
        return readBlockSizesFromQueue(getQueueDir(storageObjRef));
    }

    static BlockSizes readBlockSizesFromQueue(final Path queueDirRef) throws IOException
    {
        return new BlockSizes(
            readSize(queueDirRef.resolve(QUEUE_PHY_BLK_SIZE), MIN_PHY_IO_SIZE, MAX_PHY_IO_SIZE),
            readSize(queueDirRef.resolve(QUEUE_OPT_IO_SIZE), MIN_OPT_IO_SIZE, MAX_OPT_IO_SIZE),
            readSize(queueDirRef.resolve(QUEUE_DISC_GRAN), MIN_DISC_GRAN, MAX_DISC_GRAN)
        );
    }

    public record BlockSizes(long physicalBlockSize, long optimalIoSize, long discardGranularity)
    {
    }

    /**
     * Returns the sysfs <code>queue</code> directory holding the queue limits of the given device (of the
     * containing disk, if the device is a partition).
     *
     * @throws IOException if the device cannot be found in sysfs or has no <code>queue</code> directory, so that
     *     every value read from it would only be a default
     */
    public static Path getQueueDir(final Path storageObjRef) throws IOException
    {
        return getQueueDir(SYS_CLASS_BLOCK, SYS_DEV_BLOCK, BlockSizeInfo::getDevNumber, storageObjRef);
    }

    static Path getQueueDir(
        final Path sysClassBlockRef,
        final Path sysDevBlockRef,
        final DevNumberResolver devNumberResolverRef,
        final Path storageObjRef
    )
        throws IOException
    {
        final Path queueDir = findQueueDir(
            sysClassBlockRef,
            sysDevBlockRef,
            devNumberResolverRef,
            SymbolicLinkResolver.resolveSymLink(storageObjRef)
        );
        if (!Files.isDirectory(queueDir))
        {
            throw new IOException("No queue directory for block device \"" + storageObjRef + "\": " + queueDir);
        }
        return queueDir;
    }

    /**
     * Returns the device number of the given block device special file as <code>major:minor</code>, the name of its
     * entry in <code>/sys/dev/block</code>.
     *
     * @throws IOException if the file is not a block device special file
     */
    static String getDevNumber(final Path blockDeviceRef) throws IOException
    {
        final Map<String, Object> attrs;
        try
        {
            attrs = Files.readAttributes(blockDeviceRef, "unix:mode,rdev");
        }
        catch (UnsupportedOperationException | IllegalArgumentException exc)
        {
            throw new IOException("Cannot read the device number of " + blockDeviceRef, exc);
        }
        final int mode = (Integer) attrs.get("mode");
        if ((mode & S_IFMT) != S_IFBLK)
        {
            throw new IOException("Not a block device special file: " + blockDeviceRef);
        }
        final long rdev = (Long) attrs.get("rdev");
        // Linux dev_t encoding, see major() and minor() in glibc's sys/sysmacros.h
        final long major = ((rdev >>> 32) & 0xFFFFF000L) | ((rdev >>> 8) & 0x00000FFFL);
        final long minor = ((rdev >>> 12) & 0xFFFFFF00L) | (rdev & 0x000000FFL);
        return major + ":" + minor;
    }

    private static long getSize(
        final Path storageObjRef,
        final String queueIdRef,
        final long dfltValRef,
        final long minValRef,
        final long maxValRef
    )
    {
        return getSize(
            SYS_CLASS_BLOCK,
            SYS_DEV_BLOCK,
            BlockSizeInfo::getDevNumber,
            storageObjRef,
            queueIdRef,
            dfltValRef,
            minValRef,
            maxValRef
        );
    }

    static long getSize(
        final Path sysClassBlockRef,
        final Path sysDevBlockRef,
        final DevNumberResolver devNumberResolverRef,
        final Path storageObjRef,
        final String queueIdRef,
        final long dfltValRef,
        final long minValRef,
        final long maxValRef
    )
    {
        long ret = dfltValRef;
        try
        {
            final Path blockDevice = SymbolicLinkResolver.resolveSymLink(storageObjRef);
            final Path infoSource = findQueueDir(sysClassBlockRef, sysDevBlockRef, devNumberResolverRef, blockDevice)
                .resolve(queueIdRef);

            ret = readSize(infoSource, minValRef, maxValRef);
        }
        catch (IOException ignored)
        {
        }
        return ret;
    }

    private static long readSize(final Path infoSourceRef, final long minValRef, final long maxValRef)
        throws IOException
    {
        try (InputStream fileIn = Files.newInputStream(infoSourceRef))
        {
            final byte[] data = fileIn.readNBytes(DFLT_BUF_SIZE_FOR_NUMBERS);
            final String numberStr = new String(data, StandardCharsets.UTF_8).trim();
            try
            {
                return MathUtils.bounds(minValRef, Long.parseLong(numberStr), maxValRef);
            }
            catch (NumberFormatException exc)
            {
                throw new IOException("Invalid block device queue limit: " + infoSourceRef, exc);
            }
        }
    }

    /**
     * Only whole disks have a <code>queue</code> directory in sysfs. A partition shares the request queue of
     * the disk containing it, which is the parent directory of the partition's sysfs directory.
     *
     * The sysfs directory is looked up by the name of the device special file in <code>/sys/class/block</code>
     * first. That name is the kernel's device name only if the special file was created by udev or devtmpfs;
     * LVM creates <code>/dev/mapper/&lt;vg&gt;-&lt;lv&gt;</code> as a special file of its own (instead of a symlink
     * to <code>../dm-N</code>) when udev does not manage <code>/dev</code>, e.g. inside a container. Such a device is
     * found by its device number in <code>/sys/dev/block</code>.
     */
    private static Path findQueueDir(
        final Path sysClassBlockRef,
        final Path sysDevBlockRef,
        final DevNumberResolver devNumberResolverRef,
        final Path blockDeviceRef
    )
        throws IOException
    {
        final @Nullable Path blockDeviceName = blockDeviceRef.getFileName();
        final @Nullable Path byName = blockDeviceName == null ?
            null :
            sysClassBlockRef.resolve(blockDeviceName.toString());
        // /sys/class/block/<dev> and /sys/dev/block/<major>:<minor> are symlinks into /sys/devices/..., resolve them
        // so that getParent() is the disk
        final Path sysDevDir;
        if (byName != null && Files.exists(byName))
        {
            sysDevDir = byName.toRealPath();
        }
        else
        {
            sysDevDir = sysDevBlockRef.resolve(devNumberResolverRef.getDevNumber(blockDeviceRef)).toRealPath();
        }
        Path queueDir = sysDevDir.resolve(QUEUE_DIR);
        if (!Files.isDirectory(queueDir) && Files.exists(sysDevDir.resolve(PARTITION_FILE)))
        {
            final @Nullable Path diskDir = sysDevDir.getParent();
            if (diskDir != null)
            {
                queueDir = diskDir.resolve(QUEUE_DIR);
            }
        }
        return queueDir;
    }

    @FunctionalInterface
    interface DevNumberResolver
    {
        String getDevNumber(Path blockDevice) throws IOException;
    }
}
