package com.linbit.linstor.layer.drbd.utils;

import com.linbit.ImplementationError;
import com.linbit.Platform;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.layer.storage.utils.BlockSizeInfo;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.StorageUtils;
import com.linbit.linstor.storage.utils.Commands;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.sun.nio.file.ExtendedOpenOption;

/**
 * Buffer for analyzing DRBD meta data superblock contents
 *
 * @author Robert Altnoeder &lt;robert.altnoeder@linbit.com&gt;
 */
public class MdSuperblockBuffer
{
    // DRBD's magic ID for detecting meta data
    // (DRBD 9.0.x)
    private static final int DRBD_MAGIC_ID = 0x8374026D;

    // Size of the DRBD superblock
    private static final int SUPERBLK_SIZE = 4096;

    // Bitwise AND mask for aligning to a 4k boundary
    private static final long ALIGN_4K_MASK = 0xFFFFFFFFFFFFF000L;

    // Values for generation identifier that indicate new metadata; that is, no initial sync has been performed
    private static final List<Long> INITIAL_GENERATION_OPTIONS = Arrays.asList(0x0L, 0x4L);

    /**
     * Number of peer slots in the superblock (DRBD_NODE_ID_MAX). The on-disk array always has this length,
     * independent of the max-peers value the meta data was created with.
     */
    public static final int PEER_SLOT_COUNT = 32;

    // Reserved u32 fields between al_stripe_size_4k and the peer slot array
    private static final int RESERVED_U32_BEFORE_PEERS = 2;

    // Reserved u32 fields at the end of each peer slot
    private static final int RESERVED_U32_PER_PEER = 2;

    /*
     * Per peer slot flags (MDF_PEER_* and MDF_NODE_EXISTS from drbd/drbd_int.h).
     * MDF_HAVE_BITMAP (1 << 31) is an in-memory flag only: DRBD strips it before writing the superblock and
     * derives it from bitmap_index != -1 when reading. Use PeerSlot#hasBitmap() instead.
     */
    public static final int MDF_PEER_CONNECTED = 1 << 0;
    public static final int MDF_PEER_OUTDATED = 1 << 1;
    public static final int MDF_PEER_FENCING = 1 << 2;
    public static final int MDF_PEER_FULL_SYNC = 1 << 3;
    public static final int MDF_PEER_DEVICE_SEEN = 1 << 4;
    public static final int MDF_PEER_DIVERGENCE_BITMAP = 1 << 5;
    public static final int MDF_PEER_BITMAP_AUTHORITATIVE = 1 << 6;
    public static final int MDF_NODE_EXISTS = 1 << 16;

    // Value of bitmap_index for a peer slot without an allocated bitmap
    public static final int NO_BITMAP_INDEX = -1;

    private static final byte[] ZEROES = new byte[SUPERBLK_SIZE];
    private static final ByteBuffer ZEROES_BUFFER;

    static
    {
        Arrays.fill(ZEROES, (byte) 0);
        ZEROES_BUFFER = ByteBuffer.wrap(ZEROES);
        ZEROES_BUFFER.limit(ZEROES_BUFFER.capacity());
    }

    private long mdEffectiveSize;
    private long mdCurrentGen;
    private long mdDeviceGen;
    private int mdFlags;
    private int mdMagic;
    private int mdSize;
    private int mdAlOffset;
    private int mdAlExtents;
    private int mdBitmapOffset;
    private int mdBitmapBitBlocksize;
    private int mdMaxBioSize;
    private int mdMaxPeers;
    private int mdNodeId;
    private int mdAlStripes;
    private int mdAlStripeSize;

    // null unless the superblock was read with parsePeers == true
    private @Nullable List<PeerSlot> mdPeerSlots;

    private static long getFileSize(ExtCmdFactory extCmdFactory, String objPath, FileChannel inChan)
        throws IOException
    {
        long fileSize = 0;

        if (Platform.isWindows())
        {
            try
            {
                OutputData res = Commands.genericExecutor(
                    extCmdFactory.create(),
                    new String[] {
                        "windrbd", "get-blockdevice-size", objPath
                    },
                    "Failed to get size of block device " + objPath + " please use at least WinDRBD 1.0.3",
                    "Failed to get size of block device " + objPath + " please use at least WinDRBD 1.0.3"
                );
                String num = new String(res.stdoutData, StandardCharsets.UTF_8).trim();
                fileSize = StorageUtils.parseDecimalAsLong(num);
            }
            catch (StorageException | NumberFormatException exc)
            {
                throw new IOException("Cannot get size of object '" + objPath + "' " + exc);
            }
        }
        else if (Platform.isLinux())
        {
            fileSize = inChan.size();
        }
        else
        {
            throw new ImplementationError(
                "Platform is neither Linux nor Windows, please add support for it to LINSTOR"
            );
        }

        // Align to a 4 kiB boundary
        fileSize &= ALIGN_4K_MASK;

        if (fileSize < SUPERBLK_SIZE)
        {
            throw new IOException("Object '" + objPath + "' is too small to contain a DRBD meta data superblock");
        }
        return fileSize;
    }

    /**
     * Reads the DRBD superblock from the given object.
     *
     * @param parsePeers
     *     Whether to also parse the per-peer slots (bitmap UUID, dagtag, flags, bitmap index). The slots are
     *     only needed for detecting stale peers, so most callers can skip them. If false, {@link #getPeerSlots()}
     *     returns null.
     *
     * @throws IOException
     *     if the object cannot be read, or if parsePeers is true and the object does not contain DRBD 9 meta data
     *     (see {@link #hasMetaData()}). Without parsePeers, missing meta data is not an error.
     */
    public void readObject(
        ExtCmdFactory extCmdFactory,
        final String objPath,
        final boolean externalMd,
        final boolean parsePeers
    )
        throws IOException
    {
        clear();

        String name = Platform.toBlockDeviceName(objPath);

        /*
         * java.lang.foreign.Arena.allocate(size, alignment) would be a better (and easier to follow) solution
         * instead of the oversizedBuffer dance, but the Arena class only exists in Java 21 as a preview and would
         * require --enable-preview. it became stable with Java 22.
         */
        // we do not want to read cached versions of the superblock, hence O_DIRECT
        try (FileChannel inChan = FileChannel.open(Paths.get(name), StandardOpenOption.READ, ExtendedOpenOption.DIRECT))
        {
            int blockSizeInt = getDirectIoBlockSize(Paths.get(name));
            int readSize = Math.max(blockSizeInt, SUPERBLK_SIZE);
            // we need to allocate a large enough buffer so that it covers at least readSize bytes starting
            // at a position that is aligned with blockSizeInt. Allocating readSize*2-1 ensures exactly that.
            ByteBuffer oversizedBuffer = ByteBuffer.allocateDirect(readSize * 2 - 1);
            ByteBuffer buffer = oversizedBuffer.alignedSlice(blockSizeInt);
            /*
             * DO NOT limit buffer's limit to SUPERBLK_SIZE!
             *
             * buffer's position is 0, which corresponds to some position X in oversizedBuffer.
             * that means that buffer's limit currently is ((readSize*2-1)-X) rounded down to a multiple of
             * blockSizeInt, which is at least (possibly higher) than SUPERBLK_SIZE. a later buffer.read on external
             * metadata will happily read more than SUPERBLK_SIZE bytes since the limit allows it.
             *
             * however, limiting the buffer to smaller than blockSize during a DIRECT read will throw an IOException.
             * instead, we rather read full blocks and make sure that we *at least* read the superblock.
             */

            long fileSize = getFileSize(extCmdFactory, objPath, inChan);

            // Read the DRBD meta data superblock
            ReadLocation readLocation = calcReadLocation(fileSize, blockSizeInt, externalMd);
            inChan.position(readLocation.channelPosition());

            // a read that ends at the end of the object returns fewer bytes than the buffer could take
            int readBytes = inChan.read(buffer);
            int requiredBytes = readLocation.bufferOffset() + SUPERBLK_SIZE;
            if (readBytes < requiredBytes)
            {
                throw new IOException(
                    "Tried to read at least " + requiredBytes + " bytes from position " +
                        readLocation.channelPosition() + " of '" + objPath + "' but only got " + readBytes
                );
            }
            buffer.flip();
            buffer.position(readLocation.bufferOffset());

            mdEffectiveSize = buffer.getLong();
            mdCurrentGen = buffer.getLong();
            buffer.getLong(); // Reserved value slot, discard
            buffer.getLong(); // Reserved value slot, discard
            buffer.getLong(); // Reserved value slot, discard
            buffer.getLong(); // Reserved value slot, discard
            mdDeviceGen = buffer.getLong();
            mdFlags = buffer.getInt();
            mdMagic = buffer.getInt();
            mdSize = buffer.getInt();
            mdAlOffset = buffer.getInt();
            mdAlExtents = buffer.getInt();
            mdBitmapOffset = buffer.getInt();
            mdBitmapBitBlocksize = buffer.getInt();
            mdMaxBioSize = buffer.getInt();
            mdMaxPeers = buffer.getInt();
            mdNodeId = buffer.getInt();
            mdAlStripes = buffer.getInt();
            mdAlStripeSize = buffer.getInt();

            if (parsePeers)
            {
                // without the magic of DRBD 9 meta data, the bytes at the position of the peer slots are something
                // else (older meta data format, wrong read position, no meta data at all). Callers act on the
                // slots, so do not hand out random contents.
                if (!hasMetaData())
                {
                    throw new IOException(
                        String.format(
                            "Object '%s' does not contain DRBD 9 meta data, cannot parse the peer slots. " +
                                "Magic: 0x%08X, expected: 0x%08X",
                            objPath,
                            mdMagic,
                            DRBD_MAGIC_ID
                        )
                    );
                }
                buffer.position(buffer.position() + RESERVED_U32_BEFORE_PEERS * Integer.BYTES);
                mdPeerSlots = readPeerSlots(buffer);
            }
        }
    }

    /**
     * Returns the block size that position, buffer address and buffer size of a DIRECT read of the given object
     * have to be multiples of. Two parties check the alignment, and they do not ask the same source:
     * <ul>
     * <li>The JDK checks all three against the block size of the file system that contains the path, and throws
     * an IOException before the read reaches the kernel. For a device node that file system is devtmpfs
     * (<code>/dev</code>), so this value has nothing to do with the device (usually the page size).</li>
     * <li>The kernel requires multiples of the logical block size of the block device, and fails the read with
     * EINVAL otherwise.</li>
     * </ul>
     * Both values are powers of two, so the larger one satisfies both. The logical block size is usually the
     * smaller one (512 or 4096), but Linux also supports devices with a logical block size larger than the page
     * size.
     */
    private static int getDirectIoBlockSize(Path pathRef) throws IOException
    {
        long jdkBlockSize = Files.getFileStore(pathRef).getBlockSize();
        long blockSize = jdkBlockSize;
        if (Platform.isLinux())
        {
            // falls back to 512 if the path is not a block device, which leaves jdkBlockSize as the result
            blockSize = Math.max(jdkBlockSize, BlockSizeInfo.getLogicalBlockSize(pathRef));
        }
        return Math.toIntExact(blockSize);
    }

    /**
     * Calculates where a DIRECT read of the superblock has to start. The position of a DIRECT channel must be a
     * multiple of the block size, but the superblock of internal meta data starts at the last 4 kiB boundary of
     * the object, which is not necessarily a multiple of a larger block size.
     *
     * @param fileSizeRef
     *     Size of the object, already aligned down to 4 kiB
     * @param blockSizeRef
     *     The block size the channel requires for its position
     * @param externalMdRef
     *     Whether the object contains external meta data (superblock at the start) or internal meta data
     *     (superblock at the end)
     */
    static ReadLocation calcReadLocation(long fileSizeRef, int blockSizeRef, boolean externalMdRef)
    {
        long superblockOffset = externalMdRef ? 0 : fileSizeRef - SUPERBLK_SIZE;
        long channelPosition = superblockOffset - superblockOffset % blockSizeRef;
        return new ReadLocation(channelPosition, Math.toIntExact(superblockOffset - channelPosition));
    }

    /**
     * @param channelPosition
     *     Position of the channel where the read has to start. A multiple of the block size.
     * @param bufferOffset
     *     Offset of the superblock within the data that was read starting at channelPosition
     */
    record ReadLocation(long channelPosition, int bufferOffset)
    {
    }

    private List<PeerSlot> readPeerSlots(ByteBuffer bufferRef)
    {
        List<PeerSlot> slots = new ArrayList<>(PEER_SLOT_COUNT);
        for (int nodeId = 0; nodeId < PEER_SLOT_COUNT; nodeId++)
        {
            long bitmapUuid = bufferRef.getLong();
            long bitmapDagtag = bufferRef.getLong();
            int flags = bufferRef.getInt();
            int bitmapIndex = bufferRef.getInt();
            bufferRef.position(bufferRef.position() + RESERVED_U32_PER_PEER * Integer.BYTES);

            slots.add(new PeerSlot(nodeId, bitmapUuid, bitmapDagtag, flags, bitmapIndex));
        }
        return Collections.unmodifiableList(slots);
    }

    public static void wipe(ExtCmdFactory extCmdFactory, final String objPath, boolean extMetadata)
        throws IOException
    {
        if (Platform.isWindows())
        {
            try
            {
                Commands.genericExecutor(
                    extCmdFactory.create(),
                    new String[] {
                        /* TODO: external meta data? */
                        "windrbd", "wipe-metadata", objPath, "internal"
                    },
                    "Failed to get size of block device " + objPath + " please use at least WinDRBD 1.0.3",
                    "Failed to get size of block device " + objPath + " please use at least WinDRBD 1.0.3"
                );
            }
            catch (StorageException exc)
            {
                throw new IOException("Cannot wipe meta data of object '" + objPath + "' " + exc);
            }
        }
        else if (Platform.isLinux())
        {
            synchronized (ZEROES_BUFFER)
            {
                String name = Platform.toBlockDeviceName(objPath);

                try (RandomAccessFile file = new RandomAccessFile(name, "rws"))
                {
                    FileChannel inChan = file.getChannel();
                    long fileSize = getFileSize(extCmdFactory, objPath, inChan);

                    if (!extMetadata)
                    {
                        long offset = fileSize - SUPERBLK_SIZE;

                        // Read the DRBD meta data superblock
                        inChan.position(offset);
                    }

                    inChan.write(ZEROES_BUFFER);
                }
                finally
                {
                    ZEROES_BUFFER.flip();
                }
            }
        }
        else
        {
            throw new ImplementationError(
                "Platform is neither Linux nor Windows, please add support for it to LINSTOR"
            );
        }
    }

    public boolean hasMetaData()
    {
        return mdMagic == DRBD_MAGIC_ID;
    }

    public boolean isMetaDataNew()
    {
        return INITIAL_GENERATION_OPTIONS.contains(mdCurrentGen);
    }

    public void clear()
    {
        mdEffectiveSize         = 0;
        mdCurrentGen            = 0;
        mdDeviceGen             = 0;
        mdFlags                 = 0;
        mdMagic                 = 0;
        mdSize                  = 0;
        mdAlOffset              = 0;
        mdAlExtents             = 0;
        mdBitmapOffset          = 0;
        mdBitmapBitBlocksize    = 0;
        mdMaxBioSize            = 0;
        mdMaxPeers              = 0;
        mdNodeId                = 0;
        mdAlStripes             = 0;
        mdAlStripeSize          = 0;
        mdPeerSlots             = null;
    }

    public long getEffectiveSize()
    {
        return mdEffectiveSize;
    }

    public long getCurrentGen()
    {
        return mdCurrentGen;
    }

    public long getDeviceGen()
    {
        return mdDeviceGen;
    }

    public int getFlags()
    {
        return mdFlags;
    }

    public int getMagic()
    {
        return mdMagic;
    }

    public int getSize()
    {
        return mdSize;
    }

    public int getAlOffset()
    {
        return mdAlOffset;
    }

    public int getAlExtents()
    {
        return mdAlExtents;
    }

    public int getBitmapOffset()
    {
        return mdBitmapOffset;
    }

    public int getBitmapBitBlocksize()
    {
        return mdBitmapBitBlocksize;
    }

    public int getMaxBioSize()
    {
        return mdMaxBioSize;
    }

    public int getMaxPeers()
    {
        return mdMaxPeers;
    }

    public int getNodeId()
    {
        return mdNodeId;
    }

    public int getAlStripes()
    {
        return mdAlStripes;
    }

    public int getAlStripeSize()
    {
        return mdAlStripeSize;
    }

    /**
     * Returns the {@value #PEER_SLOT_COUNT} peer slots indexed by node-id, or null if the superblock was read
     * without parsing the peers. The slot of the local node-id ({@link #getNodeId()}) is included.
     */
    public @Nullable List<PeerSlot> getPeerSlots()
    {
        return mdPeerSlots;
    }

    /**
     * One entry of the superblock's per-peer array (struct peer_dev_md_on_disk_9).
     */
    public static class PeerSlot
    {
        private final int nodeId;
        private final long bitmapUuid;
        private final long bitmapDagtag;
        private final int flags;
        private final int bitmapIndex;

        PeerSlot(int nodeIdRef, long bitmapUuidRef, long bitmapDagtagRef, int flagsRef, int bitmapIndexRef)
        {
            nodeId = nodeIdRef;
            bitmapUuid = bitmapUuidRef;
            bitmapDagtag = bitmapDagtagRef;
            flags = flagsRef;
            bitmapIndex = bitmapIndexRef;
        }

        /**
         * Returns the node-id this slot belongs to, i.e. its index in the peer array.
         */
        public int getNodeId()
        {
            return nodeId;
        }

        public long getBitmapUuid()
        {
            return bitmapUuid;
        }

        public long getBitmapDagtag()
        {
            return bitmapDagtag;
        }

        /**
         * Returns the raw MDF_PEER_* / MDF_NODE_EXISTS flags as stored on disk (never contains MDF_HAVE_BITMAP).
         */
        public int getFlags()
        {
            return flags;
        }

        public boolean hasFlag(int flag)
        {
            return (flags & flag) != 0;
        }

        /**
         * Returns the index of this peer's bitmap within the bitmap area, or {@link #NO_BITMAP_INDEX}.
         */
        public int getBitmapIndex()
        {
            return bitmapIndex;
        }

        /**
         * Returns true if a bitmap is allocated for this peer (what DRBD reports as MDF_HAVE_BITMAP).
         */
        public boolean hasBitmap()
        {
            return bitmapIndex != NO_BITMAP_INDEX;
        }

        /**
         * Returns true if DRBD treats this slot as belonging to a node, i.e. it has a bitmap allocated or carries
         * MDF_NODE_EXISTS or MDF_PEER_DEVICE_SEEN. This is the same condition the kernel uses when it counts
         * nodes for quorum (drbd_state.c, calc_quorum). The remaining bits (full-sync, divergence bitmap, bitmap
         * authoritative, fencing, outdated) are bookkeeping and may also appear on slots that never had a peer,
         * so they must not be used to decide whether a slot is occupied. A slot that is occupied by a node-id
         * LINSTOR does not know is left behind by a former peer that was never forgotten (drbdsetup
         * forget-peer).
         */
        public boolean isOccupied()
        {
            return hasBitmap() || hasFlag(MDF_NODE_EXISTS) || hasFlag(MDF_PEER_DEVICE_SEEN);
        }

        @Override
        public String toString()
        {
            return "PeerSlot [nodeId=" + nodeId + ", flags=0x" + Integer.toHexString(flags) +
                ", bitmapIndex=" + bitmapIndex + ", bitmapUuid=0x" + Long.toHexString(bitmapUuid) +
                ", bitmapDagtag=" + bitmapDagtag + "]";
        }
    }
}
