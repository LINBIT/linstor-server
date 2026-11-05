package com.linbit.linstor.layer.drbd.utils;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.List;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests reading DRBD meta data superblocks from a backing object.
 *
 * The ExtCmdFactory parameter of readObject/wipe is only used on Windows, so the tests
 * can pass null and work on plain temporary files.
 */
public class MdSuperblockBufferTest
{
    private static final int SUPERBLK_SIZE = 4096;
    private static final int DRBD_MAGIC_ID = 0x8374026D;
    // DRBD_MD_MAGIC_08, the meta data format of DRBD 8.4
    private static final int DRBD_84_MAGIC_ID = 0x8374026B;
    private static final int BLOCK_SIZE_64K = 65536;
    private static final int BLOCK_SIZE_512 = 512;
    private static final int[] BLOCK_SIZES = {BLOCK_SIZE_512, SUPERBLK_SIZE, BLOCK_SIZE_64K};
    private static final int MAX_BLOCKS_4K = 40;
    private static final long GIB = 1L << 30;

    private static final long EFFECTIVE_SIZE = 8_388_608L;
    private static final long CURRENT_GEN = 0x123456789ABCDEFL;
    private static final long DEVICE_GEN = 0xFEDCBA987654321L;
    private static final int FLAGS = 0x13;
    private static final int MD_SIZE = 2048;
    private static final int AL_OFFSET = -64;
    private static final int AL_EXTENTS = 1237;
    private static final int BITMAP_OFFSET = -1024;
    private static final int BITMAP_BIT_BLOCKSIZE = 12;
    private static final int MAX_BIO_SIZE = 1 << 20;
    private static final int MAX_PEERS = 7;
    private static final int NODE_ID = 3;
    private static final int AL_STRIPES = 1;
    private static final int AL_STRIPE_SIZE = 32;

    private static final int PEER_SLOTS = MdSuperblockBuffer.PEER_SLOT_COUNT;
    private static final int RESERVED_U32_BEFORE_PEERS = 2;
    private static final int RESERVED_U32_PER_PEER = 2;

    // a connected diskful peer: CONNECTED | DEVICE_SEEN | NODE_EXISTS with an allocated bitmap
    private static final int CURRENT_PEER_ID = 1;
    private static final int CURRENT_PEER_FLAGS = 0x10011;
    private static final int CURRENT_PEER_BITMAP_INDEX = 0;
    private static final long CURRENT_PEER_BITMAP_UUID = 0x1111222233334444L;
    private static final long CURRENT_PEER_BITMAP_DAGTAG = 42L;

    // a peer that was deleted but never forgotten: no connection, but slot + bitmap still allocated
    private static final int STALE_PEER_ID = 5;
    private static final int STALE_PEER_FLAGS = 0x10010;
    private static final int STALE_PEER_BITMAP_INDEX = 1;

    // a former diskless peer: nothing but NODE_EXISTS left behind, no bitmap
    private static final int STALE_DISKLESS_PEER_ID = 9;
    private static final int STALE_DISKLESS_PEER_FLAGS = 0x10000;

    // a slot that never had a peer but carries bookkeeping bits (FULL_SYNC | DIVERGENCE_BITMAP)
    private static final int BOOKKEEPING_ONLY_ID = 12;
    private static final int BOOKKEEPING_ONLY_FLAGS = 0x28;

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private static byte[] superblock(long currentGen, int magic)
    {
        ByteBuffer buffer = ByteBuffer.allocate(SUPERBLK_SIZE);
        buffer.putLong(EFFECTIVE_SIZE);
        buffer.putLong(currentGen);
        buffer.putLong(0L); // reserved
        buffer.putLong(0L); // reserved
        buffer.putLong(0L); // reserved
        buffer.putLong(0L); // reserved
        buffer.putLong(DEVICE_GEN);
        buffer.putInt(FLAGS);
        buffer.putInt(magic);
        buffer.putInt(MD_SIZE);
        buffer.putInt(AL_OFFSET);
        buffer.putInt(AL_EXTENTS);
        buffer.putInt(BITMAP_OFFSET);
        buffer.putInt(BITMAP_BIT_BLOCKSIZE);
        buffer.putInt(MAX_BIO_SIZE);
        buffer.putInt(MAX_PEERS);
        buffer.putInt(NODE_ID);
        buffer.putInt(AL_STRIPES);
        buffer.putInt(AL_STRIPE_SIZE);
        for (int idx = 0; idx < RESERVED_U32_BEFORE_PEERS; idx++)
        {
            buffer.putInt(0);
        }
        for (int nodeId = 0; nodeId < PEER_SLOTS; nodeId++)
        {
            putPeerSlot(buffer, nodeId);
        }
        return buffer.array();
    }

    private static void putPeerSlot(ByteBuffer buffer, int nodeId)
    {
        long bitmapUuid = 0L;
        long bitmapDagtag = 0L;
        int flags = 0;
        int bitmapIndex = MdSuperblockBuffer.NO_BITMAP_INDEX;
        if (nodeId == CURRENT_PEER_ID)
        {
            bitmapUuid = CURRENT_PEER_BITMAP_UUID;
            bitmapDagtag = CURRENT_PEER_BITMAP_DAGTAG;
            flags = CURRENT_PEER_FLAGS;
            bitmapIndex = CURRENT_PEER_BITMAP_INDEX;
        }
        else if (nodeId == STALE_PEER_ID)
        {
            flags = STALE_PEER_FLAGS;
            bitmapIndex = STALE_PEER_BITMAP_INDEX;
        }
        else if (nodeId == STALE_DISKLESS_PEER_ID)
        {
            flags = STALE_DISKLESS_PEER_FLAGS;
        }
        else if (nodeId == BOOKKEEPING_ONLY_ID)
        {
            flags = BOOKKEEPING_ONLY_FLAGS;
        }
        // every other slot stays unused
        buffer.putLong(bitmapUuid);
        buffer.putLong(bitmapDagtag);
        buffer.putInt(flags);
        buffer.putInt(bitmapIndex);
        for (int idx = 0; idx < RESERVED_U32_PER_PEER; idx++)
        {
            buffer.putInt(0);
        }
    }

    private File createBackingFile(long fileSize, long superblockOffset, byte[] superblockData)
        throws IOException
    {
        File backingFile = tempFolder.newFile();
        try (RandomAccessFile file = new RandomAccessFile(backingFile, "rw"))
        {
            file.setLength(fileSize);
            file.seek(superblockOffset);
            file.write(superblockData);
        }
        return backingFile;
    }

    /**
     * The device manager thread reads the superblock and later writes other files. A superblock read must not leave
     * the thread in a state where a later NIO write fails.
     *
     * On JDK 21 an O_DIRECT read into a heap buffer leaves an aligned slice without a cleaner in the cache of
     * temporary direct buffers of the thread. The next NIO read or write on that thread with a larger heap buffer
     * frees that entry and throws a NullPointerException in sun.nio.ch.Util.free.
     */
    @Test
    public void nioWriteOnTheSameThreadWorksAfterReadObject() throws IOException
    {
        File backingFile = createBackingFile(SUPERBLK_SIZE, 0, superblock(CURRENT_GEN, DRBD_MAGIC_ID));

        new MdSuperblockBuffer().readObject(null, backingFile.getPath(), true, false);

        File otherFile = tempFolder.newFile();
        Files.write(otherFile.toPath(), new byte[2 * SUPERBLK_SIZE]);
        assertThat(otherFile.length()).isEqualTo(2L * SUPERBLK_SIZE);
    }

    @Test
    public void readInternalMetaData() throws IOException
    {
        // internal meta data: superblock sits in the last 4k of the device
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, false);

        assertThat(superblock.hasMetaData()).isTrue();
        assertThat(superblock.isMetaDataNew()).isFalse();
        assertThat(superblock.getEffectiveSize()).isEqualTo(EFFECTIVE_SIZE);
        assertThat(superblock.getCurrentGen()).isEqualTo(CURRENT_GEN);
        assertThat(superblock.getDeviceGen()).isEqualTo(DEVICE_GEN);
        assertThat(superblock.getFlags()).isEqualTo(FLAGS);
        assertThat(superblock.getMagic()).isEqualTo(DRBD_MAGIC_ID);
        assertThat(superblock.getSize()).isEqualTo(MD_SIZE);
        assertThat(superblock.getAlOffset()).isEqualTo(AL_OFFSET);
        assertThat(superblock.getAlExtents()).isEqualTo(AL_EXTENTS);
        assertThat(superblock.getBitmapOffset()).isEqualTo(BITMAP_OFFSET);
        assertThat(superblock.getBitmapBitBlocksize()).isEqualTo(BITMAP_BIT_BLOCKSIZE);
        assertThat(superblock.getMaxBioSize()).isEqualTo(MAX_BIO_SIZE);
        assertThat(superblock.getMaxPeers()).isEqualTo(MAX_PEERS);
        assertThat(superblock.getNodeId()).isEqualTo(NODE_ID);
        assertThat(superblock.getAlStripes()).isEqualTo(AL_STRIPES);
        assertThat(superblock.getAlStripeSize()).isEqualTo(AL_STRIPE_SIZE);
        assertThat(superblock.getPeerSlots()).isNull();
    }

    @Test
    public void readPeerSlots() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, true);

        // the peer array must not disturb the fields in front of it
        assertThat(superblock.getNodeId()).isEqualTo(NODE_ID);
        assertThat(superblock.getAlStripeSize()).isEqualTo(AL_STRIPE_SIZE);

        List<MdSuperblockBuffer.PeerSlot> slots = superblock.getPeerSlots();
        assertThat(slots).hasSize(PEER_SLOTS);
        for (int nodeId = 0; nodeId < PEER_SLOTS; nodeId++)
        {
            assertThat(slots.get(nodeId).getNodeId()).isEqualTo(nodeId);
        }

        MdSuperblockBuffer.PeerSlot current = slots.get(CURRENT_PEER_ID);
        assertThat(current.getFlags()).isEqualTo(CURRENT_PEER_FLAGS);
        assertThat(current.getBitmapIndex()).isEqualTo(CURRENT_PEER_BITMAP_INDEX);
        assertThat(current.getBitmapUuid()).isEqualTo(CURRENT_PEER_BITMAP_UUID);
        assertThat(current.getBitmapDagtag()).isEqualTo(CURRENT_PEER_BITMAP_DAGTAG);
        assertThat(current.hasBitmap()).isTrue();
        assertThat(current.isOccupied()).isTrue();
        assertThat(current.hasFlag(MdSuperblockBuffer.MDF_PEER_CONNECTED)).isTrue();
        assertThat(current.hasFlag(MdSuperblockBuffer.MDF_PEER_DEVICE_SEEN)).isTrue();
        assertThat(current.hasFlag(MdSuperblockBuffer.MDF_NODE_EXISTS)).isTrue();
        assertThat(current.hasFlag(MdSuperblockBuffer.MDF_PEER_OUTDATED)).isFalse();

        MdSuperblockBuffer.PeerSlot stale = slots.get(STALE_PEER_ID);
        assertThat(stale.hasFlag(MdSuperblockBuffer.MDF_PEER_CONNECTED)).isFalse();
        assertThat(stale.hasBitmap()).isTrue();
        assertThat(stale.isOccupied()).isTrue();

        // a stale diskless peer has no bitmap but must still count as occupied, DRBD counts it for quorum
        MdSuperblockBuffer.PeerSlot staleDiskless = slots.get(STALE_DISKLESS_PEER_ID);
        assertThat(staleDiskless.hasBitmap()).isFalse();
        assertThat(staleDiskless.hasFlag(MdSuperblockBuffer.MDF_NODE_EXISTS)).isTrue();
        assertThat(staleDiskless.isOccupied()).isTrue();

        // bookkeeping bits alone do not make a slot occupied, DRBD sets them on day0 slots as well
        MdSuperblockBuffer.PeerSlot bookkeeping = slots.get(BOOKKEEPING_ONLY_ID);
        assertThat(bookkeeping.getFlags()).isEqualTo(BOOKKEEPING_ONLY_FLAGS);
        assertThat(bookkeeping.hasFlag(MdSuperblockBuffer.MDF_PEER_FULL_SYNC)).isTrue();
        assertThat(bookkeeping.hasFlag(MdSuperblockBuffer.MDF_PEER_DIVERGENCE_BITMAP)).isTrue();
        assertThat(bookkeeping.hasBitmap()).isFalse();
        assertThat(bookkeeping.isOccupied()).isFalse();

        for (int nodeId = 0; nodeId < PEER_SLOTS; nodeId++)
        {
            if (
                nodeId != CURRENT_PEER_ID && nodeId != STALE_PEER_ID && nodeId != STALE_DISKLESS_PEER_ID &&
                    nodeId != BOOKKEEPING_ONLY_ID
            )
            {
                MdSuperblockBuffer.PeerSlot unused = slots.get(nodeId);
                assertThat(unused.isOccupied()).as("slot %d", nodeId).isFalse();
                assertThat(unused.hasBitmap()).as("slot %d", nodeId).isFalse();
                assertThat(unused.getFlags()).as("slot %d", nodeId).isZero();
            }
        }
    }

    @Test
    public void peerSlotsAreUnmodifiable() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, true);

        List<MdSuperblockBuffer.PeerSlot> slots = superblock.getPeerSlots();
        assertThatThrownBy(() -> slots.remove(0)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void readPeerSlotsOfExternalMetaData() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            0,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), true, true);

        assertThat(superblock.getPeerSlots().get(STALE_PEER_ID).getBitmapIndex())
            .isEqualTo(STALE_PEER_BITMAP_INDEX);
    }

    @Test
    public void readExternalMetaData() throws IOException
    {
        // external meta data: superblock sits at the start of the object
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            0,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), true, false);

        assertThat(superblock.hasMetaData()).isTrue();
        assertThat(superblock.getEffectiveSize()).isEqualTo(EFFECTIVE_SIZE);
    }

    @Test
    public void wrongMagicMeansNoMetaData() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, 0xCAFEBABE)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, false);

        assertThat(superblock.hasMetaData()).isFalse();
    }

    /**
     * 8.4 meta data, a wrong read position or no meta data at all: whatever is found at the position of the peer
     * slots must not be handed out as peer slots.
     */
    @Test
    public void parsingPeersWithoutDrbd9MagicFails() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_84_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        assertThatThrownBy(() -> superblock.readObject(null, backingFile.getPath(), false, true))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("does not contain DRBD 9 meta data");

        assertThat(superblock.getPeerSlots()).isNull();
    }

    @Test
    public void parsingPeersOfZeroedDeviceFails() throws IOException
    {
        File backingFile = createBackingFile(2 * SUPERBLK_SIZE, SUPERBLK_SIZE, new byte[SUPERBLK_SIZE]);

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        assertThatThrownBy(() -> superblock.readObject(null, backingFile.getPath(), false, true))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("does not contain DRBD 9 meta data");
    }

    @Test
    public void zeroedDeviceHasNoMetaData() throws IOException
    {
        File backingFile = createBackingFile(2 * SUPERBLK_SIZE, SUPERBLK_SIZE, new byte[SUPERBLK_SIZE]);

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, false);

        assertThat(superblock.hasMetaData()).isFalse();
        assertThat(superblock.isMetaDataNew()).isTrue();
    }

    @Test
    public void initialGenerationCountsAsNewMetaData() throws IOException
    {
        // a freshly created meta data set starts with a current generation of 0x0 or 0x4
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(0x4L, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, false);

        assertThat(superblock.hasMetaData()).isTrue();
        assertThat(superblock.isMetaDataNew()).isTrue();
    }

    @Test
    public void clearResetsAllFields() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, true);
        assertThat(superblock.getPeerSlots()).isNotNull();
        superblock.clear();

        assertThat(superblock.hasMetaData()).isFalse();
        assertThat(superblock.getEffectiveSize()).isZero();
        assertThat(superblock.getCurrentGen()).isZero();
        assertThat(superblock.getMagic()).isZero();
        assertThat(superblock.getMaxPeers()).isZero();
        assertThat(superblock.getPeerSlots()).isNull();
    }

    @Test
    public void rereadWithoutPeersDropsOldSlots() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, true);
        assertThat(superblock.getPeerSlots()).isNotNull();

        superblock.readObject(null, backingFile.getPath(), false, false);
        assertThat(superblock.getPeerSlots()).isNull();
    }

    @Test
    public void wipeRemovesInternalMetaData() throws IOException
    {
        File backingFile = createBackingFile(
            2 * SUPERBLK_SIZE,
            SUPERBLK_SIZE,
            superblock(CURRENT_GEN, DRBD_MAGIC_ID)
        );

        MdSuperblockBuffer.wipe(null, backingFile.getPath(), false);

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        superblock.readObject(null, backingFile.getPath(), false, false);
        assertThat(superblock.hasMetaData()).isFalse();
    }

    @Test
    public void tooSmallObjectThrows() throws IOException
    {
        File backingFile = tempFolder.newFile();
        try (RandomAccessFile file = new RandomAccessFile(backingFile, "rw"))
        {
            file.setLength(SUPERBLK_SIZE - 1);
        }

        MdSuperblockBuffer superblock = new MdSuperblockBuffer();
        assertThatThrownBy(() -> superblock.readObject(null, backingFile.getPath(), false, false))
            .isInstanceOf(IOException.class)
            .hasMessageContaining("too small");
    }

    @Test
    public void readLocationOfExternalMetaDataIsTheStartOfTheObject()
    {
        for (int blockSize : BLOCK_SIZES)
        {
            MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(GIB, blockSize, true);

            assertThat(location.channelPosition()).as("block size %d", blockSize).isZero();
            assertThat(location.bufferOffset()).as("block size %d", blockSize).isZero();
        }
    }

    @Test
    public void readLocationOfInternalMetaDataWithSmallBlockSizes()
    {
        // the object size is 4k aligned, so the superblock already starts at a multiple of 512 and of 4096
        long fileSize = GIB + 2 * SUPERBLK_SIZE;
        for (int blockSize : new int[] {BLOCK_SIZE_512, SUPERBLK_SIZE})
        {
            MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(
                fileSize,
                blockSize,
                false
            );

            assertThat(location.channelPosition()).as("block size %d", blockSize)
                .isEqualTo(fileSize - SUPERBLK_SIZE);
            assertThat(location.bufferOffset()).as("block size %d", blockSize).isZero();
        }
    }

    @Test
    public void readLocationOfInternalMetaDataWithLargeBlockSize()
    {
        // 8k behind a 64k boundary: the read has to start at the boundary, the superblock is the second 4k
        MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(
            GIB + 2 * SUPERBLK_SIZE,
            BLOCK_SIZE_64K,
            false
        );

        assertThat(location.channelPosition()).isEqualTo(GIB);
        assertThat(location.bufferOffset()).isEqualTo(SUPERBLK_SIZE);
    }

    @Test
    public void readLocationOfInternalMetaDataWithLargeBlockSizeAndAlignedObject()
    {
        // the superblock is the last 4k of the last 64k block
        MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(GIB, BLOCK_SIZE_64K, false);

        assertThat(location.channelPosition()).isEqualTo(GIB - BLOCK_SIZE_64K);
        assertThat(location.bufferOffset()).isEqualTo(BLOCK_SIZE_64K - SUPERBLK_SIZE);
    }

    @Test
    public void readLocationOfInternalMetaDataInObjectSmallerThanTheBlockSize()
    {
        MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(
            2 * SUPERBLK_SIZE,
            BLOCK_SIZE_64K,
            false
        );

        assertThat(location.channelPosition()).isZero();
        assertThat(location.bufferOffset()).isEqualTo(SUPERBLK_SIZE);
    }

    @Test
    public void readLocationIsAlignedAndFitsIntoOneRead()
    {
        for (int blockSize : BLOCK_SIZES)
        {
            int readSize = Math.max(blockSize, SUPERBLK_SIZE);
            for (int blocks = 1; blocks <= MAX_BLOCKS_4K; blocks++)
            {
                long fileSize = (long) blocks * SUPERBLK_SIZE;
                MdSuperblockBuffer.ReadLocation location = MdSuperblockBuffer.calcReadLocation(
                    fileSize,
                    blockSize,
                    false
                );
                String description = "block size " + blockSize + ", file size " + fileSize;

                assertThat(location.channelPosition() % blockSize).as(description).isZero();
                assertThat(location.channelPosition() + location.bufferOffset()).as(description)
                    .isEqualTo(fileSize - SUPERBLK_SIZE);
                assertThat(location.bufferOffset() + SUPERBLK_SIZE).as(description).isLessThanOrEqualTo(readSize);
            }
        }
    }
}
