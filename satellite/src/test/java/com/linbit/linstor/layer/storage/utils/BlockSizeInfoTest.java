package com.linbit.linstor.layer.storage.utils;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;

/**
 * Tests the sysfs lookup of {@link BlockSizeInfo} against a fake sysfs tree, mimicking the kernel's layout:
 * <code>/sys/class/block/&lt;dev&gt;</code> and <code>/sys/dev/block/&lt;major&gt;:&lt;minor&gt;</code>
 * symlink into <code>/sys/devices/...</code>, where only whole disks have a <code>queue</code> directory and
 * partitions are subdirectories of their disk.
 */
public class BlockSizeInfoTest
{
    private static final String DISC_GRAN = "discard_granularity";
    private static final String PHY_BLK_SIZE = "physical_block_size";
    private static final String LOG_BLK_SIZE = "logical_block_size";
    private static final String OPT_IO_SIZE = "optimal_io_size";
    private static final long DFLT = 7;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    private Path sysClassBlock;
    private Path sysDevBlock;
    private Path devDir;
    private final Map<Path, String> devNumbers = new HashMap<>();

    @Before
    public void setUp() throws IOException
    {
        Path root = tmp.getRoot().toPath();
        Path devices = Files.createDirectories(root.resolve("sys/devices"));
        sysClassBlock = Files.createDirectories(root.resolve("sys/class/block"));
        sysDevBlock = Files.createDirectories(root.resolve("sys/dev/block"));
        devDir = Files.createDirectories(root.resolve("dev"));

        Path vdc = devices.resolve("pci0/virtio2/block/vdc");
        writeFile(vdc.resolve("queue/" + DISC_GRAN), "512\n");
        writeFile(vdc.resolve("queue/" + PHY_BLK_SIZE), "4096\n");
        writeFile(vdc.resolve("queue/" + LOG_BLK_SIZE), "512\n");
        writeFile(vdc.resolve("queue/" + OPT_IO_SIZE), "32768\n");
        writeFile(vdc.resolve("vdc1/partition"), "1\n");
        addBlockDevice("vdc", vdc);
        addBlockDevice("vdc1", vdc.resolve("vdc1"));

        Path dm0 = devices.resolve("virtual/block/dm-0");
        writeFile(dm0.resolve("queue/" + DISC_GRAN), "65536\n");
        addBlockDevice("dm-0", dm0);
        Files.createDirectories(devDir.resolve("vg"));
        Files.createSymbolicLink(devDir.resolve("vg/lv"), Path.of("../dm-0"));

        // a device without queue directory that is not a partition must not borrow its parent's queue
        Files.createDirectories(vdc.resolve("holder"));
        addBlockDevice("holder", vdc.resolve("holder"));

        // Device-mapper device whose node in /dev/mapper is a plain device node, not a symlink to ../dm-N, as LVM
        // creates it when udev does not manage /dev (e.g. in a container). Its name is not an entry of
        // /sys/class/block, only its device number leads to its sysfs directory.
        Path dm5 = devices.resolve("virtual/block/dm-5");
        writeFile(dm5.resolve("queue/" + PHY_BLK_SIZE), "4096\n");
        writeFile(dm5.resolve("queue/" + DISC_GRAN), "65536\n");
        writeFile(dm5.resolve("queue/" + OPT_IO_SIZE), "0\n");
        Files.createSymbolicLink(sysDevBlock.resolve("252:5"), sysDevBlock.relativize(dm5));
        Files.createDirectories(devDir.resolve("mapper"));
        Path mapperNode = Files.createFile(devDir.resolve("mapper/vg-lv5"));
        devNumbers.put(mapperNode, "252:5");
        Files.createSymbolicLink(devDir.resolve("vg/lv5"), devDir.resolve("mapper/vg-lv5"));
    }

    private void addBlockDevice(String name, Path sysDevDir) throws IOException
    {
        Files.createSymbolicLink(sysClassBlock.resolve(name), sysClassBlock.relativize(sysDevDir));
        Files.createFile(devDir.resolve(name));
    }

    private static void writeFile(Path path, String content) throws IOException
    {
        Files.createDirectories(path.getParent());
        Files.writeString(path, content, StandardCharsets.UTF_8);
    }

    private String devNumber(Path device) throws IOException
    {
        String number = devNumbers.get(device);
        if (number == null)
        {
            throw new IOException("not a block device: " + device);
        }
        return number;
    }

    private long getSize(String devPath, String queueId)
    {
        return BlockSizeInfo.getSize(
            sysClassBlock,
            sysDevBlock,
            this::devNumber,
            devDir.resolve(devPath),
            queueId,
            DFLT,
            0,
            Long.MAX_VALUE
        );
    }

    private Path getQueueDir(String devPath) throws IOException
    {
        return BlockSizeInfo.getQueueDir(sysClassBlock, sysDevBlock, this::devNumber, devDir.resolve(devPath));
    }

    @Test
    public void wholeDisk()
    {
        assertEquals(512, getSize("vdc", DISC_GRAN));
        assertEquals(4096, getSize("vdc", PHY_BLK_SIZE));
    }

    @Test
    public void logicalBlockSizeIsNotThePhysicalOne()
    {
        assertEquals(512, getSize("vdc", LOG_BLK_SIZE));
        assertEquals(512, getSize("vdc1", LOG_BLK_SIZE));
    }

    @Test
    public void logicalBlockSizeOfRegularFileIsTheDefault() throws IOException
    {
        // not a block device, so there is nothing in the real sysfs for it either
        assertEquals(512, BlockSizeInfo.getLogicalBlockSize(tmp.newFile().toPath()));
    }

    @Test
    public void partitionUsesQueueOfDisk()
    {
        assertEquals(512, getSize("vdc1", DISC_GRAN));
        assertEquals(4096, getSize("vdc1", PHY_BLK_SIZE));
    }

    @Test
    public void deviceNumberOnlyPartitionUsesQueueOfDisk() throws IOException
    {
        Path partition = sysClassBlock.resolve("vdc1").toRealPath();
        Files.createSymbolicLink(sysDevBlock.resolve("252:1"), sysDevBlock.relativize(partition));
        Path alias = Files.createFile(devDir.resolve("partition-alias"));
        devNumbers.put(alias, "252:1");
        assertEquals(getQueueDir("vdc"), getQueueDir("partition-alias"));
        assertEquals(4096, getSize("partition-alias", PHY_BLK_SIZE));
        assertEquals(32768, getSize("partition-alias", OPT_IO_SIZE));
        assertEquals(512, getSize("partition-alias", DISC_GRAN));
    }

    @Test
    public void symlinkedDevice()
    {
        assertEquals(65536, getSize("vg/lv", DISC_GRAN));
    }

    @Test
    public void deviceNodeNotNamedInSysClassBlock()
    {
        assertEquals(4096, getSize("mapper/vg-lv5", PHY_BLK_SIZE));
        assertEquals(65536, getSize("mapper/vg-lv5", DISC_GRAN));
    }

    @Test
    public void symlinkToDeviceNodeNotNamedInSysClassBlock()
    {
        assertEquals(4096, getSize("vg/lv5", PHY_BLK_SIZE));
    }

    @Test
    public void missingValueReturnsDefault()
    {
        assertEquals(DFLT, getSize("dm-0", PHY_BLK_SIZE));
    }

    @Test
    public void unknownDeviceReturnsDefault() throws IOException
    {
        Files.createFile(devDir.resolve("nosuchdev"));
        assertEquals(DFLT, getSize("nosuchdev", DISC_GRAN));
    }

    @Test
    public void nonPartitionWithoutQueueReturnsDefault()
    {
        assertEquals(DFLT, getSize("holder", DISC_GRAN));
    }

    @Test
    public void valueIsBounded()
    {
        assertEquals(
            1024,
            BlockSizeInfo.getSize(
                sysClassBlock,
                sysDevBlock,
                this::devNumber,
                devDir.resolve("vdc"),
                PHY_BLK_SIZE,
                DFLT,
                0,
                1024
            )
        );
    }

    @Test
    public void queueDirOfResolvableDevices() throws IOException
    {
        assertEquals(sysClassBlock.resolve("vdc").toRealPath().resolve("queue"), getQueueDir("vdc"));
        assertEquals(sysClassBlock.resolve("vdc").toRealPath().resolve("queue"), getQueueDir("vdc1"));
        assertEquals(sysDevBlock.resolve("252:5").toRealPath().resolve("queue"), getQueueDir("vg/lv5"));
    }

    @Test
    public void queueDirOfUnknownDeviceThrows() throws IOException
    {
        Files.createFile(devDir.resolve("nosuchdev"));
        assertThrows(IOException.class, () -> getQueueDir("nosuchdev"));
    }

    @Test
    public void inputWithoutBasenameFailsGracefully()
    {
        assertThrows(IOException.class, () -> getQueueDir("/"));
        assertEquals(DFLT, getSize("/", PHY_BLK_SIZE));
    }

    @Test
    public void queueDirOfDeviceWithoutQueueThrows()
    {
        assertThrows(IOException.class, () -> getQueueDir("holder"));
    }

    @Test
    public void completeMeasurementUsesResolvedQueue() throws IOException
    {
        BlockSizeInfo.BlockSizes diskSizes = new BlockSizeInfo.BlockSizes(4096, 32768, 512);
        assertEquals(diskSizes, readBlockSizes(getQueueDir("vdc")));
        assertEquals(diskSizes, readBlockSizes(getQueueDir("vdc1")));
        assertEquals(new BlockSizeInfo.BlockSizes(4096, 0, 65536),
            readBlockSizes(getQueueDir("vg/lv5")));
    }

    @Test
    public void zeroRecommendationsAreMeasuredValues() throws IOException
    {
        Path queue = getQueueDir("vdc");
        writeFile(queue.resolve(OPT_IO_SIZE), "0\n");
        writeFile(queue.resolve(DISC_GRAN), "0\n");
        assertEquals(new BlockSizeInfo.BlockSizes(4096, 0, 0), readBlockSizes(queue));
    }

    @Test
    public void missingQueueLimitRejectsMeasurement() throws IOException
    {
        Path queue = getQueueDir("vdc");
        Files.delete(queue.resolve(OPT_IO_SIZE));
        assertThrows(IOException.class, () -> readBlockSizes(queue));
    }

    @Test
    public void anyReadFailureRejectsMeasurement() throws IOException
    {
        Path queue = getQueueDir("vdc");
        for (String attribute : new String[] {PHY_BLK_SIZE, OPT_IO_SIZE, DISC_GRAN})
        {
            try (MockedStatic<Files> files = mockQueueReads(queue, attribute))
            {
                files.when(() -> Files.newInputStream(queue.resolve(attribute)))
                    .thenThrow(new IOException("read failed"));
                IOException failure = assertThrows(IOException.class, () -> readBlockSizes(queue));
                assertEquals("read failed", failure.getMessage());
            }
        }
    }

    @Test
    public void invalidQueueLimitRejectsMeasurement() throws IOException
    {
        Path queue = getQueueDir("vdc");
        for (String value : new String[] {"", "not-a-number\n"})
        {
            writeFile(queue.resolve(PHY_BLK_SIZE), value);
            assertThrows(IOException.class, () -> readBlockSizes(queue));
            assertEquals(DFLT, getSize("vdc", PHY_BLK_SIZE));
        }
    }

    @Test
    public void queueDisappearsBeforeFirstRead() throws IOException
    {
        Path queue = getQueueDir("vdc");
        deleteQueue(queue);
        assertThrows(IOException.class, () -> readBlockSizes(queue));
    }

    @Test
    public void queueDisappearsAfterPhysicalRead() throws IOException
    {
        assertQueueDisappearsDuringRead(PHY_BLK_SIZE);
    }

    @Test
    public void queueDisappearsAfterOptimalRead() throws IOException
    {
        assertQueueDisappearsDuringRead(OPT_IO_SIZE);
    }

    private void assertQueueDisappearsDuringRead(String attribute) throws IOException
    {
        Path queue = getQueueDir("vdc");
        try (MockedStatic<Files> files = mockQueueReads(queue, attribute))
        {
            files.when(() -> Files.newInputStream(queue.resolve(attribute))).thenAnswer(invocation ->
            {
                InputStream stream = new FileInputStream(queue.resolve(attribute).toFile());
                deleteQueue(queue);
                return stream;
            });
            assertThrows(IOException.class, () -> readBlockSizes(queue));
        }
    }

    private BlockSizeInfo.BlockSizes readBlockSizes(Path queue) throws IOException
    {
        Path device = devDir.resolve("measured-device");
        try (MockedStatic<BlockSizeInfo> blockSizes = mockStatic(BlockSizeInfo.class, CALLS_REAL_METHODS))
        {
            blockSizes.when(() -> BlockSizeInfo.getQueueDir(device)).thenReturn(queue);
            blockSizes.clearInvocations();
            try
            {
                return BlockSizeInfo.readBlockSizes(device);
            }
            finally
            {
                blockSizes.verify(() -> BlockSizeInfo.getQueueDir(device));
            }
        }
    }

    private void deleteQueue(Path queue) throws IOException
    {
        assertTrue(queue.resolve(PHY_BLK_SIZE).toFile().delete());
        assertTrue(queue.resolve(LOG_BLK_SIZE).toFile().delete());
        assertTrue(queue.resolve(OPT_IO_SIZE).toFile().delete());
        assertTrue(queue.resolve(DISC_GRAN).toFile().delete());
        assertTrue(queue.toFile().delete());
    }

    private MockedStatic<Files> mockQueueReads(Path queue, String customAttribute)
    {
        MockedStatic<Files> files = mockStatic(Files.class);
        for (String attribute : new String[] {PHY_BLK_SIZE, OPT_IO_SIZE, DISC_GRAN})
        {
            // The caller installs this answer once; restubbing would open and discard a stream.
            if (!attribute.equals(customAttribute))
            {
                files.when(() -> Files.newInputStream(queue.resolve(attribute)))
                    .thenAnswer(invocation -> new FileInputStream(queue.resolve(attribute).toFile()));
            }
        }
        return files;
    }

    @Test
    public void devNumberOfBlockDevice() throws IOException
    {
        // Linux makedev(252, 5).
        assertDevNumber(0xFC05L, "252:5");
    }

    @Test
    public void devNumberWithExtendedMinorBits() throws IOException
    {
        // Linux makedev(8, 74565), with both low and extended minor bits set.
        assertDevNumber(0x1230_0845L, "8:74565");
    }

    @Test
    public void devNumberWithExtendedMajorBits() throws IOException
    {
        // Linux makedev(74565, 7), with both low and extended major bits set.
        assertDevNumber(0x0001_2000_0003_4507L, "74565:7");
    }

    private void assertDevNumber(long rdev, String expected) throws IOException
    {
        Path device = devDir.resolve("block-device");
        try (MockedStatic<Files> files = mockStatic(Files.class))
        {
            files.when(() -> Files.readAttributes(device, "unix:mode,rdev"))
                .thenReturn(Map.of("mode", 0060660, "rdev", rdev));
            assertEquals(expected, BlockSizeInfo.getDevNumber(device));
        }
    }

    @Test
    public void unsupportedDeviceAttributesBecomeIoException()
    {
        assertAttributeReadFailure(new UnsupportedOperationException("unix attributes unavailable"));
    }

    @Test
    public void invalidDeviceAttributesBecomeIoException()
    {
        assertAttributeReadFailure(new IllegalArgumentException("unknown attribute"));
    }

    private void assertAttributeReadFailure(RuntimeException cause)
    {
        Path device = devDir.resolve("block-device");
        try (MockedStatic<Files> files = mockStatic(Files.class))
        {
            files.when(() -> Files.readAttributes(device, "unix:mode,rdev")).thenThrow(cause);
            IOException failure = assertThrows(IOException.class, () -> BlockSizeInfo.getDevNumber(device));
            assertSame(cause, failure.getCause());
        }
    }

    @Test
    public void devNumberOfRegularFileThrows() throws IOException
    {
        Path file = Files.createFile(devDir.resolve("regular"));
        assertThrows(IOException.class, () -> BlockSizeInfo.getDevNumber(file));
    }

    @Test
    public void publicMeasurementPropagatesResolutionFailure() throws IOException
    {
        Path device = devDir.resolve("unresolved-device");
        IOException expected = new IOException("device disappeared before resolution");
        try (MockedStatic<BlockSizeInfo> blockSizes = mockStatic(BlockSizeInfo.class, CALLS_REAL_METHODS))
        {
            blockSizes.when(() -> BlockSizeInfo.getQueueDir(device)).thenThrow(expected);
            assertSame(expected, assertThrows(IOException.class, () -> BlockSizeInfo.readBlockSizes(device)));
        }
    }

    @Test
    public void publicResolverUsesDeviceNumberFallback() throws IOException
    {
        Path device = devDir.resolve("mapper/vg-lv5");
        Path expectedQueue = getQueueDir("vg/lv5");
        try (
            MockedStatic<Files> files = mockStatic(Files.class, CALLS_REAL_METHODS);
            MockedStatic<BlockSizeInfo> blockSizes = mockStatic(BlockSizeInfo.class, CALLS_REAL_METHODS)
        )
        {
            files.when(() -> Files.readAttributes(device, "unix:mode,rdev"))
                .thenReturn(Map.of("mode", 0060660, "rdev", 0xFC05L));
            // Check the public wrapper's production arguments before mapping only the roots to our fixture.
            blockSizes.when(() -> BlockSizeInfo.getQueueDir(
                eq(Path.of("/sys/class/block")), any(Path.class), any(BlockSizeInfo.DevNumberResolver.class), eq(device)
            )).thenAnswer(invocation ->
            {
                assertEquals(Path.of("/sys/dev/block"), invocation.getArgument(1));
                return BlockSizeInfo.getQueueDir(sysClassBlock, sysDevBlock, invocation.getArgument(2), device);
            });
            assertEquals(expectedQueue, BlockSizeInfo.getQueueDir(device));
            assertEquals(new BlockSizeInfo.BlockSizes(4096, 0, 65536), BlockSizeInfo.readBlockSizes(device));
            Files.delete(sysDevBlock.resolve("252:5"));
            assertThrows(IOException.class, () -> BlockSizeInfo.readBlockSizes(device));
        }
    }

    @Test
    public void publicGettersRetainDefaultsForUnresolvedDevice()
    {
        Path device = devDir.resolve("missing-device");
        assertEquals(512, BlockSizeInfo.getPhysicalBlockSize(device));
        assertEquals(512, BlockSizeInfo.getPhysicalBlockSize(device.toString()));
        assertEquals(0, BlockSizeInfo.getOptimalIoSize(device));
        assertEquals(0, BlockSizeInfo.getDiscardGranularity(device));
        assertThrows(IOException.class, () -> BlockSizeInfo.readBlockSizes(device));
    }

    @Test
    public void shortReadsProduceCompleteMeasurement() throws IOException
    {
        assertEquals(new BlockSizeInfo.BlockSizes(4096, 32768, 512), readChunkedMeasurement(false));
    }

    @Test
    public void readFailureAfterNumericPrefixRejectsMeasurement()
    {
        IOException failure = assertThrows(IOException.class, () -> readChunkedMeasurement(true));
        assertEquals("failed after numeric prefix", failure.getMessage());
    }

    private BlockSizeInfo.BlockSizes readChunkedMeasurement(boolean failAfterPrefix) throws IOException
    {
        Path queue = getQueueDir("vdc");
        InputStream chunks = new InputStream()
        {
            private final byte[] value = "4096\n".getBytes(StandardCharsets.UTF_8);
            private int offset;

            @Override
            public int read() throws IOException
            {
                if (failAfterPrefix && offset > 0)
                {
                    throw new IOException("failed after numeric prefix");
                }
                return offset < value.length ? value[offset++] : -1;
            }

            @Override
            public int read(byte[] data, int start, int length) throws IOException
            {
                if (length == 0)
                {
                    return 0;
                }
                int next = read();
                if (next < 0)
                {
                    return -1;
                }
                data[start] = (byte) next;
                return 1;
            }
        };
        try (MockedStatic<Files> files = mockQueueReads(queue, PHY_BLK_SIZE))
        {
            files.when(() -> Files.newInputStream(queue.resolve(PHY_BLK_SIZE))).thenReturn(chunks);
            return readBlockSizes(queue);
        }
    }
}
