package com.linbit.linstor.layer.storage.utils;

import java.io.IOException;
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
import static org.junit.Assert.assertThrows;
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
    public void queueDirOfDeviceWithoutQueueThrows()
    {
        assertThrows(IOException.class, () -> getQueueDir("holder"));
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
    public void devNumberOfRegularFileThrows() throws IOException
    {
        Path file = Files.createFile(devDir.resolve("regular"));
        assertThrows(IOException.class, () -> BlockSizeInfo.getDevNumber(file));
    }
}
