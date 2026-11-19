package com.linbit.linstor.clone;

import com.linbit.ImplementationError;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.utils.Commands;
import com.linbit.linstor.storage.utils.DeviceStatUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Copies the full content of one block device to another, either with {@code qemu-img convert} or with {@code dd}.
 *
 * <p>{@code qemu-img} is preferred if it is installed: it copies with multiple requests in flight, bypasses the page
 * cache on both sides and does not write ranges of zeros as data but deallocates / zeroes them on the target, which is
 * correct no matter what the target held before.</p>
 *
 * <p>There is no retry with {@code dd} if {@code qemu-img} fails. Some targets reject the write-zeroes requests it
 * relies on (e.g. WRITE SAME with UNMAP); for those {@code Clone/Tool} has to be set to {@code dd}.</p>
 */
public class DeviceCopy
{
    public static final String DFLT_DD_BLOCKSIZE = "64k";
    /** Also the maximum {@code qemu-img convert -m} accepts */
    public static final int DFLT_PARALLEL_REQUESTS = 16;
    /** The first version of {@code qemu-img convert} with {@code --target-is-zero} */
    public static final ExtToolsInfo.Version QEMU_IMG_TARGET_IS_ZERO_VERSION = new ExtToolsInfo.Version(5, 0);

    public enum Tool
    {
        QEMU_IMG, DD
    }

    /**
     * How to copy a device.
     *
     * @param tool the tool to copy with
     * @param toolPinned whether the user chose the tool ({@code Clone/Tool}), instead of it being chosen by what is
     *     installed
     * @param ddBlocksize {@code bs=} of {@code dd}
     * @param parallelRequests {@code -m} of {@code qemu-img convert}
     * @param qemuImgTargetIsZero whether {@code qemu-img convert} supports {@code --target-is-zero}
     */
    public record Config(
        Tool tool,
        boolean toolPinned,
        String ddBlocksize,
        int parallelRequests,
        boolean qemuImgTargetIsZero
    )
    {
    }

    private DeviceCopy()
    {
    }

    /**
     * Resolves the {@code Clone/*} properties.
     *
     * @throws StorageException if {@code Clone/Tool} is set to {@code qemu-img}, but it is not installed
     */
    public static Config resolveConfig(PriorityProps prioProps, @Nullable ExtToolsInfo qemuImgInfo)
        throws StorageException
    {
        final boolean qemuImgSupported = qemuImgInfo != null && qemuImgInfo.isSupported();
        final boolean targetIsZero = qemuImgSupported &&
            qemuImgInfo.hasVersionOrHigher(QEMU_IMG_TARGET_IS_ZERO_VERSION);
        Config ret;
        try
        {
            String ddBlocksize = getProp(prioProps, ApiConsts.KEY_CLONE_DD_BLOCKSIZE, DFLT_DD_BLOCKSIZE);
            int parallelRequests = Integer.parseInt(
                getProp(prioProps, ApiConsts.KEY_CLONE_PARALLEL_REQUESTS, Integer.toString(DFLT_PARALLEL_REQUESTS))
            );
            String toolProp = getProp(prioProps, ApiConsts.KEY_CLONE_TOOL, ApiConsts.VAL_CLONE_TOOL_AUTO);

            switch (toolProp)
            {
                case ApiConsts.VAL_CLONE_TOOL_DD:
                    ret = new Config(Tool.DD, true, ddBlocksize, parallelRequests, targetIsZero);
                    break;
                case ApiConsts.VAL_CLONE_TOOL_QEMU_IMG:
                    if (!qemuImgSupported)
                    {
                        throw new StorageException(
                            "Property " + ApiConsts.NAMESPC_CLONE + "/" + ApiConsts.KEY_CLONE_TOOL + " is set to '" +
                                ApiConsts.VAL_CLONE_TOOL_QEMU_IMG + "', but qemu-img is not installed on this node"
                        );
                    }
                    ret = new Config(Tool.QEMU_IMG, true, ddBlocksize, parallelRequests, targetIsZero);
                    break;
                case ApiConsts.VAL_CLONE_TOOL_AUTO:
                default:
                    ret = new Config(
                        qemuImgSupported ? Tool.QEMU_IMG : Tool.DD,
                        false,
                        ddBlocksize,
                        parallelRequests,
                        targetIsZero
                    );
                    break;
            }
        }
        catch (InvalidKeyException | NumberFormatException exc)
        {
            throw new ImplementationError(exc);
        }
        return ret;
    }

    private static String getProp(PriorityProps prioProps, String key, String dfltValue) throws InvalidKeyException
    {
        @Nullable String value = prioProps.getProp(key, ApiConsts.NAMESPC_CLONE);
        return value == null || value.isEmpty() ? dfltValue : value;
    }

    /**
     * The tool that is actually used for the given target.
     *
     * <p>Not every target supports the write-zeroes requests {@code qemu-img} sends for ranges of zeros (thin LVs do
     * not), in which case it writes the zeros as data and allocates the whole target. So on a target that reads as
     * zeros {@code qemu-img} has to skip the zeros ({@code --target-is-zero}). If it is too old for that,
     * {@code dd conv=sparse} is the better choice, unless the user pinned {@code qemu-img}.</p>
     */
    private static Tool effectiveTool(Config config, boolean targetReadsAsZeros)
    {
        return config.tool() == Tool.QEMU_IMG && targetReadsAsZeros && !config.qemuImgTargetIsZero() &&
            !config.toolPinned() ? Tool.DD : config.tool();
    }

    /**
     * The command copying with the configured tool.
     *
     * @param targetReadsAsZeros whether the target is known to read as zeros (a new thin volume), so that zeros of the
     *     source do not have to be written ({@code dd conv=sparse}, {@code qemu-img --target-is-zero})
     */
    public static String[] command(Config config, String srcDevPath, String tgtDevPath, boolean targetReadsAsZeros)
    {
        return effectiveTool(config, targetReadsAsZeros) == Tool.QEMU_IMG ?
            qemuImgCommand(
                srcDevPath,
                tgtDevPath,
                config.parallelRequests(),
                targetReadsAsZeros && config.qemuImgTargetIsZero()
            ) :
            ddCommand(srcDevPath, tgtDevPath, config.ddBlocksize(), targetReadsAsZeros);
    }

    public static String[] qemuImgCommand(
        String srcDevPath,
        String tgtDevPath,
        int parallelRequests,
        boolean targetIsZero
    )
    {
        List<String> cmd = new ArrayList<>(
            Arrays.asList(
                "qemu-img", "convert",
                // no format probing: a volume might hold a (guest written) image header
                "-f", "raw",
                "-O", "raw",
                "-n", // the target exists already
                "-t", "none", // O_DIRECT for the target ...
                "-T", "none", // ... and the source
                "-m", Integer.toString(parallelRequests),
                "-W" // out of order writes, the target is not used before the copy is done
            )
        );
        if (targetIsZero)
        {
            cmd.add("--target-is-zero");
        }
        cmd.add(srcDevPath);
        cmd.add(tgtDevPath);
        return cmd.toArray(new String[0]);
    }

    public static String[] ddCommand(String srcDevPath, String tgtDevPath, String blocksize, boolean sparse)
    {
        List<String> conv = new ArrayList<>();
        conv.add("nocreat");
        if (sparse)
        {
            conv.add("sparse");
        }
        return new String[]
        {
            "dd",
            "if=" + srcDevPath,
            "of=" + tgtDevPath,
            "bs=" + blocksize,
            "conv=" + String.join(",", conv),
            "oflag=direct"
        };
    }

    /**
     * Copies the device and waits for that to finish, for a target that does not read as zeros.
     *
     * <p>The copy runs in I/O progress mode, so it is not killed by the wall-clock timeout but still times out when the
     * I/O stalls.</p>
     */
    public static OutputData copy(
        ExtCmdFactory extCmdFactory,
        Config config,
        String srcDevPath,
        String tgtDevPath
    )
        throws StorageException
    {
        String failMsg = "Failed to copy data from '" + srcDevPath + "' to '" + tgtDevPath + "'";
        if (config.tool() == Tool.QEMU_IMG)
        {
            failMsg += " using qemu-img. If the target does not work with qemu-img, set " + ApiConsts.NAMESPC_CLONE +
                "/" + ApiConsts.KEY_CLONE_TOOL + " to '" + ApiConsts.VAL_CLONE_TOOL_DD + "'";
        }
        return Commands.genericExecutor(
            extCmdFactory.create()
                .setIoProgressMode(
                    true,
                    DeviceStatUtils.resolveSysStatFiles(extCmdFactory, Arrays.asList(srcDevPath, tgtDevPath))
                ),
            command(config, srcDevPath, tgtDevPath, false),
            failMsg,
            failMsg
        );
    }
}
