package com.linbit.linstor.layer.drbd.utils;

import com.linbit.ChildProcessTimeoutException;
import com.linbit.ImplementationError;
import com.linbit.Platform;
import com.linbit.drbd.DrbdVersion;
import com.linbit.extproc.ChildProcessHandler.TimeoutType;
import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.types.MinorNumber;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdEventService;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateTracker;
import com.linbit.linstor.layer.drbd.drbdstate.ResourceObserver;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.utils.Commands;
import com.linbit.linstor.storage.utils.Commands.RetryHandler;
import com.linbit.linstor.storage.utils.DeviceStatUtils;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.utils.ExceptionThrowingConsumer;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

@Singleton
public class DrbdAdm
{
    private static final int DFLT_WINDOWS_TIMEOUT_MS = 5 * 60 * 1000;

    public static final String DRBDADM_UTIL   = "drbdadm";
    public static final String DRBDMETA_UTIL  = "drbdmeta";
    public static final String DRBDSETUP_UTIL = "drbdsetup";

    public static final int DRBDMETA_NO_VALID_MD_RC = 255;
    public static final int DRBDMETA_STRANGE_BM_OFFSET = 1;

    public static final int WAIT_CONNECT_RES_TIME = 10;
    private static final long DOWN_WAIT_TIMEOUT_SEC = 5;

    private static final ExtToolsInfo.Version DRBD_UTILS_WITH_BITMAP_BLOCK_SIZE = new ExtToolsInfo.Version(9, 33, 0);
    /**
     * drbdadm create-md passes --initialize-bitmap on to drbdmeta (which knows set-all since 9.34.0), the same
     * release brings the zero extents of drbdmeta cbt-dump
     */
    private static final ExtToolsInfo.Version DRBD_UTILS_WITH_CREATE_MD_INITIALIZE_BITMAP =
        new ExtToolsInfo.Version(9, 36, 0);
    private static final ExtToolsInfo.Version DRBD_UTILS_9_35_0 = new ExtToolsInfo.Version(9, 35, 0);

    private static final int SECONDARY_RETRY_MAX_ATTEMPTS = 7;
    private static final long SECONDARY_RETRY_INITIAL_BACKOFF_MS = 250L;
    private static final long SECONDARY_RETRY_MAX_BACKOFF_MS = 2_000L;
    private static final String DEVICE_HELD_OPEN_ERR_MSG = "Device is held open by someone";

    private final ExtCmdFactory extCmdFactory;
    private final StltConfigAccessor stltCfgAccessor;
    private final DrbdEventService drbdEventService;
    private final DrbdVersion drbdVersion;

    @Inject
    public DrbdAdm(
        ExtCmdFactory extCmdFactoryRef,
        StltConfigAccessor stltCfgAccessorRef,
        DrbdEventService drbdEventServiceRef,
        DrbdVersion drbdVersionRef
    )
    {
        extCmdFactory = extCmdFactoryRef;
        stltCfgAccessor = stltCfgAccessorRef;
        drbdEventService = drbdEventServiceRef;
        drbdVersion = drbdVersionRef;
    }

    /**
     * Adjusts a resource
     *
     */
    public void adjust(
        DrbdRscData<Resource> drbdRscData,
        boolean skipNet,
        boolean skipDisk,
        boolean discard
    )
        throws ExtCmdFailedException
    {
        List<String> command = new ArrayList<>();
        command.addAll(Arrays.asList(DRBDADM_UTIL, "-vvv", "adjust"));

        // Using -c disables /etc/drbd.d/global_common.conf
        // command.add("-c");
        // command.add("/etc/drbd.d/" + resourceName.displayValue + ".res");

        if (discard)
        {
            command.add("--discard-my-data");
        }
        if (skipNet)
        {
            command.add("--skip-net");
        }
        Resource rsc = drbdRscData.getAbsResource();
        PriorityProps prioProps = new PriorityProps(rsc.getProps());
        for (StorPool storPool : LayerVlmUtils.getStorPools(rsc))
        {
            prioProps.addProps(storPool.getProps());
        }
        prioProps.addProps(
            rsc.getNode().getProps(),
            rsc.getResourceDefinition().getProps(),
            stltCfgAccessor.getReadonlyProps()
        );

        if (
            skipDisk || ApiConsts.VAL_TRUE
                .equals(prioProps.getProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.NAMESPC_DRBD_OPTIONS))
        )
        {
            command.add("--skip-disk");
        }
        // String resName = resourceName.value;
        // command.addAll(asConfigParameter(resName));
        // if (volNum != null)
        // {
        //     resName += "/" + volNum.value;
        // }
        // command.add(resName);
        command.add(drbdRscData.getSuffixedResourceName());
        // execute(Arrays.asList("drbdsetup", "show", drbdRscData.getSuffixedResourceName()));
        execute(command);
        // execute(Arrays.asList("drbdsetup", "show", drbdRscData.getSuffixedResourceName()));

        drbdRscData.setAdjustRequired(false);
    }

    /**
     * Resizes a resource
     */
    public void resize(
        DrbdVlmData<Resource> drbdVlmData,
        boolean assumeClean,
        @Nullable Long shrinkToSize
    )
        throws ExtCmdFailedException
    {
        DrbdRscData<Resource> drbdRscData = drbdVlmData.getRscLayerObject();
        waitConnectResource(drbdRscData, WAIT_CONNECT_RES_TIME);
        List<String> command = new ArrayList<>();
        command.addAll(Arrays.asList(DRBDADM_UTIL, "-vvv"));
        if (assumeClean)
        {
            command.add("--");
            command.add("--assume-clean");
        }
        if (shrinkToSize != null)
        {
            command.add("--size=" + Long.toString(shrinkToSize) + "K");
        }
        String resName = drbdRscData.getSuffixedResourceName();
        // Using -c disables /etc/drbd.d/global_common.conf
        // command.addAll(asConfigParameter(resName)); // basically just adds the -c <rscName.conf> as parameter
        command.add("resize");
        command.add(resName + "/" + drbdVlmData.getVlmNr().value);
        execute(command);
    }

    /**
     * Shuts down (unconfigures) a DRBD resource
     */
    public void down(DrbdRscData<Resource> drbdRscData) throws ExtCmdFailedException, StorageException
    {
        down(drbdRscData, true);
    }

    /**
     * Shuts down (unconfigures) a DRBD resource. Waits for the "destroy resource" event if
     * <code>waitForDestroyEventRef</code> is true
     */
    public void down(DrbdRscData<Resource> drbdRscData, boolean waitForDestroyEventRef)
        throws ExtCmdFailedException, StorageException
    {
        ArrayBlockingQueue<Boolean> queue = new ArrayBlockingQueue<>(1);
        final String suffixedResourceName = drbdRscData.getSuffixedResourceName();
        final ResourceObserver destroyObserver = new ResourceObserver()
        {
            @Override
            public void resourceDestroyed(DrbdResource resourceRef)
            {
                ResourceObserver.super.resourceDestroyed(resourceRef);
                if (resourceRef.getResName().toString().equals(suffixedResourceName))
                {
                    queue.add(true);
                }
            }
        };
        if (waitForDestroyEventRef)
        {
            drbdEventService.addObserver(destroyObserver, DrbdStateTracker.OBS_RES_DSTR);
        }
        else
        {
            queue.add(true);
        }
        simpleSetupCommand(drbdRscData, null, "down");
        @Nullable Boolean success = null;
        try
        {
            success = queue.poll(DOWN_WAIT_TIMEOUT_SEC, TimeUnit.SECONDS);
        }
        catch (InterruptedException exc)
        {
            Thread.currentThread().interrupt();
        }
        finally
        {
            drbdEventService.removeObserver(destroyObserver);
        }

        if (success == null || !success)
        {
            throw new StorageException("DRBD resource was not destroyed after " + DOWN_WAIT_TIMEOUT_SEC + " seconds");
        }
    }

    /**
     * Switches a DRBD resource to primary mode
     *
     * @throws StorageException if primary didn't work
     */
    public void primary(
        DrbdRscData<Resource> drbdRscData,
        boolean force,
        boolean withDrbdSetup
    )
        throws StorageException
    {
        List<String> command = new ArrayList<>();
        if (withDrbdSetup)
        {
            command.add(DRBDSETUP_UTIL);
            if (force)
            {
                command.add("--force");
            }
            command.add("primary");
            command.add(drbdRscData.getSuffixedResourceName());
        }
        else
        {
            command.add(DRBDADM_UTIL);
            command.add("-vvv");
            command.add("primary");
            if (force)
            {
                command.add("--force");
            }
            command.add(drbdRscData.getSuffixedResourceName());
        }


        String[] commandArr = command.toArray(new String[0]);
        Commands.genericExecutor(
            extCmdFactory.create(),
            commandArr,
            "Failed to set resource '" + drbdRscData.getSuffixedResourceName() + "' to primary",
            "Failed to set resource '" + drbdRscData.getSuffixedResourceName() + "' to primary",
            new RetryHandler()
            {
                private int retryCount = 3;

                @Override
                public boolean skip(OutputData outDataRef)
                {
                    return false;
                }

                @Override
                public boolean retry(OutputData outputDataRef)
                {
                    String errStr = new String(outputDataRef.stderrData, StandardCharsets.UTF_8);
                    boolean retryFlag = errStr.contains("Concurrent state changes detected and aborted") &&
                        retryCount > 0;
                    if (retryFlag)
                    {
                        --retryCount;
                        try
                        {
                            Thread.sleep(500);
                        }
                        catch (InterruptedException ignored)
                        {
                        }
                    }
                    return retryFlag;
                }
            }
        );
    }

    /**
     * Switches a DRBD resource to primary mode with auto close (secondary)
     *
     * @throws StorageException If primary command didn't work
     */
    public DrbdPrimary primaryAutoClose(
        DrbdRscData<Resource> drbdRscData,
        boolean force,
        boolean withDrbdSetup
    )
        throws StorageException
    {
        return new DrbdPrimary(this, drbdRscData, force, withDrbdSetup);
    }

    /**
     * Switches a resource to secondary mode
     */
    public void secondary(DrbdRscData<Resource> drbdRscData) throws ExtCmdFailedException
    {
        simpleAdmCommand(drbdRscData, "secondary");
    }

    /**
     * Switches a resource to secondary mode after mkfs, retrying when DRBD reports the device as
     * held open by another process. On Talos and other systems with active block-device probing
     * (machined/udev/multipathd), the kernel uevent for a freshly-promoted device may cause an
     * external probe to open the device just before LINSTOR demotes it back to Secondary, producing
     * "Device is held open by someone" (errno -12) and aborting resource initialization. Probes
     * typically release the fd within milliseconds, so a short retry with exponential backoff is
     * sufficient to win the race without changing the contract of {@link #secondary}.
     *
     * Related upstream issue: https://github.com/LINBIT/linstor-server/issues/268
     */
    public void secondaryAfterMkfs(DrbdRscData<Resource> drbdRscData) throws ExtCmdFailedException
    {
        execAdmCommand(drbdRscData, null, this::executeWithRetryOnDeviceHeldOpen, "secondary");
    }

    /**
     * Connects a resource to its peer resuorces on other hosts
     *
     */
    public void connect(DrbdRscData<Resource> drbdRscData, boolean discard) throws ExtCmdFailedException
    {
        adjust(drbdRscData, false, true, discard);
    }

    /**
     * Disconnects a resource from its peer resources on other hosts
     */
    public void disconnect(DrbdRscData<Resource> drbdRscData) throws ExtCmdFailedException
    {
        simpleAdmCommand(drbdRscData, "disconnect");
    }

    /**
     * Attaches a volume to its disk
     *
     */
    public void attach(DrbdVlmData<Resource> drbdVlmData) throws ExtCmdFailedException
    {
        adjust(drbdVlmData.getRscLayerObject(), true, false, false);
    }

    /**
     * Detaches a volume from its disk
     *
     * @param diskless If true, convert to a diskless client volume
     */
    public void detach(DrbdVlmData<Resource> drbdVlmData, boolean diskless) throws ExtCmdFailedException
    {
        List<String> commands = new ArrayList<>();
        commands.add(DRBDSETUP_UTIL);
        commands.add("detach");
        commands.add(Integer.toString(drbdVlmData.getVlmDfnLayerObject().getMinorNr().value));

        if (diskless)
        {
            commands.add("--diskless");
        }
        execute(commands);
    }

    /**
     * <p>Calls {@code drbdadm [options based on given parameters] -- --force --create-md} to create the metadata
     * information for a volume.</p>
     *
     * <p>Uses I/O progress monitoring so large volumes don't get killed prematurely.</p>
     *
     * <p>The effective size is stored in the new meta data as the last agreed size of the device. LINSTOR sets it
     * for non-initial replicas of a thin volume (see {@code DrbdLayer#createMetaData}), so that their first attach
     * does not treat the whole device as newly grown region. Without it, DRBD 9.2.18 / 9.3.2 and later mark the
     * whole device out of sync at the first attach unless {@code rs-discard-granularity} is configured. Older DRBD
     * versions do the same when the volume attaches while it is already connected, for example when a volume
     * definition is added to an existing resource or after a toggle-disk.</p>
     *
     * <p>If {@code --effective-size} is given, drbdadm adds {@code --diskful-peers} with the node IDs of all diskful
     * peers from the {@code .res} file itself. drbd-utils 9.28.0 introduced both options, but drbdadm 9.28.0 to
     * 9.34.x builds the {@code --diskful-peers} list with a wrong {@code snprintf} size and aborts with
     * "buffer overflow detected" on distributions that compile with {@code _FORTIFY_SOURCE=3} (RHEL 10,
     * Ubuntu 24.04). The option is therefore only used from 9.35.0 on, which contains the fix
     * (drbd-utils commit 0d52b652).</p>
     *
     * @param drbdVlmData The DRBD volume for which this method should create metadata for.
     * @param peers is used as {@code --max-peers $peers} option.
     * @param bitmapBlockSize ignored unless DRBD utils version is >= 9.33.0. If utils is recent enough this parameter
     *      is attached as {@code bitmap-block-size $bitmapBlockSize}.
     * @param hasDataRef the volume already holds data (e.g. a restored backup)
     * @param effectiveSizeInKiBRef ignored unless DRBD utils version is >= 9.35.0 and the parameter is non-null and
     *      larger than 0. If the conditions are met, the parameter is attached as
     *      {@code --effective-size ${effectiveSizeInKiBref}k}.
     */
    public void createMd(
        DrbdVlmData<Resource> drbdVlmData,
        int peers,
        int bitmapBlockSize,
        boolean hasDataRef,
        @Nullable Long effectiveSizeInKiBRef
    )
        throws ExtCmdFailedException
    {
        ioAwareAdmCommand(
            drbdVlmData.getRscLayerObject(),
            drbdVlmData.getVlmNr(),
            createMdArgs(drbdVersion.getUtilsVsn(), peers, bitmapBlockSize, hasDataRef, effectiveSizeInKiBRef)
                .toArray(new String[0])
        );
    }

    /**
     * The drbdadm arguments of {@link #createMd}. If the volume already holds data, all bits of the bitmap are set:
     * the data counts as written, as create-md otherwise clears the day0 bitmap, which then claims that the data was
     * never written (the zero extents of {@code drbdmeta cbt-dump}).
     */
    static List<String> createMdArgs(
        ExtToolsInfo.Version utilsVsnRef,
        int peersRef,
        int bitmapBlockSizeRef,
        boolean hasDataRef,
        @Nullable Long effectiveSizeInKiBRef
    )
    {
        List<String> args = new ArrayList<>();
        args.add("--max-peers");
        args.add(Integer.toString(peersRef));
        if (utilsVsnRef.greaterOrEqual(DRBD_UTILS_WITH_BITMAP_BLOCK_SIZE))
        {
            args.add("--bitmap-block-size");
            args.add(Integer.toString(bitmapBlockSizeRef));
        }
        if (utilsVsnRef.greaterOrEqual(DRBD_UTILS_9_35_0) &&
            effectiveSizeInKiBRef != null && effectiveSizeInKiBRef > 0)
        {
            args.add("--effective-size");
            args.add(Long.toString(effectiveSizeInKiBRef) + "k");
        }
        args.add("--");
        args.add("--force");
        if (hasDataRef && utilsVsnRef.greaterOrEqual(DRBD_UTILS_WITH_CREATE_MD_INITIALIZE_BITMAP))
        {
            args.add("--initialize-bitmap=set-all");
        }
        args.add("create-md");
        return args;
    }

    public void drbdMetaCheckResize(String blockDevPath, int minorNr) throws ExtCmdFailedException
    {
        String[] checkResizeCmd = new String[] {
            DRBDMETA_UTIL,
            Integer.toString(minorNr),
            "v09",
            blockDevPath,
            "internal",
            "check-resize"
        };
        ExtCmd utilsCmd = extCmdFactory.create();

        try
        {
            OutputData outputData = utilsCmd.exec(checkResizeCmd);
            if (outputData.exitCode != 0)
            {
                throw new ExtCmdFailedException(checkResizeCmd, outputData);
            }
        }
        catch (ChildProcessTimeoutException timeoutExc)
        {
            throw new ExtCmdFailedException(checkResizeCmd, timeoutExc);
        }
        catch (IOException ioExc)
        {
            throw new ExtCmdFailedException(checkResizeCmd, ioExc);
        }
    }

    /**
     * Calls drbdmeta to determine whether DRBD meta data exists on a volume
     */
    public boolean hasMetaData(String blockDevPath, int minorNr, String mdTypeParam) throws ExtCmdFailedException
    {
        // It is probably safer to fail because missing meta data was not detected than
        // to overwrite existing meta data because it was not detected, therefore default
        // to true, indicating that meta data exists
        boolean mdFlag = true;

        String[] params = getGetGiCommand(minorNr, blockDevPath, mdTypeParam);
        ExtCmd utilsCmd = extCmdFactory.create();
        File nullDevice = new File(Platform.nullDevice());
        try
        {
            OutputData outputData = utilsCmd.pipeExec(ProcessBuilder.Redirect.from(nullDevice), params);
            if (outputData.exitCode == DRBDMETA_NO_VALID_MD_RC || outputData.exitCode == DRBDMETA_STRANGE_BM_OFFSET)
            {
                mdFlag = false;
            }
        }
        catch (ChildProcessTimeoutException timeoutExc)
        {
            throw new ExtCmdFailedException(params, timeoutExc);
        }
        catch (IOException ioExc)
        {
            throw new ExtCmdFailedException(params, ioExc);
        }
        return mdFlag;
    }

    public String getCurrentGID(String blockDevPath, int minorNr, String mdTypeParam) throws ExtCmdFailedException
    {
        String ret;

        String[] params = getGetGiCommand(minorNr, blockDevPath, mdTypeParam);
        ExtCmd utilsCmd = extCmdFactory.create();
        try
        {
            OutputData outputData = utilsCmd.exec(params);
            ret = new String(outputData.stdoutData, StandardCharsets.UTF_8);
        }
        catch (ChildProcessTimeoutException timeoutExc)
        {
            throw new ExtCmdFailedException(params, timeoutExc);
        }
        catch (IOException ioExc)
        {
            throw new ExtCmdFailedException(params, ioExc);
        }
        return ret;
    }

    private static String[] getGetGiCommand(int minorNr, String blockDevPath, String mdTypeParam)
    {
        return new String[] {
            DRBDMETA_UTIL,
            Integer.toString(minorNr),
            "v09",
            blockDevPath,
            mdTypeParam,
            "get-gi",
            "--node-id",
            "0",
            "--force"// force is needed if the drbd-resource is still in Negotiating state or earlier.
            // in that case, drbdmeta asks "Exclusive open failed. Do it anyways?" and expects to type 'yes'.
            // should not break anything
        };
    }

    public void setGi(DrbdVlmData<Resource> drbdVlmData, DrbdGiStringBuilder drbdGiStringBuilderRef)
        throws ExtCmdFailedException
    {
        setGi(drbdVlmData, drbdGiStringBuilderRef, null);
    }

    public void setGi(
        DrbdVlmData<Resource> drbdVlmData,
        DrbdGiStringBuilder drbdGiStringBuilderRef,
        @Nullable NodeId targetNodeId
    )
        throws ExtCmdFailedException
    {
        boolean internal = false;
        @Nullable String metaDisk = drbdVlmData.getExtMetaDiskPath();
        if (metaDisk == null)
        {
            metaDisk = drbdVlmData.getDataDevice();
            internal = true;
        }
        setGi(
            targetNodeId == null ? drbdVlmData.getRscLayerObject().getNodeId() : targetNodeId,
            drbdVlmData.getVlmDfnLayerObject().getMinorNr(),
            metaDisk,
            drbdGiStringBuilderRef,
            internal
        );
    }

    /**
     * Calls drbdmeta to create the metadata information for a volume
     */
    public void setGi(
        NodeId nodeId,
        MinorNumber minorNr,
        String blockDevPath,
        DrbdGiStringBuilder drbdGiStringBuilderRef,
        boolean internal
    )
        throws ExtCmdFailedException
    {
        String giString = drbdGiStringBuilderRef.build();
        if (drbdGiStringBuilderRef.isUpToDate() && drbdGiStringBuilderRef.getCurrentUuid() == null)
        {
            throw new ImplementationError(
                "Current GI must not be null when setting volume as UpToDate. GI: " + giString
            );
        }
        execute(
            DRBDMETA_UTIL,
            "--force",
            "--node-id", Integer.toString(nodeId.value),
            String.valueOf(minorNr.value),
            "v09",
            blockDevPath,
            internal ? "internal" : "flex-external",
            "set-gi", giString
        );
    }

    /**
     * For debug purposes
     *
     */
    public void showGi(DrbdVlmData<Resource> vlmDataRef) throws ExtCmdFailedException
    {
        DrbdRscData<Resource> rscData = vlmDataRef.getRscLayerObject();
        execute(
            DRBDSETUP_UTIL,
            "show-gi",
            rscData.getSuffixedResourceName(),
            rscData.getNodeId().value + "",
            vlmDataRef.getVlmNr().value + ""
        );
    }

    public void suspendIo(DrbdRscData<Resource> drbdRscData)
        throws ExtCmdFailedException
    {
        execute(DRBDADM_UTIL, "suspend-io", drbdRscData.getSuffixedResourceName());
    }

    public void resumeIo(DrbdRscData<Resource> drbdRscData)
        throws ExtCmdFailedException
    {
        execute(DRBDADM_UTIL, "resume-io", drbdRscData.getSuffixedResourceName());
    }

    public void resumeIoOnMinorNr(DrbdRscData<Resource> drbdRscData) throws ExtCmdFailedException
    {
        for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
        {
            execute(
                DRBDSETUP_UTIL,
                "resume-io",
                Integer.toString(drbdVlmData.getVlmDfnLayerObject().getMinorNr().value)
            );
        }
    }

    public void waitConnectResource(DrbdRscData<Resource> drbdRscData, int timeout) throws ExtCmdFailedException
    {
        waitForFamily(drbdRscData, timeout, "wait-connect-resource");
    }

    public void waitSyncResource(DrbdRscData<Resource> drbdRscData, int timeout) throws ExtCmdFailedException
    {
        waitForFamily(drbdRscData, timeout, "wait-sync-resource");
    }

    /**
     * Calls drbdadm sh-list-adjustable all and returns a lower case list of resources that need to be adjusted.
     * On error exit code != 0, null will be returned
     * @return lower case resource list, except on exit code !=0 null will be returned
     * @throws ExtCmdFailedException if timeout or io exception
     */
    public @Nullable List<String> listAdjustable() throws ExtCmdFailedException
    {
        @Nullable List<String> ret = null;
        // it isn't worth only specifying our interested resources, as drbdadm will read all files anyway.
        String[] cmd = new String[]{ DRBDADM_UTIL, "sh-list-adjustable", "all" };
        ExtCmd utilsCmd = extCmdFactory.create();
        try
        {
            OutputData outputData = utilsCmd.exec(cmd);
            if (outputData.exitCode == 0)
            {
                String output = new String(outputData.stdoutData, StandardCharsets.UTF_8);
                var resLines = output.split("\n");
                ret = Arrays.stream(resLines).map(String::toLowerCase).collect(Collectors.toList());
            }
        }
        catch (ChildProcessTimeoutException exc)
        {
            throw new ExtCmdFailedException(cmd, exc);
        }
        catch (IOException ioExc)
        {
            throw new ExtCmdFailedException(cmd, ioExc);
        }
        return ret;
    }


    public void deletePeer(DrbdRscData<Resource> peerRscData) throws ExtCmdFailedException
    {
        deletePeer(peerRscData.getSuffixedResourceName(), peerRscData.getNodeId().value);
    }

    public void deletePeer(String suffixedRscName, int nodeId) throws ExtCmdFailedException
    {
        execute(
            DRBDSETUP_UTIL,
            "del-peer",
            suffixedRscName,
            Integer.toString(nodeId)
        );
    }

    public void forgetPeer(DrbdRscData<Resource> rscData) throws ExtCmdFailedException
    {
        forgetPeer(rscData.getSuffixedResourceName(), rscData.getNodeId().value);
    }

    public void forgetPeer(String suffixedRscName, int nodeId) throws ExtCmdFailedException
    {
        execute(
            DRBDSETUP_UTIL,
            "forget-peer",
            suffixedRscName,
            Integer.toString(nodeId)
        );
    }

    public String drbdSetupStatus() throws StorageException
    {
        try
        {
            OutputData drbdStatusCmd = extCmdFactory.create()
                .exec("drbdsetup", "status");
            if (drbdStatusCmd.exitCode != 0)
            {
                throw new StorageException(
                    "Checking drbd state failed: " + new String(drbdStatusCmd.stderrData, StandardCharsets.UTF_8));
            }
            return new String(drbdStatusCmd.stdoutData, StandardCharsets.UTF_8);
        }
        catch (ChildProcessTimeoutException | IOException exc)
        {
            throw new StorageException("Checking drbd state failed", exc);
        }
    }

    public boolean drbdSetupStatusRscIsUp(String rscName) throws StorageException
    {
        try
        {
            OutputData output = extCmdFactory.create()
                .exec("drbdsetup", "status", rscName);
            return output.exitCode == 0;
        }
        catch (ChildProcessTimeoutException | IOException exc)
        {
            throw new StorageException("Checking drbd state failed", exc);
        }
    }

    /**
     * Writes the changed block tracking bitmap of the volume to its metadata. Only allowed while the resource's I/O
     * is suspended.
     */
    public void cbtFlush(DrbdVlmData<Resource> drbdVlmDataRef) throws ExtCmdFailedException
    {
        execute(DRBDSETUP_UTIL, "cbt-flush", getMinorNrStr(drbdVlmDataRef));
    }

    /**
     * Starts a new changed block tracking interval of the volume at the given bookmark id. Only allowed after a
     * {@link #cbtFlush} within the same I/O suspension.
     *
     * @param bookmarkIdRef up to 16 hex digits
     */
    public void cbtStart(DrbdVlmData<Resource> drbdVlmDataRef, String bookmarkIdRef) throws ExtCmdFailedException
    {
        execute(DRBDSETUP_UTIL, "cbt-start", getMinorNrStr(drbdVlmDataRef), bookmarkIdRef);
    }

    /**
     * Stops the changed block tracking of the volume and frees its bitmap slot.
     */
    public void cbtStop(DrbdVlmData<Resource> drbdVlmDataRef) throws ExtCmdFailedException
    {
        execute(DRBDSETUP_UTIL, "cbt-stop", getMinorNrStr(drbdVlmDataRef));
    }

    public CbtStatus cbtStatus(DrbdVlmData<Resource> drbdVlmDataRef) throws ExtCmdFailedException, StorageException
    {
        OutputData outputData = execute(DRBDSETUP_UTIL, "cbt-status", getMinorNrStr(drbdVlmDataRef));
        return CbtStatus.parse(new String(outputData.stdoutData, StandardCharsets.UTF_8));
    }

    private static String getMinorNrStr(DrbdVlmData<Resource> drbdVlmDataRef)
    {
        return Integer.toString(drbdVlmDataRef.getVlmDfnLayerObject().getMinorNr().value);
    }

    public void invalidate(DrbdRscData<Resource> drbdRscDataRef) throws ExtCmdFailedException
    {
        execute(DRBDADM_UTIL, "invalidate", drbdRscDataRef.getSuffixedResourceName());
    }

    public void invalidate(DrbdVlmData<Resource> drbdVlmDataRef) throws ExtCmdFailedException
    {
        execute(DRBDADM_UTIL, "invalidate", drbdVlmDataRef.getIdentifier());
    }

    private void simpleSetupCommand(
        DrbdRscData<Resource> drbdRscData,
        @Nullable VolumeNumber vlmNr,
        String... subCommands
    )
        throws ExtCmdFailedException
    {
        List<String> command = new ArrayList<>();
        command.add(DRBDSETUP_UTIL);
        command.addAll(Arrays.asList(subCommands));

        String drbdObj = drbdRscData.getSuffixedResourceName();
        if (vlmNr != null)
        {
            drbdObj += "/" + vlmNr.value;
        }
        command.add(drbdObj);

        execute(command);
    }

    private void simpleAdmCommand(DrbdRscData<Resource> drbdRscData, String subcommand) throws ExtCmdFailedException
    {
        simpleAdmCommand(drbdRscData, null, subcommand);
    }

    private void simpleAdmCommand(
        DrbdRscData<Resource> drbdRscData,
        @Nullable VolumeNumber volNum,
        String... subCommands
    )
        throws ExtCmdFailedException
    {
        execAdmCommand(drbdRscData, volNum, this::execute, subCommands);
    }

    private void ioAwareAdmCommand(
        DrbdRscData<Resource> drbdRscData,
        @Nullable VolumeNumber volNum,
        String... subCommands
    )
        throws ExtCmdFailedException
    {
        // Resolve this volume's backing storage devices (data + .meta) to their sysfs 'stat' files so
        // I/O progress mode survives the metadata flush at the end of e.g. 'drbdadm create-md', when
        // the per-process /proc/<pid>/io counters are frozen. Empty set -> pid-io-only monitoring.
        final Set<String> ioProgressStatFiles = volNum == null
            ? Collections.emptySet()
            : DeviceStatUtils.resolveSysStatFiles(
                extCmdFactory,
                LayerVlmUtils.getStorageDevicePaths(drbdRscData, volNum)
            );
        execAdmCommand(drbdRscData, volNum, cmdList -> execute(cmdList, ioProgressStatFiles), subCommands);
    }

    private void execAdmCommand(
        DrbdRscData<Resource> drbdRscData,
        @Nullable VolumeNumber vlmNr,
        ExceptionThrowingConsumer<List<String>, ExtCmdFailedException> cmdExecutor,
        String... subCommands
    )
        throws ExtCmdFailedException
    {
        List<String> command = new ArrayList<>();
        command.add(DRBDADM_UTIL);
        command.add("-vvv");

        // Using -c disables /etc/drbd.d/global_common.conf
        // command.add("-c");
        // command.add("/etc/drbd.d/" + resourceName.displayValue + ".res");

        // command.addAll(asConfigParameter(resourceName.value));
        command.addAll(Arrays.asList(subCommands));
        String resName = drbdRscData.getSuffixedResourceName();
        if (vlmNr != null)
        {
            resName += "/" + vlmNr.value;
        }
        command.add(resName);

        cmdExecutor.accept(command);
    }

    private void waitForFamily(
        DrbdRscData<Resource> drbdRscData,
        int timeout,
        String commandRef
    )
        throws ExtCmdFailedException
    {
        execute(
            DRBDSETUP_UTIL,
            commandRef,
            "--wait-after-sb=yes",
            "--wfc-timeout=" + timeout,
            drbdRscData.getSuffixedResourceName()
        );
    }

    private OutputData execute(String... command) throws ExtCmdFailedException
    {
        return execute(Arrays.asList(command));
    }

    private OutputData execute(List<String> commandList) throws ExtCmdFailedException
    {
        return execute(commandList, false, Collections.emptySet());
    }

    private void execute(List<String> commandList, Set<String> ioProgressDeviceStatFiles)
        throws ExtCmdFailedException
    {
        execute(commandList, true, ioProgressDeviceStatFiles);
    }

    private OutputData execute(
        List<String> commandList,
        boolean setIoProgressmodeRef,
        Set<String> ioProgressDeviceStatFiles
    )
        throws ExtCmdFailedException
    {
        String[] command = commandList.toArray(new String[commandList.size()]);
        try
        {
            File nullDevice = new File(Platform.nullDevice());
            ExtCmd extCmd = extCmdFactory.create();
            if (Platform.isWindows())
            {
                extCmd.setTimeout(TimeoutType.WAIT, DFLT_WINDOWS_TIMEOUT_MS);
            }
            else if (setIoProgressmodeRef)
            {
                // ioProgressMode is not available for windows, since IO polling is based on /proc/<pid>/io
                extCmd.setIoProgressMode(true, ioProgressDeviceStatFiles);
            }
            OutputData outputData = extCmd.pipeExec(ProcessBuilder.Redirect.from(nullDevice), command);
            if (outputData.exitCode != 0)
            {
                throw new ExtCmdFailedException(command, outputData);
            }
            return outputData;
        }
        catch (ChildProcessTimeoutException timeoutExc)
        {
            throw new ExtCmdFailedException(command, timeoutExc);
        }
        catch (IOException ioExc)
        {
            throw new ExtCmdFailedException(command, ioExc);
        }
    }

    private void executeWithRetryOnDeviceHeldOpen(List<String> commandList) throws ExtCmdFailedException
    {
        String[] command = commandList.toArray(new String[0]);
        File nullDevice = new File(Platform.nullDevice());
        OutputData lastOutput = null;
        for (int attempt = 1; attempt <= SECONDARY_RETRY_MAX_ATTEMPTS; attempt++)
        {
            try
            {
                ExtCmd extCmd = extCmdFactory.create();
                if (Platform.isWindows())
                {
                    extCmd.setTimeout(TimeoutType.WAIT, DFLT_WINDOWS_TIMEOUT_MS);
                }
                lastOutput = extCmd.pipeExec(ProcessBuilder.Redirect.from(nullDevice), command);
                if (lastOutput.exitCode == 0)
                {
                    break;
                }
                if (!isDeviceHeldOpenError(lastOutput) || attempt == SECONDARY_RETRY_MAX_ATTEMPTS)
                {
                    throw new ExtCmdFailedException(command, lastOutput);
                }
            }
            catch (ChildProcessTimeoutException timeoutExc)
            {
                throw new ExtCmdFailedException(command, timeoutExc);
            }
            catch (IOException ioExc)
            {
                throw new ExtCmdFailedException(command, ioExc);
            }
            long sleepMs = Math.min(
                SECONDARY_RETRY_INITIAL_BACKOFF_MS * (1L << (attempt - 1)),
                SECONDARY_RETRY_MAX_BACKOFF_MS
            );
            try
            {
                Thread.sleep(sleepMs);
            }
            catch (InterruptedException ie)
            {
                Thread.currentThread().interrupt();
                throw new ExtCmdFailedException(command, lastOutput);
            }
        }
    }

    static boolean isDeviceHeldOpenError(OutputData outputData)
    {
        boolean ret;
        if (outputData == null || outputData.stderrData == null)
        {
            ret = false;
        }
        else
        {
            String stderr = new String(outputData.stderrData, StandardCharsets.UTF_8);
            ret = stderr.contains(DEVICE_HELD_OPEN_ERR_MSG);
        }
        return ret;
    }

    /**
     * The changed block tracking state of a volume, as reported by {@code drbdsetup cbt-status}.
     *
     * @param bookmarkId the id the current interval was started with (16 upper case hex digits), {@code null} if no
     *     tracking is active
     * @param state {@code valid}, {@code invalid} or {@code stopped}
     */
    public record CbtStatus(@Nullable String bookmarkId, String state)
    {
        private static final ObjectMapper OBJ_MAPPER = new ObjectMapper();

        public static final String STATE_STOPPED = "stopped";

        public boolean isActive()
        {
            return !STATE_STOPPED.equals(state);
        }

        static CbtStatus parse(String jsonRef) throws StorageException
        {
            try
            {
                JsonNode root = OBJ_MAPPER.readTree(jsonRef);
                JsonNode stateNode = root == null ? null : root.get("state");
                if (stateNode == null)
                {
                    throw new StorageException("Unexpected output of drbdsetup cbt-status: " + jsonRef);
                }
                JsonNode idNode = root.get("id");
                return new CbtStatus(idNode == null ? null : idNode.asText(), stateNode.asText());
            }
            catch (JsonProcessingException exc)
            {
                throw new StorageException("Unable to parse the output of drbdsetup cbt-status: " + jsonRef, exc);
            }
        }
    }

    public static class DrbdPrimary implements AutoCloseable
    {
        private final DrbdAdm drbdAdm;
        private final DrbdRscData<Resource> drbdRscData;

        public DrbdPrimary(
            DrbdAdm drbdAdmRef, DrbdRscData<Resource> drbdRscDataRef, boolean primary, boolean withDrbdSetup)
            throws StorageException
        {
            this.drbdAdm = drbdAdmRef;
            drbdRscData = drbdRscDataRef;

            drbdAdm.primary(drbdRscData, primary, withDrbdSetup);
        }

        @Override
        public void close() throws ExtCmdFailedException
        {
            drbdAdm.secondaryAfterMkfs(drbdRscData);
        }
    }
}
