package com.linbit.linstor.layer.dmsetup.writecache;

import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.devmgr.DeviceHandler;
import com.linbit.linstor.core.devmgr.exceptions.ResourceException;
import com.linbit.linstor.core.devmgr.exceptions.VolumeException;
import com.linbit.linstor.core.objects.AbsResource;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.pojos.LocalPropsChangePojo;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.layer.DeviceLayer;
import com.linbit.linstor.layer.ReadOnlyOpener;
import com.linbit.linstor.layer.ReadOnlySnapshotHandle;
import com.linbit.linstor.layer.dmsetup.CacheFlushUtils;
import com.linbit.linstor.layer.dmsetup.DmSetupUtils;
import com.linbit.linstor.layer.utils.LayerVlmSizeUtils;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.writecache.WritecacheRscData;
import com.linbit.linstor.storage.data.adapter.writecache.WritecacheVlmData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.utils.ShellUtils;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.util.Collections;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;

public class WritecacheLayer implements DeviceLayer
{
    private static final String FORMAT_DEV_PATH = "/dev/mapper/%s";

    /**
     * Maps the ApiConsts.KEY_WRITECACHE_OPTS* to the actual argument keys
     */
    private static final Map<String, String> OPTS_LUT;

    private final ErrorReporter errorReporter;
    private final ExtCmdFactory extCmdFactory;
    private final Provider<DeviceHandler> resourceProcessorProvider;

    private @Nullable Props localNodeProps;
    private final StltConfigAccessor stltConfAccessor;

    static
    {
        OPTS_LUT = new TreeMap<>();
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_START_SECTOR, "start_sector");
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_HIGH_WATERMARK, "high_watermark");
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_LOW_WATERMARK, "low_watermark");
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_WRITEBACK_JOBS, "writeback_jobs");
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_AUTOCOMMIT_BLOCKS, "autocommit_blocks");
        OPTS_LUT.put(ApiConsts.KEY_WRITECACHE_OPTION_AUTOCOMMIT_TIME, "autocommit_time");
        // special handling for KEY_WRITE_CAHCE_OPTION_FUA
    }

    @Inject
    public WritecacheLayer(
        ErrorReporter errorReporterRef,
        ExtCmdFactory extCmdFactoryRef,
        Provider<DeviceHandler> resourceProcessorProviderRef,
        StltConfigAccessor stltConfAccessorRef
    )
    {
        errorReporter = errorReporterRef;
        extCmdFactory = extCmdFactoryRef;
        resourceProcessorProvider = resourceProcessorProviderRef;
        stltConfAccessor = stltConfAccessorRef;
    }

    @Override
    public String getName()
    {
        return this.getClass().getSimpleName();
    }


    @Override
    public void prepare(
        Set<AbsRscLayerObject<Resource>> rscObjListRef,
        Set<AbsRscLayerObject<Snapshot>> snapObjListRef
    )
        throws StorageException, DatabaseException
    {
        errorReporter.logTrace("Writecache: listing all 'writecache' devices");
        Set<String> dmDeviceNames = DmSetupUtils.list(extCmdFactory.create(), "writecache");

        for (AbsRscLayerObject<Resource> rscDataObj : rscObjListRef)
        {
            WritecacheRscData<Resource> rscData = (WritecacheRscData<Resource>) rscDataObj;
            for (WritecacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
            {
                String devName = getIdentifier(vlmData);
                boolean exists = false;
                for (String dmDev : dmDeviceNames)
                {
                    if (dmDev.equals(devName))
                    {
                        exists = true;
                        break;
                    }
                }
                String identifier = devName;

                vlmData.setExists(exists);
                vlmData.setIdentifier(identifier);
                if (!exists)
                {
                    errorReporter.logTrace(
                        "Writecache: device not found for identifier: %s",
                        identifier
                    );
                    vlmData.setDevicePath(null);
                }
                else
                {
                    errorReporter.logTrace("Writecache: device exists: %s", devName);
                    vlmData.setDevicePath(
                        String.format(
                            FORMAT_DEV_PATH,
                            identifier
                        )
                    );
                }
            }
        }
    }

    private String getIdentifier(VlmProviderObject<Resource> vlmDataRef)
    {
        AbsRscLayerObject<Resource> rscData = vlmDataRef.getRscLayerObject();
        return String.format(
            "linstor_writecache_%s%s_%05d",
            rscData.getResourceName().displayValue,
            rscData.getResourceNameSuffix(),
            vlmDataRef.getVlmNr().value
        );
    }

    @Override
    public boolean isSuspendIoSupported()
    {
        return true;
    }

    @Override
    public void suspendIo(AbsRscLayerObject<Resource> rscDataRef, boolean asRootLayerRef)
        throws ExtCmdFailedException, StorageException
    {
        if (asRootLayerRef)
        {
            DmSetupUtils.suspendIo(
                errorReporter,
                extCmdFactory,
                rscDataRef,
                true,
                vlmData -> DmSetupUtils.flushOnSuspend(
                    extCmdFactory,
                    vlmData
                )
            );
        }
        else
        {
            DmSetupUtils.flush(extCmdFactory, rscDataRef);
        }
    }

    @Override
    public void resumeIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException, StorageException
    {
        DmSetupUtils.suspendIo(errorReporter, extCmdFactory, rscDataRef, false, null);
    }

    @Override
    public void updateSuspendState(AbsRscLayerObject<Resource> rscDataRef)
        throws DatabaseException, ExtCmdFailedException
    {
        rscDataRef.setIsSuspended(DmSetupUtils.isSuspended(extCmdFactory, rscDataRef));
    }

    @Override
    public void processResource(
        AbsRscLayerObject<Resource> rscLayerDataRef,
        ApiCallRcImpl apiCallRcRef
    )
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        WritecacheRscData<Resource> rscData = (WritecacheRscData<Resource>) rscLayerDataRef;
        StateFlags<Flags> rscFlags = rscData.getAbsResource().getStateFlags();
        boolean shouldRscExist = rscFlags.isUnset(
            Resource.Flags.DELETE,
            Resource.Flags.INACTIVE,
            Resource.Flags.DISK_REMOVING
        );
        for (WritecacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
        {
            Volume vlm = (Volume) vlmData.getVolume();
            StateFlags<Volume.Flags> vlmFlags = vlm.getFlags();
            boolean shouldVlmExist = vlmFlags.isUnset(
                Volume.Flags.DELETE,
                Volume.Flags.CLONING
            ) && vlmData.getVolume().getVolumeDefinition().getFlags().isUnset(
                VolumeDefinition.Flags.DELETE
            );
            if (!shouldRscExist || !shouldVlmExist)
            {
                if (vlmData.exists())
                {
                    errorReporter.logDebug(
                        "Writecache: removing %s (%s)",
                        vlmData.getIdentifier(),
                        vlmData.getDevicePath()
                    );
                    DmSetupUtils.remove(extCmdFactory.create(), vlmData.getIdentifier());
                    vlmData.setExists(false);
                    vlmData.setDevicePath(null);
                }
                else
                {
                    errorReporter.logDebug(
                        "Writecache: noop when removing %s (%s), as it does not exist",
                        vlmData.getIdentifier(),
                        vlmData.getDevicePath()
                    );
                }
            }
            else if (vlmFlags.isSet(Volume.Flags.RESIZE) &&
                vlm.getVolumeDefinition().getFlags().isSet(VolumeDefinition.Flags.RESIZE_SHRINK) &&
                vlmData.exists())
            {
                LayerVlmSizeUtils.updateUsableSizeAndSizeState(extCmdFactory, vlmData);
                if (vlmData.getSizeState().equals(VlmProviderObject.Size.TOO_LARGE))
                {
                    DmSetupUtils.reloadAndResume(
                        extCmdFactory,
                        createDmWritecacheData(apiCallRcRef, vlmData, vlmData.getExpectedSize())
                    );
                }
            }
        }

        resourceProcessorProvider.get().processResource(
            rscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA),
            apiCallRcRef
        );
        AbsRscLayerObject<Resource> cacheRscChild = rscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_WRITECACHE_CACHE);
        if (cacheRscChild == null)
        {
            // we might be an imaginary layer above an NVMe target which does not need a cache...
            errorReporter.logDebug("Writecache: no devices provided to upper layer");
        }
        else
        {
            resourceProcessorProvider.get().processResource(cacheRscChild, apiCallRcRef);
        }

        if (shouldRscExist)
        {
            for (WritecacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
            {
                StateFlags<Volume.Flags> vlmFlags = ((Volume) vlmData.getVolume()).getFlags();
                boolean shouldVlmExist = vlmFlags.isUnset(
                    Volume.Flags.DELETE,
                    Volume.Flags.CLONING
                ) && vlmData.getVolume().getVolumeDefinition().getFlags().isUnset(
                    VolumeDefinition.Flags.DELETE
                );
                if (shouldVlmExist)
                {
                    if (vlmData.exists())
                    {
                        if (vlmFlags.isSet(Volume.Flags.RESIZE))
                        {
                            LayerVlmSizeUtils.updateUsableSizeAndSizeState(extCmdFactory, vlmData);
                            // even if we just shrunk, expected size should be the same as usableSize (due to the
                            // shrinking) however, for the case we miscalculated something, we always try to grow.
                            // growing is idempotent so if we are already at 100% of the device, the command should be a
                            // noop
                            DmSetupUtils.reloadAndResume(
                                extCmdFactory,
                                createDmWritecacheData(apiCallRcRef, vlmData, null)
                            );
                        }
                    }
                    else
                    {
                        DmSetupUtils.create(
                            extCmdFactory,
                            createDmWritecacheData(apiCallRcRef, vlmData, null)
                        );

                        vlmData.setDevicePath(String.format(FORMAT_DEV_PATH, vlmData.getIdentifier()));
                        vlmData.setExists(true);
                        errorReporter.logDebug("Writecache: device (%s) created", vlmData.getDevicePath());
                    }
                }
            }
        }
    }

    private DmSetupUtils.DmWriteCacheData createDmWritecacheData(
        ApiCallRcImpl apiCallRcRef,
        WritecacheVlmData<Resource> vlmDataRef,
        @Nullable Long targetSizeInKib
    )
        throws StorageException
    {
        final VlmProviderObject<Resource> dataChild = vlmDataRef.getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        final VlmProviderObject<Resource> cacheChild = vlmDataRef.getChildBySuffix(
            RscLayerSuffixes.SUFFIX_WRITECACHE_CACHE
        );
        final AdditionalOpts additionalOpts = getAdditionalOpts(vlmDataRef);
        return new DmSetupUtils.DmWriteCacheData(
            vlmDataRef.getIdentifier(),
            0L,
            DmSetupUtils.getEndSector(extCmdFactory, dataChild.getDevicePath(), targetSizeInKib),
            considerCacheAsPmem(apiCallRcRef, cacheChild),
            dataChild.getDevicePath(),
            cacheChild.getDevicePath(),
            4096,
            additionalOpts.count + " " + additionalOpts.opts
        );
    }

    private record AdditionalOpts(int count, String opts)
    {
    }

    private AdditionalOpts getAdditionalOpts(WritecacheVlmData<Resource> vlmDataRef)
    {
        PriorityProps prioProps = getPrioProps(vlmDataRef);
        Map<String, String> dmsetupOptsMap = prioProps.renderRelativeMap(
            ApiConsts.NAMESPC_WRITECACHE_OPTIONS
        );
        StringBuilder dmsetupOptsSb = new StringBuilder();
        for (Entry<String, String> entry : dmsetupOptsMap.entrySet())
        {
            String key = null;
            String value = null;
            switch (entry.getKey())
            {
                case ApiConsts.KEY_WRITECACHE_OPTION_ADDITIONAL -> {
                    key = entry.getValue();
                }
                case ApiConsts.KEY_WRITECACHE_OPTION_FUA -> {
                    if (entry.getValue().equals(ApiConsts.VAL_WRITECACHE_FUA_ON))
                    {
                        key = "fua";
                    }
                    else
                    {
                        key = "nofua";
                    }
                }
                default -> {
                    key = OPTS_LUT.get(entry.getKey());
                    value = entry.getValue();
                }
            }
            dmsetupOptsSb.append(key).append(" ");
            if (value != null)
            {
                dmsetupOptsSb.append(value).append(" ");
            }
        }
        if (!dmsetupOptsSb.isEmpty())
        {
            dmsetupOptsSb.setLength(dmsetupOptsSb.length() - 1); // cut the last " "
        }
        String dmsetupOptsStr = dmsetupOptsSb.toString();
        int dmsetupOpsCounts = ShellUtils.shellSplit(dmsetupOptsStr).size();
        return new AdditionalOpts(dmsetupOpsCounts, dmsetupOptsStr);
    }

    private PriorityProps getPrioProps(WritecacheVlmData<Resource> vlmDataRef)
    {
        Volume vlm = (Volume) vlmDataRef.getVolume();
        ResourceDefinition rscDfn = vlm.getResourceDefinition();
        ResourceGroup rscGrp = rscDfn.getResourceGroup();
        return new PriorityProps(
            vlm.getProps(),
            vlm.getVolumeDefinition().getProps(),
            rscDfn.getProps(),
            rscGrp.getVolumeGroupProps(vlmDataRef.getVlmNr()),
            rscGrp.getProps(),
            localNodeProps,
            stltConfAccessor.getReadonlyProps()
        );
    }

    private boolean considerCacheAsPmem(ApiCallRcImpl apiCallRcRef, VlmProviderObject<Resource> cacheChildRef)
    {
        boolean ret = false;

        boolean allStorPoolsPmem = true;
        boolean onePmem = false;
        Set<StorPool> storPoolSet = LayerVlmUtils.getStorPoolSet(cacheChildRef);
        for (StorPool storPool : storPoolSet)
        {
            if (storPool.isPmem())
            {
                onePmem = true;
            }
            else
            {
                allStorPoolsPmem = false;
            }
        }
        errorReporter.logTrace(
            "Writecache: at least one pmem: %s, all pmem: %s",
            onePmem,
            allStorPoolsPmem
        );

        if (!allStorPoolsPmem && onePmem)
        {
            apiCallRcRef.addEntries(
                ApiCallRcImpl.singleApiCallRc(
                    ApiConsts.MASK_VLM | ApiConsts.MASK_CRT |
                        ApiConsts.WARN_MIXED_PMEM_AND_NON_PMEM,
                    "Some storage pools are based on pmem while others are not. " +
                        "Falling back to 's' mode."
                )
            );
        }
        if (allStorPoolsPmem)
        {
            ret = true;
        }
        errorReporter.logDebug(
            "Writecache: considering used storage pool%s as pmem: %s",
            storPoolSet.size() == 1 ?
                " [" + storPoolSet.iterator().next().getName().displayValue + "]" :
                "s " + storPoolSet,
            ret
        );
        return ret;
    }

    /**
     * A sub-root writecache flushes to its origin directly before the storage snapshot below it is taken, see
     * {@link CacheFlushUtils}. The children are left to the device handler, which takes the storage snapshot.
     */
    @Override
    public boolean processSnapshot(AbsRscLayerObject<Snapshot> snapLayerDataRef, ApiCallRcImpl apiCallRcRef)
        throws StorageException
    {
        @Nullable AbsRscLayerObject<Resource> rscDataToFlush = CacheFlushUtils.getRscDataToFlushForSnapshot(
            snapLayerDataRef
        );
        if (rscDataToFlush != null)
        {
            flushBeforeSnapshot(rscDataToFlush);
        }
        return false;
    }

    private void flushBeforeSnapshot(AbsRscLayerObject<Resource> rscDataRef) throws StorageException
    {
        errorReporter.logDebug(
            "Writecache: flushing %s before taking a snapshot",
            rscDataRef.getSuffixedResourceName()
        );
        DmSetupUtils.flush(extCmdFactory, rscDataRef);
    }

    /**
     * The storage snapshot of the data child holds the plain data: the dm-writecache is flushed to its origin before a
     * snapshot is taken. The cache device is not needed for reading the snapshot.
     */
    @Override
    public <RSC extends AbsResource<RSC>> ReadOnlySnapshotHandle openSnapshotReadOnly(ReadOnlyOpener<RSC> opener)
        throws StorageException, DatabaseException
    {
        VlmProviderObject<RSC> vlm = opener.vlmData();
        VlmProviderObject<RSC> dataChild = getDataChild(vlm);
        ReadOnlySnapshotHandle childHandle = resourceProcessorProvider.get().openSnapshotReadOnly(
            opener.withVlmData(dataChild)
        );
        vlm.setCloneDevicePath(dataChild.getCloneDevicePath());
        return () ->
        {
            try
            {
                childHandle.close();
            }
            finally
            {
                vlm.setCloneDevicePath(null);
            }
        };
    }

    private static <RSC extends AbsResource<RSC>> VlmProviderObject<RSC> getDataChild(VlmProviderObject<RSC> vlm)
    {
        return vlm.getRscLayerObject()
            .getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA)
            .getVlmProviderObject(vlm.getVlmNr());
    }

    @Override
    public void clearCache() throws StorageException
    {
        // noop
    }

    @Override
    public @Nullable LocalPropsChangePojo setLocalNodeProps(Props localNodePropsRef)
    {
        localNodeProps = localNodePropsRef;
        return null;
    }

    @Override
    public boolean resourceFinished(AbsRscLayerObject<Resource> layerDataRef)
    {
        boolean resourceReadySent = true;

        StateFlags<Flags> rscFlags = layerDataRef.getAbsResource().getStateFlags();
        if (rscFlags.isSet(Resource.Flags.DELETE))
        {
            resourceProcessorProvider.get().sendResourceDeletedEvent(layerDataRef);
        }
        else
        {
            AbsRscLayerObject<Resource> cacheRscChild =
                layerDataRef.getChildBySuffix(RscLayerSuffixes.SUFFIX_WRITECACHE_CACHE);
            if (cacheRscChild == null)
            {
                // we might be an imaginary layer above an NVMe target which does not need a cache...
                resourceReadySent = false;
            }
            else
            {
                boolean isActive = rscFlags.isUnset(Resource.Flags.INACTIVE);
                resourceProcessorProvider.get().sendResourceCreatedEvent(
                    layerDataRef,
                    new ResourceState(
                        isActive,
                        // no (drbd) connections to peers
                        Collections.emptyMap(),
                        null, // will be mapped to unknown
                        isActive,
                        null,
                        null
                    )
                );
            }
        }
        return resourceReadySent;
    }

    @Override
    public boolean isDeleteFlagSet(AbsRscLayerObject<?> rscDataRef)
    {
        return false; // no layer specific DELETE flag
    }

    @Override
    public CloneSupportResult getCloneSupport(
        AbsRscLayerObject<?> ignoredSourceRef,
        AbsRscLayerObject<?> ignoredTargetRef
    )
    {
        return CloneSupportResult.PASSTHROUGH;
    }

    @Override
    public DeviceLayerKind getKind()
    {
        return DeviceLayerKind.WRITECACHE;
    }
}
