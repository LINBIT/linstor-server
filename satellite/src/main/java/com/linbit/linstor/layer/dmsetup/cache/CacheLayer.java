package com.linbit.linstor.layer.dmsetup.cache;

import com.linbit.ChildProcessTimeoutException;
import com.linbit.ImplementationError;
import com.linbit.extproc.ChildProcessHandler.TimeoutType;
import com.linbit.extproc.ExtCmd;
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
import com.linbit.linstor.core.objects.AbsVolume;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.pojos.LocalPropsChangePojo;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.layer.DeviceLayer;
import com.linbit.linstor.layer.ReadOnlyOpener;
import com.linbit.linstor.layer.ReadOnlySnapshotHandle;
import com.linbit.linstor.layer.cache.CacheLayerSizeCalculator;
import com.linbit.linstor.layer.dmsetup.CacheFlushUtils;
import com.linbit.linstor.layer.dmsetup.DmSetupUtils;
import com.linbit.linstor.layer.dmsetup.DmSetupUtils.DmCacheData;
import com.linbit.linstor.layer.utils.LayerVlmSizeUtils;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.cache.CacheRscData;
import com.linbit.linstor.storage.data.adapter.cache.CacheVlmData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.utils.Commands;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;

public class CacheLayer implements DeviceLayer
{
    private static final String FORMAT_DEV_PATH = "/dev/mapper/%s";

    private static final String DFLT_FEATURE = "writeback";
    private static final String DFLT_POLICY = "smq";
    private static final long DFLT_FLUSH_TIMEOUT_IN_MS = 3 * 60_000; // 3 minutes
    private static final long DFLT_DMSETUP_WAIT_TIMEOUT_IN_MS = 10_000;

    private final ErrorReporter errorReporter;
    private final ExtCmdFactory extCmdFactory;
    private final Provider<DeviceHandler> resourceProcessorProvider;

    private @Nullable Props localNodeProps;
    private StltConfigAccessor stltConfAccessor;

    @Inject
    public CacheLayer(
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
        errorReporter.logTrace("Cache: listing all 'cache' devices");
        Set<String> dmDeviceNames = DmSetupUtils.list(extCmdFactory.create(), "cache");

        for (AbsRscLayerObject<Resource> rscDataObj : rscObjListRef)
        {
            CacheRscData<Resource> rscData = (CacheRscData<Resource>) rscDataObj;
            for (CacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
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
                        "Cache: device not found. Will be created for identifier: %s",
                        identifier
                    );
                    vlmData.setDevicePath(null);
                }
                else
                {
                    errorReporter.logTrace("Cache: device exists: %s, nothing to do", devName);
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
            "linstor_cache_%s%s_%05d",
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
    public void suspendIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException, StorageException, ChildProcessTimeoutException, IOException
    {
        Collection<? extends VlmProviderObject<Resource>> vlmDataCol = rscDataRef.getVlmLayerObjects().values();
        for (VlmProviderObject<Resource> vlmData : vlmDataCol)
        {
            suspendIo(vlmData);
        }
    }

    /**
     * Suspending a dm-cache device is relatively easy. Forcing it to also flush the data to its origin (backing)
     * device is quite tricky.
     * The general procedure looks as follows:
     * <ul>
     *  <li><code>dmsetup reload $cache_dev --table ...</code> using <code>cleaner</code> policy. This should flush
     *      the content to the origin device eventually, but it might take about 20-30 seconds. This has nothing to do
     *      with disk-speed, but with a cache-internal threshold when cached data is flushed to the origin disk. Since
     *      we do not want to wait for that long, we will also need to play around with the
     *      <code>migration_threshold</code> to speed things up.</li>
     *  <li><code>dmsetup resume $cache_dev</code>. This is necessary for the just set <code>cleaner</code> policy to
     *      get applied/activated</li>
     *  <li><code>dmsetup message $cache_dev 0 migration_threshold $nr_of_sectors</code> to skip the possible delay
     *      mentioned above, so the cached data is flushed asap to the origin</li>
     *  <li>Wait until <code>dmsetup status $cache_dev</code> shows 0 dirty blocks. We want to avoid a busy loop which
     *      would rapid fire <code>dmsetup status</code> commands. Instead we hope for
     *      <code>dmsetup wait $cache_dev $last_known_event_nr</code> to wake us up in dirty blocks got migrated to
     *      the origin device.</li>
     *  <li><code>dmsetup suspend $cache_dev</code> to finally suspend the device as requested.</li>
     * </ul>
     *
     * This method will block until all dirty blocks are written to the origin (backing) device.
     */
    private void suspendIo(VlmProviderObject<Resource> vlmData)
        throws StorageException, ExtCmdFailedException, ChildProcessTimeoutException, IOException
    {
        CacheVlmData<Resource> cacheVlmData = (CacheVlmData<Resource>) vlmData;
        long endSector = Commands.getDeviceSizeInSectors(extCmdFactory.create(), cacheVlmData.getDataDevice());
        @Nullable String cacheDevIdentifier = cacheVlmData.getIdentifier();
        if (cacheDevIdentifier == null)
        {
            throw new StorageException(
                "Cache device has unexpectedly no identifier. " + cacheVlmData.getDevicePath() + ", " + cacheVlmData
                    .getDataDevice()
            );
        }
        // only a "resume" activates the new policy (CLEANER)
        DmSetupUtils.reloadAndResume(
            extCmdFactory,
            getDmCacheData(cacheVlmData, OverridePolicy.CLEANER, null)
        );
        DmSetupUtils.message(
            extCmdFactory,
            cacheDevIdentifier,
            0L,
            new String[]
            {
                "migration_threshold", Long.toString(endSector)
            }
        );

        long start = System.currentTimeMillis();
        long now = start;
        long dirtyCacheBlocks = 1;
        long flushTimeout = getFlushTimeout(cacheVlmData);
        while (dirtyCacheBlocks > 0 && now - start < flushTimeout)
        {
            long lastEventNr = DmSetupUtils.getLastEventNr(extCmdFactory, cacheVlmData);
            dirtyCacheBlocks = DmSetupUtils.getDirtyCacheBlocks(extCmdFactory, cacheDevIdentifier);
            if (dirtyCacheBlocks > 0)
            {
                ExtCmd extCmd = extCmdFactory.create();
                extCmd.setTimeout(TimeoutType.WAIT, DFLT_DMSETUP_WAIT_TIMEOUT_IN_MS);
                try
                {
                    DmSetupUtils.wait(extCmd, cacheDevIdentifier, lastEventNr);
                }
                catch (ChildProcessTimeoutException ignored)
                {
                }
            }

            now = System.currentTimeMillis();
        }

        if (dirtyCacheBlocks > 0)
        {
            throw new StorageException(
                "Cache device " + cacheDevIdentifier + " did not flush its data within " + flushTimeout + "ms"
            );
        }
        // now that the dirty blocks are flushed, we can finally suspend for real.
        // we cannot suspend earlier since a suspended cache device also suspends its flush-procedure, so dirty blocks
        // stay dirty while suspended.
        DmSetupUtils.suspendIo(errorReporter, extCmdFactory, cacheVlmData, true, null);
    }

    private long getFlushTimeout(CacheVlmData<Resource> cacheVlmDataRef)
    {
        long ret;
        @Nullable String val = getPrioProps(cacheVlmDataRef.getVolume()).getProp(
            ApiConsts.KEY_CACHE_FLUSH_TIMEOUT,
            ApiConsts.NAMESPC_CACHE
        );
        if (val == null)
        {
            ret = DFLT_FLUSH_TIMEOUT_IN_MS;
        }
        else
        {
            ret = Long.parseLong(val);
        }
        return ret;
    }

    private DmCacheData getDmCacheData(
        CacheVlmData<Resource> cacheVlmDataRef,
        OverridePolicy overridePolicyRef,
        @Nullable Long expectedSizeInKibRef
    )
        throws StorageException
    {
        try
        {
            // TODO: properly use dmsetupPolicyArgsMap
            // ResourceDefinition rscDfn = vlm.getResourceDefinition();
            // ResourceGroup rscGrp = rscDfn.getResourceGroup();
            // PriorityProps prioProps = new PriorityProps(
            // vlm.getProps(),
            // vlm.getVolumeDefinition().getProps(),
            // rscDfn.getProps(),
            // rscGrp.getVolumeGroupProps(vlmData.getVlmNr()),
            // rscGrp.getProps(),
            // localNodeProps,
            // stltConfAccessor.getReadonlyProps()
            // );
            // Map<String, String> dmsetupPolicyArgsMap = prioProps.renderRelativeMap(
            // ApiConsts.NAMESPC_CACHE_POLICY_ARGS
            // );
            AbsVolume<Resource> vlm = cacheVlmDataRef.getVolume();

            String dataDevice = Objects.requireNonNull(Objects.requireNonNull(cacheVlmDataRef.getDataDevice()));
            @Nullable String feature;
            String policy;
            switch (overridePolicyRef)
            {
                case DEFAULT -> {
                    feature = getFeature(vlm);
                    policy = getPolicy(vlm);
                }
                case CLEANER -> {
                    feature = null;
                    policy = "cleaner";
                }
                default -> throw new ImplementationError("unexpected overridePolicy:" + overridePolicyRef);
            }
            return new DmSetupUtils.DmCacheData(
                cacheVlmDataRef.getIdentifier(),
                0L,
                DmSetupUtils.getEndSector(extCmdFactory, dataDevice, expectedSizeInKibRef),
                dataDevice,
                Objects.requireNonNull(cacheVlmDataRef.getCacheDevice()),
                Objects.requireNonNull(cacheVlmDataRef.getMetaDevice()),
                getBlocksize(vlm),
                feature,
                policy,
                null
            );
        }
        catch (NullPointerException npe)
        {
            throw new StorageException(
                "Failed to create dmsetup table for cache device for volume:" +
                    cacheVlmDataRef.getRscLayerObject().getSuffixedResourceName() + "/" + cacheVlmDataRef.getVlmNr(),
                npe
            );
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    @Override
    public void resumeIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException, StorageException
    {
        for (VlmProviderObject<Resource> vlmData : rscDataRef.getVlmLayerObjects().values())
        {
            resumeIo(vlmData, null);
        }
    }

    private void resumeIo(VlmProviderObject<Resource> vlmData, @Nullable Long expectedSizeInKibRef)
        throws StorageException
    {
        CacheVlmData<Resource> cacheVlmData = (CacheVlmData<Resource>) vlmData;
        DmSetupUtils.reloadAndResume(
            extCmdFactory,
            getDmCacheData(cacheVlmData, OverridePolicy.DEFAULT, expectedSizeInKibRef)
        );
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
        CacheRscData<Resource> rscData = (CacheRscData<Resource>) rscLayerDataRef;
        StateFlags<Flags> rscFlags = rscData.getAbsResource().getStateFlags();
        boolean shouldRscExist = rscFlags.isUnset(
            Resource.Flags.DELETE,
            Resource.Flags.INACTIVE,
            Resource.Flags.DISK_REMOVING
        );
        for (CacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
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
                        "Cache: removing %s (%s)",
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
                        "Cache: noop when removing %s (%s), as it does not exist",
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
                    try
                    {
                        // sets the cache device into CLEANER policy, suspends the device and waits until all dirty
                        // blocks are flushed.
                        suspendIo(vlmData);
                        // resume with the new (shrunken) size.
                        resumeIo(vlmData, vlmData.getExpectedSize());
                    }
                    catch (ExtCmdFailedException | ChildProcessTimeoutException | IOException exc)
                    {
                        throw new StorageException(
                            "Exception while flushing or resuming cache device pre-shrink. Volume: " +
                                vlmData.getIdentifier(),
                            exc
                        );
                    }
                }
            }
        }

        resourceProcessorProvider.get().processResource(
            rscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA),
            apiCallRcRef
        );
        AbsRscLayerObject<Resource> cacheRscChild = rscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_CACHE_CACHE);
        AbsRscLayerObject<Resource> metaRscChild = rscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_CACHE_META);
        if (cacheRscChild == null || metaRscChild == null)
        {
            // we might be an imaginary layer above an NVMe target which does not need a cache...
            errorReporter.logDebug("Cache: no devices provided to upper layer");
        }
        else
        {
            resourceProcessorProvider.get().processResource(
                cacheRscChild,
                apiCallRcRef
            );
            resourceProcessorProvider.get().processResource(
                metaRscChild,
                apiCallRcRef
            );
        }

        if (shouldRscExist)
        {
            for (CacheVlmData<Resource> vlmData : rscData.getVlmLayerObjects().values())
            {
                Volume vlm = (Volume) vlmData.getVolume();
                boolean shouldVlmExist = vlm.getFlags().isUnset(
                    Volume.Flags.DELETE,
                    Volume.Flags.CLONING
                ) && vlm.getVolumeDefinition().getFlags().isUnset(
                    VolumeDefinition.Flags.DELETE
                );
                if (shouldVlmExist)
                {
                    if (vlmData.exists())
                    {
                        StateFlags<Volume.Flags> vlmFlags = ((Volume) vlmData.getVolume()).getFlags();
                        if (vlmFlags.isSet(Volume.Flags.RESIZE))
                        {
                            LayerVlmSizeUtils.updateUsableSizeAndSizeState(extCmdFactory, vlmData);
                            // even if we just shrunk, expected size should be the same as usableSize (due to the
                            // shrinking) however, for the case we miscalculated something, we always try to grow.
                            // growing is idempotent so if we are already at 100% of the device, the command should
                            // be a noop
                            DmSetupUtils.reloadAndResume(
                                extCmdFactory,
                                getDmCacheData(vlmData, OverridePolicy.DEFAULT, null)
                            );
                        }
                    }
                    else
                    {
                        DmSetupUtils.create(extCmdFactory, getDmCacheData(vlmData, OverridePolicy.DEFAULT, null));

                        vlmData.setDevicePath(String.format(FORMAT_DEV_PATH, vlmData.getIdentifier()));
                        vlmData.setExists(true);
                        errorReporter.logDebug("Cache: device (%s) created", vlmData.getDevicePath());
                    }
                }
            }
        }
    }

    /**
     * A sub-root dm-cache is flushed to its origin and suspended directly around the storage snapshot below it, see
     * {@link CacheFlushUtils}.
     */
    @Override
    public boolean processSnapshot(AbsRscLayerObject<Snapshot> snapLayerDataRef, ApiCallRcImpl apiCallRcRef)
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        boolean processedChildren = false;
        @Nullable AbsRscLayerObject<Resource> rscDataToFlush = CacheFlushUtils.getRscDataToFlushForSnapshot(
            snapLayerDataRef
        );
        if (rscDataToFlush != null)
        {
            runWithFlushedCache(
                rscDataToFlush,
                () -> {
                    for (AbsRscLayerObject<Snapshot> child : snapLayerDataRef.getChildren())
                    {
                        resourceProcessorProvider.get().processSnapshot(child, apiCallRcRef);
                    }
                }
            );
            processedChildren = true;
        }
        return processedChildren;
    }

    /**
     * Flushes the dm-cache devices of the given sub-root layer data to their origin and suspends them (see
     * {@link #suspendIo}), runs the given processing, which takes the storage snapshot below, and afterwards restores
     * the cache policy and resumes the devices. The restore also runs if the flush or the processing failed, so that
     * the cache is not left suspended or in the cleaner policy.
     */
    private void runWithFlushedCache(
        AbsRscLayerObject<Resource> rscDataRef,
        CacheFlushUtils.ChildProcessing processingRef
    )
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        boolean success = false;
        try
        {
            errorReporter.logDebug(
                "Cache: flushing and suspending %s before taking a snapshot",
                rscDataRef.getSuffixedResourceName()
            );
            suspendIo(rscDataRef, false);
            processingRef.process();
            success = true;
        }
        catch (ExtCmdFailedException | ChildProcessTimeoutException | IOException exc)
        {
            throw new StorageException(
                "Failed to flush cache of resource " + rscDataRef.getSuffixedResourceName() +
                    " before taking a snapshot",
                exc
            );
        }
        finally
        {
            resumeAfterFlush(rscDataRef, success);
        }
    }

    /**
     * Restores the cache policy and resumes the dm-cache devices after {@link #runWithFlushedCache}. A failure is only
     * thrown if nothing failed before, otherwise it is reported and the original exception is kept.
     */
    private void resumeAfterFlush(AbsRscLayerObject<Resource> rscDataRef, boolean throwOnFailureRef)
        throws StorageException
    {
        try
        {
            resumeIo(rscDataRef, false);
        }
        catch (ExtCmdFailedException | StorageException exc)
        {
            StorageException resumeExc = new StorageException(
                "Failed to resume cache of resource " + rscDataRef.getSuffixedResourceName() +
                    " after taking a snapshot",
                exc
            );
            if (throwOnFailureRef)
            {
                throw resumeExc;
            }
            errorReporter.reportError(resumeExc);
        }
    }

    /**
     * The storage snapshot of the data child holds the plain data: the dm-cache is flushed to its origin before a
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
                layerDataRef.getChildBySuffix(RscLayerSuffixes.SUFFIX_CACHE_CACHE);
            AbsRscLayerObject<Resource> metaRscChild =
                layerDataRef.getChildBySuffix(RscLayerSuffixes.SUFFIX_CACHE_META);

            if (cacheRscChild == null && metaRscChild == null)
            {
                // we are above an nvme-target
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

    private long getBlocksize(AbsVolume<Resource> vlmRef) throws InvalidKeyException
    {
        @Nullable String propValue = getCacheProp(vlmRef, ApiConsts.KEY_CACHE_BLOCK_SIZE);
        long ret;
        if (propValue == null)
        {
            ret = CacheLayerSizeCalculator.DFLT_BLOCK_SIZE_IN_BYTES;
        }
        else
        {
            ret = Long.parseLong(propValue);
        }
        return ret;
    }

    private String getFeature(AbsVolume<Resource> vlmRef) throws InvalidKeyException
    {
        return getCacheProp(vlmRef, ApiConsts.KEY_CACHE_OPERATING_MODE, DFLT_FEATURE);
    }

    private String getPolicy(AbsVolume<Resource> vlmRef) throws InvalidKeyException
    {
        return getCacheProp(vlmRef, ApiConsts.KEY_CACHE_POLICY, DFLT_POLICY);
    }

    private @Nullable String getCacheProp(AbsVolume<Resource> vlmRef, String key)
        throws InvalidKeyException
    {
        @Nullable String value = getPrioProps(vlmRef).getProp(key, ApiConsts.NAMESPC_CACHE);
        return value == null ? null : value.trim();
    }

    private String getCacheProp(AbsVolume<Resource> vlmRef, String key, String dfltValue)
        throws InvalidKeyException
    {
        return getPrioProps(vlmRef).getProp(
            key,
            ApiConsts.NAMESPC_CACHE,
            dfltValue
        ).trim();
    }

    private PriorityProps getPrioProps(AbsVolume<Resource> vlmRef)
    {
        VolumeDefinition vlmDfn = vlmRef.getVolumeDefinition();
        ResourceDefinition rscDfn = vlmRef.getResourceDefinition();
        ResourceGroup rscGrp = rscDfn.getResourceGroup();
        Resource rsc = vlmRef.getAbsResource();
        return new PriorityProps(
            vlmDfn.getProps(),
            rscGrp.getVolumeGroupProps(vlmDfn.getVolumeNumber()),
            rsc.getProps(),
            rscDfn.getProps(),
            rscGrp.getProps(),
            localNodeProps,
            stltConfAccessor.getReadonlyProps()
        );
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
        return DeviceLayerKind.CACHE;
    }

    private enum OverridePolicy
    {
        DEFAULT,
        CLEANER
    }
}
