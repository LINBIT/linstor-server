package com.linbit.linstor.core.apicallhandler.controller.internal;

import com.linbit.ImplementationError;
import com.linbit.InvalidNameException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.interfaces.RscLayerDataApi;
import com.linbit.linstor.api.interfaces.VlmLayerDataApi;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.apicallhandler.CtrlRscLayerDataMerger;
import com.linbit.linstor.core.apicallhandler.CtrlSnapLayerDataMerger;
import com.linbit.linstor.core.apicallhandler.controller.CtrlApiDataLoader;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscDfnApiCallHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlTransactionHelper;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.ebs.EbsStatusManagerService;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.AbsResource;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.SnapshotVolume;
import com.linbit.linstor.core.objects.SnapshotVolumeDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.repository.NodeRepository;
import com.linbit.linstor.core.repository.ResourceDefinitionRepository;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.layer.storage.ebs.EbsUtils;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.provider.utils.ProviderUtils;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.tasks.RetryResourcesTask;
import com.linbit.linstor.utils.layer.LayerRscUtils;
import com.linbit.locks.LockGuard;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.time.Instant;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

public class RscInternalCallHandler
{
    private final ErrorReporter errorReporter;
    private final CtrlTransactionHelper ctrlTransactionHelper;
    private final CtrlStltSerializer ctrlStltSerializer;
    private final Provider<Peer> peer;
    private final CtrlApiDataLoader apiDataLoader;

    private final NodeRepository nodeRepository;
    private final ResourceDefinitionRepository resourceDefinitionRepository;
    private final LockGuardFactory lockGuardFactory;

    private final CtrlRscLayerDataMerger layerRscDataMerger;
    private final CtrlSnapLayerDataMerger layerSnapDataMerger;
    private final RetryResourcesTask retryResourceTask;
    private final CtrlSatelliteUpdater stltUpdater;
    private final EbsStatusManagerService ebsStatusMgr;
    private final Provider<CtrlRscDfnApiCallHelper> rscDfnApiCallHelperProvider;

    @Inject
    public RscInternalCallHandler(
        ErrorReporter errorReporterRef,
        CtrlTransactionHelper ctrlTransactionHelperRef,
        NodeRepository nodeRepositoryRef,
        ResourceDefinitionRepository resourceDefinitionRepositoryRef,
        CtrlStltSerializer ctrlStltSerializerRef,
        Provider<Peer> peerRef,
        LockGuardFactory lockGuardFactoryRef,
        CtrlRscLayerDataMerger layerRscDataMergerRef,
        CtrlSnapLayerDataMerger layerSnapDataMergerRef,
        RetryResourcesTask retryResourceTaskRef,
        CtrlApiDataLoader ctrlApiDataLoader,
        CtrlSatelliteUpdater stltUpdaterRef,
        EbsStatusManagerService ebsStatusMgrRef,
        Provider<CtrlRscDfnApiCallHelper> rscDfnApiCallHelperProviderRef
    )
    {
        errorReporter = errorReporterRef;
        ctrlTransactionHelper = ctrlTransactionHelperRef;
        nodeRepository = nodeRepositoryRef;
        resourceDefinitionRepository = resourceDefinitionRepositoryRef;
        ctrlStltSerializer = ctrlStltSerializerRef;
        peer = peerRef;
        lockGuardFactory = lockGuardFactoryRef;
        layerRscDataMerger = layerRscDataMergerRef;
        layerSnapDataMerger = layerSnapDataMergerRef;
        retryResourceTask = retryResourceTaskRef;
        apiDataLoader = ctrlApiDataLoader;
        stltUpdater = stltUpdaterRef;
        ebsStatusMgr = ebsStatusMgrRef;
        rscDfnApiCallHelperProvider = rscDfnApiCallHelperProviderRef;
    }

    public void handleResourceRequest(
        String nodeNameStr,
        String rscNameStr
    )
    {
        boolean closePeer = false;
        try (
            LockGuard lg = lockGuardFactory.create()
                .read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP, LockObj.STOR_POOL_DFN_MAP)
                .postLinstorLocks(peer.get().getSerializerLock().readLock())
                .build()
        )
        {
            NodeName nodeName = new NodeName(nodeNameStr);

            Node node = nodeRepository.get(nodeName); // TODO use CtrlApiLoader.loadNode

            if (node != null)
            {
                ResourceName rscName = new ResourceName(rscNameStr);
                Resource rsc = !node.isDeleted() ? node.getResource(rscName) : null;

                long fullSyncTimestamp = peer.get().getFullSyncId();
                long updateId = peer.get().getNextSerializerId();
                // TODO: check if the localResource has the same uuid as rscUuid
                if (rsc != null && !rsc.isDeleted())
                {
                    peer.get().sendMessage(
                        ctrlStltSerializer
                            .onewayBuilder(InternalApiConsts.API_APPLY_RSC)
                            .resource(rsc, fullSyncTimestamp, updateId)
                            .build()
                    );
                }
                else
                {
                    peer.get().sendMessage(
                        ctrlStltSerializer
                            .onewayBuilder(InternalApiConsts.API_APPLY_RSC_DELETED)
                            .deletedResource(rscNameStr, fullSyncTimestamp, updateId)
                            .build()
                    );
                }
            }
            else
            {
                // not an error: the node can be deleted while an update for one of its resources is on its way
                errorReporter.logWarning(
                    "Satellite requested resource '%s' on node '%s' but that node does not exist. " +
                        "Closing the connection.",
                    rscNameStr,
                    nodeNameStr
                );
                closePeer = true;
            }
        }
        catch (InvalidNameException invalidNameExc)
        {
            errorReporter.reportError(
                new ImplementationError(
                    "Satellite requested data for invalid name (node or rsc name).",
                    invalidNameExc
                )
            );
        }
        if (closePeer)
        {
            // must not be called with the RSC_DFN_MAP read lock held: closeConnection() runs
            // EventProcessor.connectionClosed() in this thread, which takes the RSC_DFN_MAP write lock. A read lock
            // cannot be upgraded, so the thread would wait for itself and block everyone else behind it.
            peer.get().closeConnection();
        }
    }

    public void updateVolume(
        String resourceName,
        RscLayerDataApi rscLayerDataPojoRef,
        Map<String, String> rscPropsRef,
        Map<Integer, Map<String, String>> vlmPropsRef,
        Map<String, Map<String, String>> snapPropsRef,
        Map<String, Map<Integer, Map<String, String>>> snapVlmPropsRef,
        Map<String, RscLayerDataApi> snapLayersRef
    )
    {
        try (
            LockGuard lg = lockGuardFactory.create()
                .read(LockObj.NODES_MAP)
                .write(LockObj.RSC_DFN_MAP, LockObj.STOR_POOL_DFN_MAP)
                .build()
        )
        {
            /*
             * be careful setting this to true - otherwise we could run into infinite loop between
             * ctrl -> rsc changed -> stlt
             * ...
             * ctrl <- rsc applied <- stlt
             * ctrl -> rsc changed -> stlt
             *
             */
            boolean updateSatellite = false;

            NodeName nodeName = peer.get().getNode().getName();
            ResourceDefinition rscDfn = resourceDefinitionRepository.get(new ResourceName(resourceName));
            Resource rsc = rscDfn.getResource(nodeName);

            if (rsc.getCreateTimestamp().isPresent() &&
                rsc.getCreateTimestamp().get().toEpochMilli() == AbsResource.CREATE_DATE_INIT_VALUE)
            {
                rsc.setCreateTimestamp(Instant.now());
            }

            // Capture per-volume discGran of the layer below DRBD before the merge so we can later
            // tell whether this satellite report actually changed something the auto-rs-discard-
            // granularity calculation cares about. Without this gate we'd recompute (and frequently
            // flap) the rs-discard-granularity property on every NotifyRscApplied, sending extra
            // ChangedRsc messages that race with operations like clone_DD.
            Map<Integer, Long> discGranBefore = collectDrbdChildDiscGrans(rsc);

            layerRscDataMerger.mergeLayerData(rsc, rscLayerDataPojoRef, false);
            mergeStltProps(rscPropsRef, rsc.getProps());

            // also merge snap and snapVlm props
            for (SnapshotDefinition snapDfn : rscDfn.getSnapshotDfns())
            {
                Snapshot snapshot = snapDfn.getSnapshot(nodeName);
                if (snapshot != null)
                {
                    // no need to merge snap.rsc.props. satellite should only have modified snap.props.
                    mergeStltProps(snapPropsRef.get(snapDfn.getName().value), snapshot.getSnapProps());

                    RscLayerDataApi snapLayerDataPojo = snapLayersRef.get(snapDfn.getName().value);
                    if (snapLayerDataPojo != null)
                    {
                        layerSnapDataMerger.mergeLayerData(snapshot, snapLayerDataPojo, false);
                    }

                    Map<Integer, Map<String, String>> allSnapVlmProps = snapVlmPropsRef.get(snapDfn.getName().value);
                    if (allSnapVlmProps != null)
                    {
                        for (SnapshotVolumeDefinition snapVlmDfn : snapDfn.getAllSnapshotVolumeDefinitions())
                        {
                            VolumeNumber snapVlmNr = snapVlmDfn.getVolumeNumber();
                            SnapshotVolume snapVlm = snapshot.getVolume(snapVlmNr);
                            Map<String, String> snapVlmPropPojo = allSnapVlmProps.get(snapVlmNr.value);
                            if (snapVlm != null && snapVlmPropPojo != null)
                            {

                                Props snapVlmProps = snapVlm.getSnapVlmProps();

                                // check has to be done before merging, but adding has to be done after merge is
                                // complete
                                boolean addToEbsStatusMgr = EbsUtils.isEbs(snapshot) &&
                                    EbsUtils.getEbsSnapId(snapVlmProps, RscLayerSuffixes.SUFFIX_DATA) == null &&
                                    EbsUtils.getEbsSnapId(snapVlmPropPojo, RscLayerSuffixes.SUFFIX_DATA) != null;
                                mergeStltProps(snapVlmPropPojo, snapVlmProps);
                                if (addToEbsStatusMgr)
                                {
                                    // pojo has prop which is not (yet) stored / merged.
                                    // -> register this snapshot
                                    ebsStatusMgr.addIfEbs(snapshot);
                                }
                            }
                        }
                    }
                }
            }

            Set<AbsRscLayerObject<Resource>> storageResources = LayerRscUtils.getRscDataByLayer(
                rsc.getLayerData(),
                DeviceLayerKind.STORAGE
            );

            Iterator<Volume> iterateVolumes = rsc.iterateVolumes();
            while (iterateVolumes.hasNext())
            {
                Volume vlm = iterateVolumes.next();
                VolumeNumber vlmNr = vlm.getVolumeDefinition().getVolumeNumber();

                VlmLayerDataApi vlmLayerDataPojo = rscLayerDataPojoRef.getVolumeMap().get(vlmNr.value);

                Map<String, String> vlmPropPojo = vlmPropsRef.get(vlmNr.value);
                Props vlmProps = vlm.getProps();

                // check before merge before add
                boolean addVlmToEbsStatusMgr = EbsUtils.isEbs(rsc) &&
                    !EbsUtils.hasAnyEbsProp(vlmProps) &&
                    EbsUtils.hasAnyEbsProp(vlmPropPojo);
                mergeStltProps(vlmPropPojo, vlmProps);
                if (addVlmToEbsStatusMgr)
                {
                    // pojo has prop which is not (yet) stored / merged.
                    // -> register this resource
                    ebsStatusMgr.addIfEbs(rsc);
                }

                if (vlmLayerDataPojo != null)
                {
                    vlm.setDevicePath(vlmLayerDataPojo.getDevicePath());
                    vlm.setUsableSize(vlmLayerDataPojo.getUsableSize());
                    vlm.setAllocatedSize(ProviderUtils.getAllocatedSize(vlm));
                    vlm.clearReports();

                    for (AbsRscLayerObject<Resource> storageRsc : storageResources)
                    {
                        VlmProviderObject<Resource> vlmProviderObject = storageRsc.getVlmProviderObject(vlmNr);
                        if (vlmProviderObject != null)
                        {
                            StorPool storPool = vlmProviderObject.getStorPool();

                            storPool.getFreeSpaceTracker().vlmCreationFinished(
                                vlmProviderObject,
                                null,
                                null
                                );
                        }
                    }
                }
                else
                {
                    errorReporter.logWarning(
                        String.format(
                            "Tried to update a volume with missing layer data. Node: %s, Resource: %s, VolumeNr: %d",
                            nodeName.displayValue,
                            rscDfn.getName().displayValue,
                            vlm.getVolumeDefinition().getVolumeNumber().value
                        )
                    );
                }
            }

            StateFlags<Flags> rscFlags = rsc.getStateFlags();

            if (rscFlags.isSet(Resource.Flags.RESTORE_FROM_SNAPSHOT))
            {
                rscFlags.disableFlags(Resource.Flags.RESTORE_FROM_SNAPSHOT);
                updateSatellite = true;
            }

            // Only run the auto-rs-discard-granularity recompute if this satellite's report
            // actually changed the discGran of the layer below DRBD. Recomputing on every report
            // causes the rs-discard-granularity property to flap between set and removed (because
            // chooseRsDiscardGran returns null whenever any peer is transiently UNINITIALIZED),
            // which sends extra ChangedRsc messages that race with operations like clone_DD.
            Map<Integer, Long> discGranAfter = collectDrbdChildDiscGrans(rsc);
            if (!discGranBefore.equals(discGranAfter) &&
                rscDfnApiCallHelperProvider.get().updateDrbdProps(rscDfn))
            {
                updateSatellite = true;
            }

            retryResourceTask.remove(rsc);
            ctrlTransactionHelper.commit();

            // only update satellite after transaction was successfully committed
            if (updateSatellite)
            {
                stltUpdater.updateSatellites(rsc);
            }
        }
        catch (InvalidNameException | DatabaseException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    public void handleResourceFailed(String nodeName, String rscName, Map<String, RscLayerDataApi> snapLayersRef)
    {
        try (
            LockGuard lg = lockGuardFactory.create()
                .read(LockObj.NODES_MAP)
                .write(LockObj.RSC_DFN_MAP, LockObj.STOR_POOL_DFN_MAP)
                .build()
        )
        {
            Resource rsc = apiDataLoader.loadRsc(
                nodeName,
                rscName
            );
            for (SnapshotDefinition snapDfn : rsc.getResourceDefinition().getSnapshotDfns())
            {
                Snapshot snapshot = snapDfn.getSnapshot(new NodeName(nodeName));
                if (snapshot != null)
                {
                    RscLayerDataApi snapLayerDataPojo = snapLayersRef.get(snapDfn.getName().value);
                    if (snapLayerDataPojo != null)
                    {
                        layerSnapDataMerger.mergeLayerData(snapshot, snapLayerDataPojo, false);
                    }
                }
            }
            retryResourceTask.add(rsc, null);
        }
        catch (InvalidNameException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    /**
     * Collects the discGran of every volume of the layer immediately below DRBD (the SUFFIX_DATA
     * child). This is exactly the value that {@code CtrlRscDfnApiCallHelper.updateRsDiscardGranProp}
     * consults, so comparing pre- and post-merge maps tells us whether the satellite's report
     * could possibly change the auto-rs-discard-granularity outcome.
     */
    private Map<Integer, Long> collectDrbdChildDiscGrans(Resource rsc)
    {
        Map<Integer, Long> result = new HashMap<>();
        Set<AbsRscLayerObject<Resource>> drbdRscDataSet = LayerRscUtils.getRscDataByLayer(
            rsc.getLayerData(),
            DeviceLayerKind.DRBD
        );
        for (AbsRscLayerObject<Resource> drbdRscData : drbdRscDataSet)
        {
            @Nullable AbsRscLayerObject<Resource> childRscData = drbdRscData.getChildBySuffix(
                RscLayerSuffixes.SUFFIX_DATA
            );
            if (childRscData != null)
            {
                for (VlmProviderObject<Resource> vlmData : childRscData.getVlmLayerObjects().values())
                {
                    result.put(vlmData.getVlmNr().value, vlmData.getDiscGran());
                }
            }
        }
        return result;
    }

    private void mergeStltProps(@Nullable Map<String, String> srcPropsMap, Props targetProps)
    {
        if (srcPropsMap != null)
        {
            /*
             * only merge properties from the "Satellite" namespace.
             * other properties might have been added or deleted in the meantime, but the satellite
             * did not get the update yet so those properties would be undone / restored now.
             */
            @Nullable Props stltNs = targetProps.getNamespace(ApiConsts.NAMESPC_STLT);
            if (stltNs != null)
            {
                stltNs.keySet().retainAll(srcPropsMap.keySet());
            }
            try
            {
                for (Entry<String, String> entry : srcPropsMap.entrySet())
                {
                    String key = entry.getKey();
                    if (key.startsWith(ApiConsts.NAMESPC_STLT))
                    {
                        targetProps.setProp(key, entry.getValue());
                    }
                }
            }
            catch (InvalidKeyException | InvalidValueException exc)
            {
                throw new ImplementationError(exc);
            }
            catch (DatabaseException exc)
            {
                throw new ApiDatabaseException(exc);
            }
        }
    }
}
