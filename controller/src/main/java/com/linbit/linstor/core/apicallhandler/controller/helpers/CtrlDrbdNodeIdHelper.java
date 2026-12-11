package com.linbit.linstor.core.apicallhandler.controller.helpers;

import com.linbit.ExhaustedPoolException;
import com.linbit.ImplementationError;
import com.linbit.ValueOutOfRangeException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.NodeIdAlloc;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.core.apicallhandler.controller.CtrlApiDataLoader;
import com.linbit.linstor.core.apicallhandler.controller.CtrlTransactionHelper;
import com.linbit.linstor.core.apicallhandler.controller.internal.CtrlSatelliteUpdateCaller;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.apicallhandler.response.CtrlResponseUtils;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscDfnData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.utils.layer.LayerRscUtils;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.locks.LockGuardFactory.LockType;

import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import reactor.core.publisher.Flux;

/**
 * Selects DRBD node-ids and keeps the node-id of a deleted DRBD resource away from new resources until all
 * remaining diskful peers have forgotten it.
 * <p>A peer that still has a peer slot (bitmap) for a node-id would hand that old bitmap to a new resource with the
 * same node-id. DRBD could then skip parts of the initial sync, which corrupts data.</p>
 * <p>Which node-ids are waiting is stored in the resource-definition properties, one key per node-id in
 * {@link InternalApiConsts#NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET}. The properties take part in the transaction
 * of the caller and survive a controller restart. Satellites run their "forget unknown peers" check while the
 * namespace exists and report the result ({@link #forgetPeersResult(String, Collection, Collection)}).</p>
 * <p>Which satellites already reported a node-id as free is only kept in memory. DRBD peers exchange their peer slots
 * when they connect, so a node can get a forgotten slot back from a peer that still has it. Therefore a single
 * "I had to forget this node-id" report discards all "free" reports for that node-id, and all satellites check
 * again. The node-id is released when all diskful DRBD resources reported it as free after the last such
 * report.</p>
 */
@Singleton
public class CtrlDrbdNodeIdHelper
{
    private static final String PROP_VALUE = "pending";

    private final ErrorReporter errorReporter;
    private final ScopeRunner scopeRunner;
    private final LockGuardFactory lockGuardFactory;
    private final CtrlSatelliteUpdateCaller stltUpdateCaller;
    private final CtrlApiDataLoader dataLoader;
    private final CtrlTransactionHelper ctrlTransactionHelper;
    private final Provider<Peer> peerProvider;

    /**
     * The nodes that reported a waiting node-id as free. A node that is missing here has not confirmed yet. That is
     * also the state of all nodes after a controller restart.
     */
    private final Map<ResourceName, Map<Integer, Set<NodeName>>> cleanNodes;

    @Inject
    public CtrlDrbdNodeIdHelper(
        ErrorReporter errorReporterRef,
        ScopeRunner scopeRunnerRef,
        LockGuardFactory lockGuardFactoryRef,
        CtrlSatelliteUpdateCaller stltUpdateCallerRef,
        CtrlApiDataLoader dataLoaderRef,
        CtrlTransactionHelper ctrlTransactionHelperRef,
        Provider<Peer> peerProviderRef
    )
    {
        errorReporter = errorReporterRef;
        scopeRunner = scopeRunnerRef;
        lockGuardFactory = lockGuardFactoryRef;
        stltUpdateCaller = stltUpdateCallerRef;
        dataLoader = dataLoaderRef;
        ctrlTransactionHelper = ctrlTransactionHelperRef;
        peerProvider = peerProviderRef;
        cleanNodes = new HashMap<>();
    }

    /**
     * Returns the node-id for a new DRBD resource.
     *
     * @param preferredNodeIdRef Used as is if not null. The caller may pass a node-id that is in use (resources
     *     sharing a storage pool also share the node-id). A node-id that is waiting to be forgotten is refused.
     */
    public NodeId getNodeId(
        @Nullable Integer preferredNodeIdRef,
        ResourceDefinition rscDfnRef,
        DrbdRscDfnData<Resource> drbdRscDfnDataRef
    )
        throws ExhaustedPoolException, ValueOutOfRangeException
    {
        NodeId nodeId;
        Set<Integer> nodeIdsToForget = getNodeIdsToForget(rscDfnRef);
        if (preferredNodeIdRef == null)
        {
            Set<Integer> occupiedIds = new TreeSet<>(nodeIdsToForget);
            for (DrbdRscData<Resource> drbdRscData : drbdRscDfnDataRef.getDrbdRscDataList())
            {
                occupiedIds.add(drbdRscData.getNodeId().value);
            }
            nodeId = NodeIdAlloc.getFreeNodeId(occupiedIds.stream().mapToInt(Integer::intValue).toArray());
        }
        else
        {
            if (nodeIdsToForget.contains(preferredNodeIdRef))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.FAIL_INVLD_NODE_ID,
                        String.format(
                            "DRBD node-id %d of resource definition '%s' cannot be used yet. It belonged to a " +
                                "deleted resource, and not all peers have forgotten it. Using it now could lead " +
                                "to data corruption. Waiting for node(s): %s",
                            preferredNodeIdRef,
                            rscDfnRef.getName().displayValue,
                            getPendingNodes(rscDfnRef, preferredNodeIdRef)
                        )
                    )
                );
            }
            nodeId = new NodeId(preferredNodeIdRef);
        }
        return nodeId;
    }

    /**
     * Must be called when a DRBD resource is marked for deletion or deleted without such a mark (node lost). The
     * node-id of the resource is not handed out again until the remaining peers have forgotten it.
     */
    public void trackNodeIdOfDeletedRsc(Resource rscRef)
    {
        @Nullable DrbdRscData<Resource> drbdRscData = getDrbdRscData(rscRef);
        if (drbdRscData != null)
        {
            int nodeId = drbdRscData.getNodeId().value;
            ResourceDefinition rscDfn = rscRef.getResourceDefinition();
            // a resource that shares the storage pool and therefore the node-id keeps the peer slot in use
            if (!isNodeIdInUse(rscDfn, nodeId, rscRef, true) && !getNodesToWaitFor(rscDfn, nodeId).isEmpty())
            {
                setNodeIdToForget(rscDfn, nodeId);
            }
        }
    }

    /**
     * Must be called when the deletion mark of a DRBD resource is removed again.
     */
    public void untrackNodeIdOfUndeletedRsc(Resource rscRef)
    {
        @Nullable DrbdRscData<Resource> drbdRscData = getDrbdRscData(rscRef);
        if (drbdRscData != null)
        {
            ResourceDefinition rscDfn = rscRef.getResourceDefinition();
            removeNodeIdToForget(rscDfn, drbdRscData.getNodeId().value);
            synchronized (cleanNodes)
            {
                // the resource still has its old peer slots and can bring them back to its peers
                cleanNodes.remove(rscDfn.getName());
            }
        }
    }

    /**
     * Must be called after a resource of the given resource-definition was deleted or became diskless. Releases the
     * node-ids that were only waiting for that resource.
     */
    public void releaseForgottenNodeIds(ResourceDefinition rscDfnRef)
    {
        for (Integer nodeId : getNodeIdsToForget(rscDfnRef))
        {
            if (getPendingNodes(rscDfnRef, nodeId).isEmpty())
            {
                removeNodeIdToForget(rscDfnRef, nodeId);
            }
        }
    }

    /**
     * Handles the result of a "forget unknown peers" run of the satellite that is the current peer.
     *
     * @param forgottenNodeIdsRef node-ids the satellite ran 'forget-peer' for
     * @param occupiedNodeIdsRef node-ids the satellite should forget, but could not
     */
    public Flux<ApiCallRc> forgetPeersResult(
        String rscNameStrRef,
        Collection<Integer> forgottenNodeIdsRef,
        Collection<Integer> occupiedNodeIdsRef
    )
    {
        return scopeRunner.fluxInTransactionalScope(
            "Handle forget-peers result",
            lockGuardFactory.buildDeferred(LockType.WRITE, LockObj.RSC_DFN_MAP),
            () -> forgetPeersResultInTransaction(rscNameStrRef, forgottenNodeIdsRef, occupiedNodeIdsRef)
        );
    }

    private Flux<ApiCallRc> forgetPeersResultInTransaction(
        String rscNameStrRef,
        Collection<Integer> forgottenNodeIdsRef,
        Collection<Integer> occupiedNodeIdsRef
    )
    {
        Flux<ApiCallRc> flux = Flux.empty();
        NodeName nodeName = peerProvider.get().getNode().getName();
        // the resource-definition can be gone by the time the satellite reports
        @Nullable ResourceDefinition rscDfn = dataLoader.loadRscDfnOrNull(rscNameStrRef);
        if (rscDfn != null)
        {
            boolean satellitesNeedToCheckAgain = false;

            Set<Integer> reportedNodeIds = new TreeSet<>(forgottenNodeIdsRef);
            reportedNodeIds.addAll(occupiedNodeIdsRef);
            Set<Integer> nodeIdsToForget = getNodeIdsToForget(rscDfn);
            for (Integer nodeId : reportedNodeIds)
            {
                // a stale peer slot the controller did not know about, for example after a controller restore
                if (!nodeIdsToForget.contains(nodeId) && !isNodeIdInUse(rscDfn, nodeId, null, false))
                {
                    setNodeIdToForget(rscDfn, nodeId);
                    nodeIdsToForget.add(nodeId);
                    satellitesNeedToCheckAgain = true;
                }
            }

            synchronized (cleanNodes)
            {
                Map<Integer, Set<NodeName>> cleanNodesById = cleanNodes.computeIfAbsent(
                    rscDfn.getName(),
                    ignored -> new HashMap<>()
                );
                for (Integer nodeId : nodeIdsToForget)
                {
                    Set<NodeName> cleanNodesOfId = cleanNodesById.computeIfAbsent(nodeId, ignored -> new HashSet<>());
                    if (forgottenNodeIdsRef.contains(nodeId))
                    {
                        // the peers could have learned the peer slot (again) from this satellite in the meantime
                        cleanNodesOfId.clear();
                        satellitesNeedToCheckAgain = true;
                    }
                    else if (occupiedNodeIdsRef.contains(nodeId))
                    {
                        // the satellite will not make progress by checking again
                        cleanNodesOfId.remove(nodeName);
                    }
                    else
                    {
                        cleanNodesOfId.add(nodeName);
                    }
                }
            }
            releaseForgottenNodeIds(rscDfn);
            ctrlTransactionHelper.commit();

            if (satellitesNeedToCheckAgain)
            {
                ResourceName rscName = rscDfn.getName();
                // a resource that is being deleted cannot check, and its node can be gone before it would answer
                flux = stltUpdateCaller.updateSatellitesOfResources(
                    getRscsToWaitFor(rscDfn, null, false),
                    CtrlSatelliteUpdateCaller.notConnectedWarn()
                )
                    .transform(
                        updateResponses -> CtrlResponseUtils.combineResponses(
                            errorReporter,
                            updateResponses,
                            rscName,
                            "Requested check for DRBD node-ids to forget of resource {1} on {0}"
                        )
                    )
                    // a satellite that is offline checks when it reconnects
                    .onErrorResume(CtrlResponseUtils.DelayedApiRcException.class, ignored -> Flux.empty());
            }
        }
        return flux;
    }

    private Set<Integer> getNodeIdsToForget(ResourceDefinition rscDfnRef)
    {
        Set<Integer> ret = new TreeSet<>();
        @Nullable Props nodeIdsToForgetNs = rscDfnRef.getProps()
            .getNamespace(InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET);
        if (nodeIdsToForgetNs != null)
        {
            for (String key : nodeIdsToForgetNs.keySet())
            {
                String nodeIdStr = key.substring(key.lastIndexOf(Props.PATH_SEPARATOR) + 1);
                try
                {
                    ret.add(Integer.parseInt(nodeIdStr));
                }
                catch (NumberFormatException exc)
                {
                    errorReporter.logWarning(
                        "Ignoring property '%s' of resource definition '%s': '%s' is not a node-id",
                        key,
                        rscDfnRef.getName().displayValue,
                        nodeIdStr
                    );
                }
            }
        }
        return ret;
    }

    private void setNodeIdToForget(ResourceDefinition rscDfnRef, int nodeIdRef)
    {
        try
        {
            rscDfnRef.getProps()
                .setProp(
                    String.valueOf(nodeIdRef),
                    PROP_VALUE,
                    InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET
                );
        }
        catch (InvalidKeyException | InvalidValueException exc)
        {
            throw new ImplementationError(exc);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
        forgetCleanNodes(rscDfnRef, nodeIdRef);
    }

    private void removeNodeIdToForget(ResourceDefinition rscDfnRef, int nodeIdRef)
    {
        try
        {
            rscDfnRef.getProps()
                .removeProp(
                    String.valueOf(nodeIdRef),
                    InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET
                );
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
        forgetCleanNodes(rscDfnRef, nodeIdRef);
    }

    /**
     * Dropping "free" reports is always safe, also if the transaction of the caller is rolled back afterwards. The
     * satellites then report again.
     */
    private void forgetCleanNodes(ResourceDefinition rscDfnRef, int nodeIdRef)
    {
        synchronized (cleanNodes)
        {
            @Nullable Map<Integer, Set<NodeName>> cleanNodesById = cleanNodes.get(rscDfnRef.getName());
            if (cleanNodesById != null)
            {
                cleanNodesById.remove(nodeIdRef);
                if (cleanNodesById.isEmpty())
                {
                    cleanNodes.remove(rscDfnRef.getName());
                }
            }
        }
    }

    /**
     * @return the nodes that have to report the given node-id as free before it can be used again
     */
    private Set<NodeName> getPendingNodes(ResourceDefinition rscDfnRef, int nodeIdRef)
    {
        Set<NodeName> ret = getNodesToWaitFor(rscDfnRef, nodeIdRef);
        synchronized (cleanNodes)
        {
            ret.removeAll(
                cleanNodes.getOrDefault(rscDfnRef.getName(), Map.of())
                    .getOrDefault(nodeIdRef, Set.of())
            );
        }
        return ret;
    }

    /**
     * Every diskful DRBD resource has DRBD meta data and therefore possibly a peer slot for the given node-id. That
     * includes resources that are marked for deletion: until they are gone, they can be un-deleted. Inactive
     * resources are not waited for, since their satellite cannot check them.
     */
    private Set<NodeName> getNodesToWaitFor(ResourceDefinition rscDfnRef, int nodeIdRef)
    {
        Set<NodeName> ret = new TreeSet<>();
        for (Resource rsc : getRscsToWaitFor(rscDfnRef, nodeIdRef, true))
        {
            ret.add(rsc.getNode().getName());
        }
        return ret;
    }

    /**
     * Returns the diskful, active DRBD resources.
     *
     * @param exceptNodeIdRef resources with this node-id are left out
     */
    private List<Resource> getRscsToWaitFor(
        ResourceDefinition rscDfnRef,
        @Nullable Integer exceptNodeIdRef,
        boolean includeDeletingRef
    )
    {
        List<Resource> ret = new ArrayList<>();
        Iterator<Resource> rscIt = rscDfnRef.iterateResource();
        while (rscIt.hasNext())
        {
            Resource rsc = rscIt.next();
            @Nullable DrbdRscData<Resource> drbdRscData = getDrbdRscData(rsc);
            StateFlags<Resource.Flags> flags = rsc.getStateFlags();
            if (drbdRscData != null && !Integer.valueOf(drbdRscData.getNodeId().value).equals(exceptNodeIdRef) &&
                flags.isUnset(Resource.Flags.DRBD_DISKLESS, Resource.Flags.INACTIVE) &&
                (includeDeletingRef || flags.isUnset(Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE)))
            {
                ret.add(rsc);
            }
        }
        return ret;
    }

    private boolean isNodeIdInUse(
        ResourceDefinition rscDfnRef,
        int nodeIdRef,
        @Nullable Resource excludeRscRef,
        boolean excludeDeletingRef
    )
    {
        boolean ret = false;
        Iterator<Resource> rscIt = rscDfnRef.iterateResource();
        while (!ret && rscIt.hasNext())
        {
            Resource rsc = rscIt.next();
            @Nullable DrbdRscData<Resource> drbdRscData = getDrbdRscData(rsc);
            ret = drbdRscData != null && drbdRscData.getNodeId().value == nodeIdRef && !rsc.equals(excludeRscRef) &&
                !(excludeDeletingRef &&
                    rsc.getStateFlags().isSomeSet(Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE));
        }
        return ret;
    }

    private @Nullable DrbdRscData<Resource> getDrbdRscData(Resource rscRef)
    {
        // the resource that is being created right now has no layer data yet
        @Nullable AbsRscLayerObject<Resource> layerData = rscRef.getLayerData();
        Set<AbsRscLayerObject<Resource>> rscDataByLayer = layerData == null ?
            Set.of() :
            LayerRscUtils.getRscDataByLayer(layerData, DeviceLayerKind.DRBD);
        return switch (rscDataByLayer.size())
        {
            case 0 -> null;
            case 1 -> (DrbdRscData<Resource>) rscDataByLayer.iterator().next();
            default -> throw new ImplementationError(
                "Unexpected number of DrbdRscData found in resource: " + rscRef.getKey() + ". Count: " + rscDataByLayer
                    .size()
            );
        };
    }
}
