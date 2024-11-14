package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.SharedResourceManager;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.core.apicallhandler.controller.internal.CtrlSatelliteUpdateCaller;
import com.linbit.linstor.core.apicallhandler.controller.utils.ResourceDataUtils;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.apicallhandler.response.ApiOperation;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.apicallhandler.response.CtrlResponseUtils;
import com.linbit.linstor.core.apicallhandler.response.ResponseContext;
import com.linbit.linstor.core.apicallhandler.response.ResponseConverter;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.event.EventStreamTimeoutException;
import com.linbit.linstor.layer.resource.CtrlRscLayerDataFactory;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.layer.LayerRscUtils;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.locks.LockGuard;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.locks.LockGuardFactory.LockType;

import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;

import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import reactor.core.publisher.Flux;

import static com.linbit.linstor.core.apicallhandler.controller.CtrlRscApiCallHandler.makeRscContext;

@Singleton
public class CtrlRscActivateApiCallHandler implements CtrlSatelliteConnectionListener
{
    private final ErrorReporter errorReporter;
    private final ScopeRunner scopeRunner;
    private final LockGuardFactory lockGuardFactory;
    private final ResponseConverter responseConverter;
    private final CtrlApiDataLoader ctrlApiDataLoader;
    private final CtrlSatelliteUpdateCaller ctrlSatelliteUpdateCaller;
    private final CtrlTransactionHelper ctrlTransactionHelper;
    private final SharedResourceManager sharedRscMgr;
    private final CtrlRscLayerDataFactory ctrlRscLayerDataFactory;
    private final CtrlSnapshotCrtHelper ctrlSnapCrtHelper;
    private final Provider<CtrlRscCrtApiHelper> ctrlRscCrtApiHelperProvider;

    @Inject
    public CtrlRscActivateApiCallHandler(
        ScopeRunner scopeRunnerRef,
        LockGuardFactory lockGuardFactoryRef,
        ResponseConverter responseConverterRef,
        CtrlSatelliteUpdateCaller ctrlSatelliteUpdateCallerRef,
        CtrlTransactionHelper ctrlTransactionHelperRef,
        CtrlApiDataLoader ctrlApiDataLoaderRef,
        SharedResourceManager sharedRscMgrRef,
        CtrlRscLayerDataFactory ctrlRscLayerDataFactoryRef,
        ErrorReporter errorReporterRef,
        CtrlSnapshotCrtHelper ctrlSnapCrtHelperRef,
        Provider<CtrlRscCrtApiHelper> ctrlRscCrtApiHelperProviderRef
    )
    {
        sharedRscMgr = sharedRscMgrRef;
        scopeRunner = scopeRunnerRef;
        lockGuardFactory = lockGuardFactoryRef;
        responseConverter = responseConverterRef;
        ctrlSatelliteUpdateCaller = ctrlSatelliteUpdateCallerRef;
        ctrlTransactionHelper = ctrlTransactionHelperRef;
        ctrlApiDataLoader = ctrlApiDataLoaderRef;
        ctrlRscLayerDataFactory = ctrlRscLayerDataFactoryRef;
        errorReporter = errorReporterRef;
        ctrlSnapCrtHelper = ctrlSnapCrtHelperRef;
        ctrlRscCrtApiHelperProvider = ctrlRscCrtApiHelperProviderRef;
    }

    /**
     * Activates the given resource and waits until it is ready, see {@link #activateRsc(String, String, boolean)}.
     */
    public Flux<ApiCallRc> activateRsc(String nodeNameRef, String rscNameRef)
    {
        return activateRsc(nodeNameRef, rscNameRef, true);
    }

    /**
     * Activates the given resource.
     *
     * @param waitForReadyRef whether the returned flux waits until the resource is ready, as after creating a
     *     resource. Callers that only activate the resource to delete it next pass false, since its DRBD peers
     *     may be on their way out as well. As after creating a resource, a resource that does not get ready in
     *     time only adds a warning to the returned flux. There is no wait while the node is offline.
     */
    public Flux<ApiCallRc> activateRsc(String nodeNameRef, String rscNameRef, boolean waitForReadyRef)
    {
        return setResourceActiveState(nodeNameRef, rscNameRef, true, true, waitForReadyRef);
    }

    /**
     * Deactivates the given resource. It is refused while the resource is in use, or, for an active copy in a
     * shared storage pool, while its node is offline and not evicted (see
     * {@link #ensureActiveSharedNodeOnline}). A refusal ends up as an error entry in the returned flux and
     * does not stop what the caller chains after it.
     */
    public Flux<ApiCallRc> deactivateRsc(String nodeNameRef, String rscNameRef)
    {
        return setResourceActiveState(nodeNameRef, rscNameRef, false, true, false);
    }

    @Override
    public Collection<Flux<ApiCallRc>> resourceConnected(Resource rsc)
    {
        // a deactivation whose second step was lost, for example by a controller restart
        return rsc.getStateFlags().isSet(Resource.Flags.INACTIVE, Resource.Flags.INACTIVATING) ?
            Collections.singleton(
                continueDeactivation(
                    rsc.getNode().getName().displayValue,
                    rsc.getResourceDefinition().getName().displayValue
                )
            ) :
            Collections.emptySet();
    }

    /**
     * Continues the deactivation of a resource whose {@link Resource.Flags#INACTIVE} and
     * {@link Resource.Flags#INACTIVATING} flags the caller already committed, by updating the satellites and
     * clearing {@link Resource.Flags#INACTIVATING} afterwards.
     */
    public Flux<ApiCallRc> continueDeactivation(String nodeNameRef, String rscNameRef)
    {
        ResponseContext context = makeRscContext(
            ApiOperation.makeModifyOperation(),
            nodeNameRef,
            rscNameRef
        );

        return scopeRunner
            .fluxInTransactionalScope(
                "Continue deactivation of resource",
                createLockGuard(),
                () -> updateSatellitesAndFinishInactivate(
                    ctrlApiDataLoader.loadRsc(nodeNameRef, rscNameRef),
                    context,
                    nodeNameRef,
                    rscNameRef
                )
            )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    /**
     * Deactivates a copy that the same resource create call just added. Its satellite never activated it, so
     * the deactivation does not need to be confirmed and also works while the node is offline.
     */
    public Flux<ApiCallRc> deactivateNewRsc(String nodeNameRef, String rscNameRef)
    {
        return setResourceActiveState(nodeNameRef, rscNameRef, false, false, false);
    }

    private Flux<ApiCallRc> setResourceActiveState(
        String nodeNameStr,
        String rscNameStr,
        boolean active,
        boolean requireConfirmableDeactivation,
        boolean waitForReady
    )
    {
        ResponseContext context = makeRscContext(
            ApiOperation.makeModifyOperation(),
            nodeNameStr,
            rscNameStr
        );

        return scopeRunner
            .fluxInTransactionalScope(
                active ? "Activate resource" : "Deactivate resource",
                createLockGuard(),
                () -> setResourceActiveStateInTransaction(
                    nodeNameStr,
                    rscNameStr,
                    active,
                    requireConfirmableDeactivation,
                    waitForReady,
                    context
                )
            )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    private Flux<ApiCallRc> setResourceActiveStateInTransaction(
        String nodeNameStrRef,
        String rscNameStrRef,
        boolean activate,
        boolean requireConfirmableDeactivation,
        boolean waitForReady,
        ResponseContext contextRef
    )
    {
        Resource rsc = ctrlApiDataLoader.loadRsc(nodeNameStrRef, rscNameStrRef);
        Flux<ApiCallRc> ret;
        boolean isActive = !isFlagSet(rsc, Resource.Flags.INACTIVE);
        if (isActive == activate)
        {
            ret = Flux.just(
                new ApiCallRcImpl(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.INFO_NOOP,
                        String.format("Resource is already %s. Noop", activate ? "activated" : "deactivated")
                    )
                )
            );
        }
        else
        {
            if (activate)
            {
                checkIfReactivatable(rsc);

                // a copy of a shared-SP resource also holds all snapshots of the resource-definition
                // (the snapshot data lives once on the shared pool): create any missing per-node
                // snapshot objects, e.g. for copies registered before this invariant existed
                List<SnapshotDefinition> newSnapObjs = ctrlSnapCrtHelper.ensureSnapshotObjectsPresent(rsc);

                unsetFlag(rsc, Resource.Flags.INACTIVE, Resource.Flags.INACTIVATING);
                setFlag(rsc, Resource.Flags.REACTIVATE);

                ResourceDataUtils.recalculateVolatileRscData(ctrlRscLayerDataFactory, rsc);

                ctrlTransactionHelper.commit();
                // push the snapshot objects the activation just created for this node, so the
                // satellite can use them (e.g. as a restore source) before its next full sync
                ret = ctrlSnapCrtHelper
                    .updateSatellitesForNewSnapshotObjects(rsc.getResourceDefinition(), newSnapObjs)
                    .concatWith(
                        ctrlSatelliteUpdateCaller.updateSatellites(rsc, Flux.empty()).transform(
                            updateResponses -> CtrlResponseUtils.combineResponses(
                                errorReporter,
                                updateResponses,
                                rsc.getResourceDefinition().getName(),
                                Collections.singleton(rsc.getNode().getName()),
                                "Reactivating resource on {0}",
                                "Resource updated on {0}"
                            ).concatWith(
                                completeActivation(
                                    rsc.getNode().getName().displayValue,
                                    rsc.getResourceDefinition().getName().displayValue,
                                    waitForReady
                                )
                            )
                        )
                    );
            }
            else
            {
                @Nullable Resource initiator = getInitiatorOfTarget(rsc);
                if (initiator != null)
                {
                    String initiatorNode = initiator.getNode().getName().displayValue;
                    throw new ApiRcException(
                        ApiCallRcImpl.entryBuilder(
                            ApiConsts.FAIL_IN_USE,
                            "Cannot deactivate a resource while being in use!"
                        )
                            .setCause(
                                String.format(
                                    "The resource on node '%s' is an initiator of this target.",
                                    initiatorNode
                                )
                            )
                            .setCorrection(
                                String.format(
                                    "Deactivate or delete the resource on node '%s' first.",
                                    initiatorNode
                                )
                            )
                            .setSkipErrorReport(true)
                            .build()
                    );
                }
                // before the in-use check, whose state from an offline node may be stale
                if (requireConfirmableDeactivation)
                {
                    ensureActiveSharedNodeOnline(rsc);
                }
                if (isInUseOrOpen(rsc))
                {
                    throw new ApiRcException(
                        CtrlRscInUseHelper.addInUseDetails(
                            ApiCallRcImpl.entryBuilder(
                                ApiConsts.FAIL_IN_USE,
                                "Cannot deactivate a resource while being in use!"
                            ),
                            rsc.getNode().getName()
                        ).build()
                    );
                }
                setFlag(rsc, Resource.Flags.INACTIVE, Resource.Flags.INACTIVATING);
                ResourceDataUtils.recalculateVolatileRscData(ctrlRscLayerDataFactory, rsc);

                ctrlTransactionHelper.commit();

                ret = updateSatellitesAndFinishInactivate(rsc, contextRef, nodeNameStrRef, rscNameStrRef);
            }
        }
        return ret;
    }

    private Flux<ApiCallRc> updateSatellitesAndFinishInactivate(
        Resource rsc,
        ResponseContext contextRef,
        String nodeNameStrRef,
        String rscNameStrRef
    )
    {
        Flux<ApiCallRc> nextStep = finishInactivate(contextRef, nodeNameStrRef, rscNameStrRef);

        return ctrlSatelliteUpdateCaller.updateSatellites(rsc, nextStep).transform(
            updateResponses -> CtrlResponseUtils.combineResponses(
                errorReporter,
                updateResponses,
                rsc.getResourceDefinition().getName(),
                Collections.singleton(rsc.getNode().getName()),
                "Resource deactivated on {0}",
                "Resource marked inactivate on {0}"
            )
        )
            .concatWith(nextStep);
    }

    private Flux<ApiCallRc> finishInactivate(ResponseContext context, String nodeNameStr, String rscNameStr)
    {
        return scopeRunner
            .fluxInTransactionalScope(
                "Finishing deactivation of resource " +
                    CtrlRscApiCallHandler.getRscDescription(nodeNameStr, rscNameStr),
                createLockGuard(),
                () -> finishInactivateInTransaction(
                    nodeNameStr,
                    rscNameStr
                )
            )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    private Flux<ApiCallRc> finishInactivateInTransaction(String nodeNameStrRef, String rscNameStrRef)
    {
        Resource rsc = ctrlApiDataLoader.loadRsc(nodeNameStrRef, rscNameStrRef);
        unsetFlag(rsc, Resource.Flags.INACTIVATING);
        ResourceDataUtils.recalculateVolatileRscData(ctrlRscLayerDataFactory, rsc);
        ctrlTransactionHelper.commit();

        return ctrlSatelliteUpdateCaller.updateSatellites(rsc, Flux.empty()).transform(
            updateResponses -> CtrlResponseUtils.combineResponses(
                errorReporter,
                updateResponses,
                rsc.getResourceDefinition().getName(),
                Collections.singleton(rsc.getNode().getName()),
                "Finished deactivation of resource on {0}",
                "Finished deactivation of resource on {0}"
            )
        );
    }

    private void checkIfReactivatable(Resource rsc)
    {
        if (hasDrbdInStack(rsc))
        {
            if (isFlagSet(rsc, Resource.Flags.INACTIVE_PERMANENTLY))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.FAIL_INVLD_LAYER_STACK,
                        "This DRDB-resource cannot be re-activated!"
                    )
                );
            }
            if (!sharedRscMgr.isActivationAllowed(rsc))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.FAIL_ONLY_ONE_ACT_RSC_PER_SHARED_STOR_POOL_ALLOWED,
                        "Only one active resource per shared storage pool allowed"
                    )
                );
            }
        }
    }

    private Flux<ApiCallRc> completeActivation(String nodeName, String rscName, boolean waitForReady)
    {
        ResponseContext context = makeRscContext(
            ApiOperation.makeModifyOperation(),
            nodeName,
            rscName
        );

        return scopeRunner
            .fluxInTransactionalScope(
                "Completing activation of resource",
                createLockGuard(),
                () -> completeActivationInTransaction(
                    context,
                    nodeName,
                    rscName,
                    waitForReady
                )
            )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    private Flux<ApiCallRc> completeActivationInTransaction(
        ResponseContext context,
        String nodeNameRef,
        String rscNameRef,
        boolean waitForReady
    )
    {
        Resource rsc = ctrlApiDataLoader.loadRsc(nodeNameRef, rscNameRef);
        NodeName nodeName = rsc.getNode().getName();
        unsetFlag(rsc, Resource.Flags.REACTIVATE);
        ctrlTransactionHelper.commit();

        return ctrlSatelliteUpdateCaller.updateSatellites(rsc, Flux.empty()).transform(
            updateResponses -> CtrlResponseUtils.combineResponses(
                errorReporter,
                updateResponses,
                rsc.getResourceDefinition().getName(),
                Collections.singleton(rsc.getNode().getName()),
                "Resource activated on {0}",
                "Resource activated on {0}"
            )
        ).concatWith(
            // as after creating a resource: until DRBD has connected to its peers, it has no quorum and
            // refuses to become Primary, so a client opening the device right away would fail
            waitForReady && isNodeOnline(rsc.getNode()) ?
                Flux.from(
                    ctrlRscCrtApiHelperProvider.get().waitResourcesReady(
                        context,
                        rsc.getResourceDefinition(),
                        Collections.singleton(rsc)
                    )
                )
                    .onErrorResume(
                        EventStreamTimeoutException.class,
                        ignored -> ctrlRscCrtApiHelperProvider.get().makeRdyTimeoutApiRc(nodeName)
                    ) :
                Flux.empty()
        );
    }

    private boolean isFlagSet(Resource rsc, Resource.Flags... flags)
    {
        boolean ret;
        ret = rsc.getStateFlags().isSet(flags);
        return ret;
    }

    private void unsetFlag(Resource rscRef, Flags... flags)
    {
        try
        {
            rscRef.getStateFlags().disableFlags(flags);
        }
        catch (DatabaseException sqlExc)
        {
            throw new ApiDatabaseException(sqlExc);
        }
    }

    private void setFlag(Resource rscRef, Flags... flags)
    {
        try
        {
            rscRef.getStateFlags().enableFlags(flags);
        }
        catch (DatabaseException sqlExc)
        {
            throw new ApiDatabaseException(sqlExc);
        }
    }

    /**
     * Returns an NVMe or EBS initiator of the given resource, if the given resource is the matching target.
     *
     * @return null if the resource is no NVMe / EBS target or if no initiator exists
     */
    private @Nullable Resource getInitiatorOfTarget(Resource rscRef)
    {
        boolean isTarget = false;
        if (LayerRscUtils.getLayerStack(rscRef).contains(DeviceLayerKind.NVME))
        {
            isTarget = !rscRef.getStateFlags().isSet(Resource.Flags.NVME_INITIATOR);
        }
        if (!isTarget)
        {
            for (StorPool storPool : LayerVlmUtils.getStorPools(rscRef))
            {
                if (storPool.getDeviceProviderKind().equals(DeviceProviderKind.EBS_TARGET))
                {
                    isTarget = true;
                    break;
                }
            }
        }

        @Nullable Resource initiator = null;
        if (isTarget)
        {
            Iterator<Resource> rscIt = rscRef.getResourceDefinition().iterateResource();
            while (initiator == null && rscIt.hasNext())
            {
                Resource otherRsc = rscIt.next();
                StateFlags<Flags> otherRscFlags = otherRsc.getStateFlags();
                if (
                    otherRscFlags.isSomeSet(
                        Resource.Flags.NVME_INITIATOR,
                        Resource.Flags.EBS_INITIATOR
                    ) && !otherRscFlags.isSet(Resource.Flags.INACTIVE)
                )
                {
                    initiator = otherRsc;
                }
            }
        }
        return initiator;
    }

    /**
     * Refuses to deactivate or work around an active copy in a shared storage pool while its node is offline and
     * not evicted. The node might still use the shared data, and after a reconnect attempt the controller has no
     * in-use state for it. A DRBD diskless peer could also only connect to that node. Callers that chain more work
     * after {@link #deactivateRsc} have to call this first, since a refused deactivation only ends up as an entry
     * in the returned flux and does not stop what follows.
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_NOT_CONNECTED} if the node of the active copy is offline
     */
    public void ensureActiveSharedNodeOnline(Resource rscRef)
    {
        Node node = rscRef.getNode();
        if (!isFlagSet(rscRef, Resource.Flags.INACTIVE) &&
            sharedRscMgr.isBackedBySharedStorPool(rscRef) &&
            !isNodeOnline(node) &&
            !node.isEvicted())
        {
            String nodeName = node.getName().displayValue;
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(
                    ApiConsts.FAIL_NOT_CONNECTED,
                    "The node with the active copy of the resource in a shared storage pool is offline"
                )
                    .setCause(
                        String.format(
                            "Node '%s' is not connected, so the controller cannot confirm whether the resource " +
                                "is in use there. The node might still be writing to the shared data.",
                            nodeName
                        )
                    )
                    .setCorrection(
                        String.format(
                            "Reconnect the satellite on node '%s', or, once the node is fenced or known to be " +
                                "down, run 'node lost' or evict the node (REST API or auto-evict) so that another " +
                                "node can take over the shared data.",
                            nodeName
                        )
                    )
                    .setSkipErrorReport(true)
                    .build()
            );
        }
    }

    private static boolean isNodeOnline(Node node)
    {
        @Nullable Peer peer = node.getPeer();
        return peer != null && peer.getConnectionStatus() == ApiConsts.ConnectionStatus.ONLINE;
    }

    private boolean isInUseOrOpen(Resource rscRef)
    {
        boolean ret = false;
        @Nullable Peer peer = rscRef.getNode().getPeer();
        // this is much more complicated than it should be ....
        @Nullable SatelliteResourceState stltRscState = peer == null ? null : peer
            .getSatelliteState()
            .getResourceStates()
            .get(rscRef.getResourceDefinition().getName());
        if (stltRscState != null && stltRscState.isInUseOrOpen() != null)
        {
            ret = stltRscState.isInUseOrOpen();
        }
        return ret;
    }

    private boolean hasDrbdInStack(Resource rsc)
    {
        boolean hasDrbdInStack;
        hasDrbdInStack = LayerRscUtils.getLayerStack(rsc).contains(DeviceLayerKind.DRBD);
        return hasDrbdInStack;
    }

    private LockGuard createLockGuard()
    {
        return lockGuardFactory.buildDeferred(LockType.WRITE, LockObj.NODES_MAP, LockObj.RSC_DFN_MAP);
    }
}
