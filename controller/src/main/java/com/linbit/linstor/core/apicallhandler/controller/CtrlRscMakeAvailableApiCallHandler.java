package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.ImplementationError;
import com.linbit.InvalidNameException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.LinstorParsingUtils;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.pojo.AutoSelectFilterPojo;
import com.linbit.linstor.api.pojo.ResourceWithPayloadPojo;
import com.linbit.linstor.api.pojo.RscPojo;
import com.linbit.linstor.api.pojo.VlmPojo;
import com.linbit.linstor.api.pojo.builder.AutoSelectFilterBuilder;
import com.linbit.linstor.core.CoreModule.RemoteMap;
import com.linbit.linstor.core.SharedResourceManager;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscToggleDiskApiCallHandler.ToggleOp;
import com.linbit.linstor.core.apicallhandler.controller.autoplacer.Autoplacer;
import com.linbit.linstor.core.apicallhandler.controller.internal.CtrlSatelliteUpdateCaller;
import com.linbit.linstor.core.apicallhandler.controller.utils.ResourceDataUtils;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.apicallhandler.response.ApiOperation;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.apicallhandler.response.CtrlResponseUtils;
import com.linbit.linstor.core.apicallhandler.response.ResponseContext;
import com.linbit.linstor.core.apicallhandler.response.ResponseConverter;
import com.linbit.linstor.core.apis.ResourceApi;
import com.linbit.linstor.core.apis.ResourceWithPayloadApi;
import com.linbit.linstor.core.apis.VolumeApi;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.utils.ResourceUtils;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.layer.resource.CtrlRscLayerDataFactory;
import com.linbit.linstor.layer.resource.RscStorageLayerHelper;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.layer.DrbdLayerUtils;
import com.linbit.linstor.utils.layer.LayerRscUtils;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.locks.LockGuard;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.locks.LockGuardFactory.LockType;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import reactor.core.publisher.Flux;

@Singleton
public class CtrlRscMakeAvailableApiCallHandler
{
    // DRBD retries a failed connect every connect-int (10 s by default), and a link through DRBD Proxy can need a
    // retry or two, so allow several before refusing
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(60);
    // a wait that starts at its deadline still has to see the connection state the satellite last reported
    private static final Duration MIN_CONNECT_TIMEOUT = Duration.ofSeconds(1);

    private final ErrorReporter errorReporter;
    private final ScopeRunner scopeRunner;
    private final CtrlTransactionHelper ctrlTransactionHelper;
    private final ResponseConverter responseConverter;
    private final FreeCapacityFetcher freeCapacityFetcher;
    private final LockGuardFactory lockGuardFactory;
    private final CtrlRscCrtApiCallHandler ctrlRscCrtApiCallHandler;
    private final CtrlApiDataLoader dataLoader;
    private final Autoplacer autoplacer;
    private final CtrlSatelliteUpdateCaller stltUpdateCaller;
    private final CtrlRscToggleDiskApiCallHandler toggleDiskHandler;
    private final SharedResourceManager sharedRscMgr;
    private final CtrlRscDeleteApiCallHandler ctrlRscDeleteApiCallHandler;
    private final CtrlRscLayerDataFactory ctrlRscLayerDataFactory;
    private final CtrlRscActivateApiCallHandler ctrlRscActivateApiCallHandler;
    private final RemoteMap remoteMap;
    private final CtrlRscLiveMigrateHelper liveMigrateHelper;
    private final CtrlRscCrtApiHelper ctrlRscCrtApiHelper;

    @Inject
    public CtrlRscMakeAvailableApiCallHandler(
        ErrorReporter errorReporterRef,
        ScopeRunner scopeRunnerRef,
        CtrlTransactionHelper ctrlTransactionHelperRef,
        ResponseConverter responseConverterRef,
        LockGuardFactory lockGuardFactoryRef,
        FreeCapacityFetcher freeCapacityFetcherRef,
        CtrlRscCrtApiCallHandler ctrlRscCrtApiCallHandlerRef,
        CtrlApiDataLoader dataLoaderRef,
        Autoplacer autoplacerRef,
        CtrlSatelliteUpdateCaller stltUpdateCallerRef,
        CtrlRscToggleDiskApiCallHandler toggleDiskHandlerRef,
        SharedResourceManager sharedRscMgrRef,
        CtrlRscLayerDataFactory ctrlRscLayerDataFactoryRef,
        CtrlRscActivateApiCallHandler ctrlRscActivateApiCallHandlerRef,
        CtrlRscDeleteApiCallHandler ctrlRscDeleteApiCallHandlerRef,
        RemoteMap remoteMapRef,
        CtrlRscLiveMigrateHelper liveMigrateHelperRef,
        CtrlRscCrtApiHelper ctrlRscCrtApiHelperRef
    )
    {
        errorReporter = errorReporterRef;
        scopeRunner = scopeRunnerRef;
        ctrlTransactionHelper = ctrlTransactionHelperRef;
        responseConverter = responseConverterRef;
        lockGuardFactory = lockGuardFactoryRef;
        freeCapacityFetcher = freeCapacityFetcherRef;
        ctrlRscCrtApiCallHandler = ctrlRscCrtApiCallHandlerRef;
        dataLoader = dataLoaderRef;
        autoplacer = autoplacerRef;
        stltUpdateCaller = stltUpdateCallerRef;
        toggleDiskHandler = toggleDiskHandlerRef;
        sharedRscMgr = sharedRscMgrRef;
        ctrlRscLayerDataFactory = ctrlRscLayerDataFactoryRef;
        ctrlRscActivateApiCallHandler = ctrlRscActivateApiCallHandlerRef;
        ctrlRscDeleteApiCallHandler = ctrlRscDeleteApiCallHandlerRef;
        remoteMap = remoteMapRef;
        liveMigrateHelper = liveMigrateHelperRef;
        ctrlRscCrtApiHelper = ctrlRscCrtApiHelperRef;
    }

    /**
     * Convenience overload of
     * {@link #makeResourceAvailable(String, String, List, boolean, List, boolean, List, boolean)} with
     * autoManageDualPrimaryRef set to false.
     */
    public Flux<ApiCallRc> makeResourceAvailable(
        String nodeNameRef,
        String rscNameRef,
        List<String> layerStackRef,
        boolean diskfulRef,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef
    )
    {
        return makeResourceAvailable(
            nodeNameRef,
            rscNameRef,
            layerStackRef,
            diskfulRef,
            drbdTcpPortsRef,
            copyAllSnapsRef,
            snapNamesToCopyRef,
            false
        );
    }

    /**
     * Ensures that the given resource is usable on the given node, creating, activating or toggling it
     * as necessary.
     *
     * @param autoManageDualPrimaryRef if true, the resource is additionally prepared for a live migration
     *     from the node it is currently in use on (the migration source) to the given node: for DRBD
     *     resources allow-two-primaries (and protocol C if needed) is set between the two nodes, even if
     *     the target is the only active copy in its own shared storage pool. If another node has the
     *     shared data of the target's storage pool active, which DRBD cannot use on two nodes at once, the
     *     target takes that data over only if nothing uses it, otherwise it becomes a DRBD diskless resource,
     *     replacing its INACTIVE copy. Without DRBD, a target reusing the shared data of another active copy
     *     is activated on both nodes (for
     *     pools with external locking the satellites switch the LV locks to shared mode for that dual-active
     *     window). Reverted by unmake-available on the migration-source node. If the resource is not in
     *     use on any node there is no migration to prepare and the resource is simply made available, so
     *     clients that cannot distinguish a live-migration attach from a plain attach can always set the
     *     option. After preparing a DRBD live migration, the call waits up to a minute until the target is
     *     connected to the migration source, unless both are DRBD diskless, and to every diskful peer the source is
     *     connected to, since the caller promotes the target right away. If it is not, the call fails with
     *     {@link ApiConsts#FAIL_NOT_CONNECTED} in the responses and reverts the dual-primary properties, unless an
     *     earlier call had already prepared the migration. If the call has to create the target resource while the
     *     satellite of such a diskful peer is offline, it fails with {@link ApiConsts#FAIL_NOT_CONNECTED} before
     *     creating or setting anything, since that peer cannot configure the new resource. If making the resource
     *     available fails, no migration is prepared.
     */
    public Flux<ApiCallRc> makeResourceAvailable(
        String nodeNameRef,
        String rscNameRef,
        List<String> layerStackRef,
        boolean diskfulRef,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef,
        boolean autoManageDualPrimaryRef
    )
    {
        ResponseContext context = makeContext(nodeNameRef, rscNameRef);

        return scopeRunner.fluxInTransactionalScope(
                "Make resource available",
                lockGuardFactory.buildDeferred(
                    LockType.WRITE,
                    LockObj.NODES_MAP,
                    LockObj.RSC_DFN_MAP,
                    LockObj.STOR_POOL_DFN_MAP
                ),
                () -> makeRscAvailableInTransaction(
                    nodeNameRef,
                    rscNameRef,
                    layerStackRef,
                    diskfulRef,
                    drbdTcpPortsRef,
                    copyAllSnapsRef,
                    snapNamesToCopyRef,
                    autoManageDualPrimaryRef
                )
            )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    private Flux<ApiCallRc> makeRscAvailableInTransaction(
        String nodeNameRef,
        String rscNameRef,
        @Nullable List<String> layerStackRef,
        boolean diskfulRequestedRef,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef,
        boolean autoManageDualPrimaryRef
    )
    {
        Flux<ApiCallRc> flux = Flux.empty();

        ResourceDefinition rscDfn = dataLoader.loadRscDfn(rscNameRef);
        @Nullable Resource rsc = dataLoader.loadRscOrNull(nodeNameRef, rscNameRef);
        List<DeviceLayerKind> layerStack = getLayerStack(layerStackRef, rscDfn);
        Node node = dataLoader.loadNode(nodeNameRef);
        // if there is a shared storage pool already containing the shared resource on the given node,
        // the resource has to be created reusing the shared data instead of placing it anywhere
        @Nullable ResourceWithPayloadApi createRscPojo = rsc == null ?
            getSharedResourceCreationPojo(rscDfn, node) : null;
        SharedDataHandling sharedDataHandling = getSharedDataHandling(
            rscDfn,
            rsc,
            node,
            createRscPojo,
            layerStack,
            nodeNameRef,
            autoManageDualPrimaryRef,
            diskfulRequestedRef
        );
        // taking the shared data over is a plain make-available, there is no migration to prepare
        boolean autoManageDualPrimary = autoManageDualPrimaryRef &&
            sharedDataHandling != SharedDataHandling.TAKE_OVER;
        boolean disklessPeer = sharedDataHandling == SharedDataHandling.DISKLESS_PEER;
        if (disklessPeer)
        {
            createRscPojo = null;
        }

        @Nullable DualPrimaryPrep dualPrimaryPrep = null;
        boolean tgtAlreadyDeployed = false;
        if (autoManageDualPrimary)
        {
            dualPrimaryPrep = prepareDualPrimary(
                rscDfn,
                rsc,
                node,
                createRscPojo,
                layerStack,
                nodeNameRef,
                disklessPeer
            );
        }

        errorReporter.logTrace(
            "Making resource %s available on node %s. Already exists: %b",
            rscNameRef,
            nodeNameRef,
            rsc != null
        );
        if (rsc != null)
        {
            /*
             * For now, we can only perform some basic checks if the wanted resource looks like the existing one.
             * If not, response with an error RC.
             */
            if (layerStackRef != null && !layerStackRef.isEmpty() && !layerStack.equals(getDeployedLayerStack(rsc)))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.FAIL_INVLD_LAYER_STACK,
                        "Layerstack of deployed resource does not match"
                    )
                );
            }

            boolean updateSatellite = false;
            if (isAnyFlagSet(rsc, Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE))
            {
                unsetFlag(rsc, Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE);
                for (Volume vlm : rsc.streamVolumes().collect(Collectors.toList()))
                {
                    unsetFlag(vlm, Volume.Flags.DELETE, Volume.Flags.DRBD_DELETE);
                }
                updateSatellite = true;
            }

            if (isFlagSet(rsc, Resource.Flags.INACTIVE) && !isFlagSet(rsc, Resource.Flags.INACTIVE_PERMANENTLY))
            {
                Resource activeRsc = getActiveRsc(rsc);
                if (disklessPeer)
                {
                    flux = replaceWithDisklessPeer(
                        nodeNameRef,
                        rscDfn,
                        layerStack,
                        drbdTcpPortsRef,
                        copyAllSnapsRef,
                        snapNamesToCopyRef
                    );
                }
                else if (activeRsc == null || autoManageDualPrimary)
                {
                    // with autoManageDualPrimary the currently active resource is the live-migration
                    // source and must stay active, resulting in both resources being active at once
                    flux = activateWithMigrationOptions(rsc, dualPrimaryPrep);
                    if (activeRsc != null && hasExternalLocking(activeRsc))
                    {
                        // the source has to downgrade to shared LV locks before this resource can acquire one
                        liveMigrateHelper.setSharedTargetMarker(rscDfn, node);
                        flux = updateSatellitesForSharedTarget(rscDfn).concatWith(flux);
                    }
                }
                else
                {
                    ctrlRscActivateApiCallHandler.ensureActiveSharedNodeOnline(activeRsc);
                    flux = ctrlRscActivateApiCallHandler.deactivateRsc(
                        activeRsc.getNode().getName().displayValue,
                        activeRsc.getResourceDefinition().getName().displayValue
                    ).concatWith(
                        ctrlRscActivateApiCallHandler.activateRsc(
                            rsc.getNode().getName().displayValue,
                            rsc.getResourceDefinition().getName().displayValue
                        )
                    ).onErrorResume(error -> abortDeactivateOldRsc(activeRsc, rsc));
                }
                updateSatellite = false; // is done by active fluxes above
            }
            else
            {
                /*
                 * checking for DRBD_DISKLESS instead of DISKLESS to prevent NVMe and other cases.
                 * Toggle disk ONLY works with DRBD.
                 */
                if (isFlagSet(rsc, Resource.Flags.DRBD_DISKLESS) && diskfulRequestedRef)
                {
                    // toggle disk
                    AutoSelectFilterPojo autoSelect = createAutoSelectConfig(nodeNameRef, layerStack, null);
                    autoSelect.setSkipAlreadyPlacedOnNodeNamesCheck(Collections.singletonList(nodeNameRef));

                    Set<StorPool> storPoolSet = autoplacer.autoPlace(
                        AutoSelectFilterPojo.merge(
                            autoSelect,
                            rscDfn.getResourceGroup().getAutoPlaceConfig().getApiData()
                        ),
                        rscDfn,
                        CtrlRscAutoPlaceApiCallHandler.calculateResourceDefinitionSize(rscDfn)
                    );
                    StorPool sp = getStorPoolOrFail(storPoolSet, nodeNameRef, false);

                    flux = toggleDiskHandler.resourceToggleDisk(
                        nodeNameRef,
                        rscNameRef,
                        sp.getName().displayValue,
                        null,
                        layerStackRef,
                        ToggleOp.INTO_DRBD_DISKFUL,
                        Resource.DiskfulBy.MAKE_AVAILABLE
                    );
                    updateSatellite = false;
                }
                else
                {
                    if (isFlagSet(rsc, Resource.Flags.TIE_BREAKER))
                    {
                        // unset TIE_BREAKER flag to mark resource as a wanted diskless
                        unsetFlag(rsc, Flags.TIE_BREAKER);
                        // TIE_BREAKER has DRBD_DISKLESS (which also has DISKLESS) flags + a new bit. we just removed
                        // all 3 bits, but we need to restore DISKLESS and DRBD_DISKLESS
                        setFlag(rsc, Flags.DRBD_DISKLESS);
                    }
                    // else we are either diskful, or diskless while diskfulRequested is false => noop

                    // undoing a pending deletion deploys the target anew
                    tgtAlreadyDeployed = !updateSatellite;
                    errorReporter.logTrace("Resource already in expected state. Nothing to do");
                    flux = Flux.just(
                        ApiCallRcImpl.singleApiCallRc(ApiConsts.MASK_SUCCESS, "Resource already deployed as requested")
                    );
                }

                if (updateSatellite)
                {
                    flux = flux.concatWith(
                        stltUpdateCaller.updateSatellites(rsc, Flux.empty())
                            .flatMap(updateTuple -> updateTuple == null ? Flux.empty() : updateTuple.getT2()));
                }
            }
            ResourceDataUtils.recalculateVolatileRscData(ctrlRscLayerDataFactory, rsc);

            ctrlTransactionHelper.commit();
        }
        else
        {
            if (createRscPojo != null)
            {
                errorReporter.logTrace("Trying to place new shared resource");

                @Nullable Resource activeRsc = getActiveRsc(createRscPojo, node, rscDfn);
                if (activeRsc != null && autoManageDualPrimary)
                {
                    if (hasExternalLocking(activeRsc))
                    {
                        /*
                         * The active resource holds an exclusive lock on the shared volumes (e.g.
                         * lvmlockd). Its satellite only downgrades to shared locks once it sees the
                         * marked second leg, so create the new resource INACTIVE first (resource creation
                         * waits for all satellites of the rsc-dfn) and activate it afterwards, when
                         * the shared lock can be acquired.
                         */
                        liveMigrateHelper.setSharedTargetMarker(rscDfn, node);
                        flux = createSharedRsc(
                            node,
                            withAdditionalInitFlags(createRscPojo, Resource.Flags.INACTIVE),
                            copyAllSnapsRef,
                            snapNamesToCopyRef,
                            false
                        ).concatWith(
                            ctrlRscActivateApiCallHandler.activateRsc(nodeNameRef, rscNameRef)
                        );
                    }
                    else
                    {
                        // dual-active for a live migration: keep the source resource active and create
                        // the new resource active as well
                        flux = createSharedRsc(node, createRscPojo, copyAllSnapsRef, snapNamesToCopyRef, true);
                    }
                }
                else if (activeRsc != null)
                {
                    // try to deactivate already active resource first
                    ctrlRscActivateApiCallHandler.ensureActiveSharedNodeOnline(activeRsc);
                    flux = ctrlRscActivateApiCallHandler.deactivateRsc(
                        activeRsc.getNode().getName().displayValue,
                        activeRsc.getResourceDefinition().getName().displayValue
                    ).concatWith(
                        createSharedRsc(node, createRscPojo, copyAllSnapsRef, snapNamesToCopyRef, false)
                    ).onErrorResume(
                        error -> abortDeactivateOldRsc(activeRsc, null)
                            .concatWith(
                                placeAnywhere(
                                    nodeNameRef,
                                    rscDfn,
                                    layerStack,
                                    diskfulRequestedRef,
                                    drbdTcpPortsRef,
                                    copyAllSnapsRef,
                                    snapNamesToCopyRef
                                )
                            )
                    );
                }
                else
                {
                    // the shared resource is not active anywhere (e.g. its consumer was cleanly
                    // stopped): plain attach - create the resource reusing the shared data. Since no
                    // other copy is active the new resource stays active, ending with a usable device
                    flux = createSharedRsc(node, createRscPojo, copyAllSnapsRef, snapNamesToCopyRef, false);
                }
            }
            else
            {
                flux = freeCapacityFetcher.fetchThinFreeCapacities(Collections.singleton(node.getName())).flatMapMany(
                    // fetchThinFreeCapacities also updates the freeSpaceManager. we can safely ignore
                    // the freeCapacities parameter here
                    ignoredFreeCapacities -> scopeRunner.fluxInTransactionalScope(
                        "create resource",
                        lockGuardFactory.buildDeferred(
                            LockType.WRITE,
                            LockObj.NODES_MAP,
                            LockObj.RSC_DFN_MAP,
                            LockObj.STOR_POOL_DFN_MAP
                        ),
                        () -> placeAnywhere(
                            nodeNameRef,
                            rscDfn,
                            layerStack,
                            diskfulRequestedRef,
                            drbdTcpPortsRef,
                            copyAllSnapsRef,
                            snapNamesToCopyRef
                        )
                    )
                );
            }
            ctrlTransactionHelper.commit();
        }

        flux = appendDualPrimaryPropsFlux(flux, dualPrimaryPrep, rscNameRef, nodeNameRef, tgtAlreadyDeployed);

        return flux;
    }

    /**
     * Appends the dual-primary property handling to the given flux: waiting until the target is connected after an
     * activation that already carried the DRBD net options for the migration, or setting them with a wait for the
     * target's connections, or just an info that there is nothing to prepare. Noop for the shared dual-active case (the
     * dual-active handling is part of the regular create/activate paths) and if autoManageDualPrimary was not requested
     * at all (null prep).
     *
     * @param tgtAlreadyDeployedRef false if this call deploys the target, so its connection to the source is new
     */
    private Flux<ApiCallRc> appendDualPrimaryPropsFlux(
        Flux<ApiCallRc> fluxRef,
        @Nullable DualPrimaryPrep dualPrimaryPrepRef,
        String rscNameRef,
        String tgtNodeNameRef,
        boolean tgtAlreadyDeployedRef
    )
    {
        Flux<ApiCallRc> flux = fluxRef;
        if (dualPrimaryPrepRef != null && dualPrimaryPrepRef.drbdMode)
        {
            if (dualPrimaryPrepRef.propsSetBeforeActivation)
            {
                flux = appendWaitAfterActivation(flux, dualPrimaryPrepRef, rscNameRef, tgtNodeNameRef);
            }
            else if (dualPrimaryPrepRef.migrationSrcRsc != null)
            {
                String srcNodeName = dualPrimaryPrepRef.migrationSrcRsc.getNode().getName().displayValue;
                Flux<ApiCallRc> applyFlux;
                if (tgtAlreadyDeployedRef)
                {
                    applyFlux = applyDualPrimaryProps(rscNameRef, srcNodeName, tgtNodeNameRef, null);
                }
                else
                {
                    // DRBD drops a connection whose protocol changes during its handshake as StandAlone, while an
                    // established connection takes the change. Nothing else waits for this connection when the resource
                    // is diskless on the migration source. Both waits share one timeout, which clients size theirs by
                    applyFlux = Flux.defer(
                        () ->
                        {
                            Instant deadline = Instant.now().plus(CONNECT_TIMEOUT);
                            return waitTgtConnected(rscNameRef, srcNodeName, tgtNodeNameRef, deadline)
                                .concatWith(applyDualPrimaryProps(rscNameRef, srcNodeName, tgtNodeNameRef, deadline));
                        }
                    );
                }
                Flux<ApiCallRc> nextFlux = applyFlux;
                flux = flux.collectList()
                    .flatMapMany(
                        responses -> Flux.fromIterable(responses).concatWith(
                            // a failed make-available must not leave two Primaries allowed
                            responses.stream().anyMatch(ApiCallRc::hasErrors) ? Flux.empty() : nextFlux
                        )
                    );
            }
            else
            {
                flux = flux.concatWith(
                    Flux.just(
                        ApiCallRcImpl.singleApiCallRc(
                            ApiConsts.MASK_INFO,
                            "Resource '" + rscNameRef + "' is not in use on another node, " +
                                "no dual-primary preparation needed"
                        )
                    )
                );
            }
        }
        return flux;
    }

    private Flux<ApiCallRc> activateWithMigrationOptions(Resource rsc, @Nullable DualPrimaryPrep dualPrimaryPrepRef)
    {
        Flux<ApiCallRc> flux = ctrlRscActivateApiCallHandler.activateRsc(
            rsc.getNode().getName().displayValue,
            rsc.getResourceDefinition().getName().displayValue
        );
        if (dualPrimaryPrepRef != null && dualPrimaryPrepRef.drbdMode && dualPrimaryPrepRef.migrationSrcRsc != null)
        {
            // a migration source that changes the protocol during the handshake with the activated target drops that
            // connection as StandAlone, so the activation has to carry the migration options
            flux = setDualPrimaryPropsBeforeActivation(dualPrimaryPrepRef, rsc).concatWith(flux);
        }
        return flux;
    }

    /**
     * Sets the dual-primary properties for the migration to the given INACTIVE target in the current transaction,
     * so the satellite update of the activation creates the target's connection to the source with them.
     * Caller must commit.
     */
    private Flux<ApiCallRc> setDualPrimaryPropsBeforeActivation(DualPrimaryPrep dualPrimaryPrepRef, Resource tgtRsc)
    {
        Resource srcRsc = Objects.requireNonNull(dualPrimaryPrepRef.migrationSrcRsc);
        ResourceDefinition rscDfn = tgtRsc.getResourceDefinition();
        dualPrimaryPrepRef.revertOnFailure = !liveMigrateHelper.ensureNoOtherMigrationPrepared(
            rscDfn,
            srcRsc.getNode().getName().displayValue,
            tgtRsc.getNode().getName().displayValue
        );
        ApiCallRcImpl responses = liveMigrateHelper.setDualPrimaryProps(srcRsc, tgtRsc);
        dualPrimaryPrepRef.propsSetBeforeActivation = true;
        dualPrimaryPrepRef.waitForConnections = liveMigrateHelper.getMarker(
            rscDfn,
            InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE
        ) != null;
        return Flux.just(responses);
    }

    /**
     * Appends the wait for the target's connections to an activation that already carried the dual-primary
     * properties, see {@link #setDualPrimaryPropsBeforeActivation}. A failed activation reverts the properties,
     * so it does not leave two Primaries allowed.
     */
    private Flux<ApiCallRc> appendWaitAfterActivation(
        Flux<ApiCallRc> activationFluxRef,
        DualPrimaryPrep dualPrimaryPrepRef,
        String rscNameRef,
        String tgtNodeNameRef
    )
    {
        String srcNodeName = Objects.requireNonNull(dualPrimaryPrepRef.migrationSrcRsc).getNode().getName()
            .displayValue;
        boolean revert = dualPrimaryPrepRef.revertOnFailure;
        Flux<ApiCallRc> activationFlux = revert ?
            activationFluxRef.onErrorResume(
                exc -> revertDualPrimaryProps(rscNameRef, srcNodeName, tgtNodeNameRef).concatWith(Flux.error(exc))
            ) :
            activationFluxRef;
        return activationFlux.collectList()
            .flatMapMany(responses ->
            {
                Flux<ApiCallRc> next;
                if (responses.stream().anyMatch(ApiCallRc::hasErrors))
                {
                    next = revert ? revertDualPrimaryProps(rscNameRef, srcNodeName, tgtNodeNameRef) : Flux.empty();
                }
                else
                {
                    next = dualPrimaryPrepRef.waitForConnections ?
                        waitConnected(rscNameRef, srcNodeName, tgtNodeNameRef, revert, null) :
                        Flux.empty();
                }
                return Flux.fromIterable(responses).concatWith(next);
            });
    }

    /**
     * Validations and migration-source lookup for autoManageDualPrimary.
     *
     * @param disklessPeerRef true if the target becomes a DRBD diskless peer instead of using its shared data
     *     (see {@link SharedDataHandling#DISKLESS_PEER})
     */
    private DualPrimaryPrep prepareDualPrimary(
        ResourceDefinition rscDfn,
        @Nullable Resource rsc,
        Node node,
        @Nullable ResourceWithPayloadApi createRscPojo,
        List<DeviceLayerKind> layerStack,
        String tgtNodeNameRef,
        boolean disklessPeerRef
    )
    {
        DualPrimaryPrep prep;
        boolean tgtShared = !disklessPeerRef &&
            (rsc != null ? liveMigrateHelper.hasSharedStorPool(rsc) : createRscPojo != null);
        // without another active copy of its shared data, the target is a regular DRBD peer of the
        // migration source, e.g. a source on a different shared storage pool
        boolean sharedDualActive = tgtShared && (!layerStack.contains(DeviceLayerKind.DRBD) ||
            getActiveSharedRsc(rscDfn, rsc, node, createRscPojo) != null);
        if (sharedDualActive)
        {
            ensureSharedDualActiveSupported(rscDfn, rsc, node, createRscPojo);
            prep = new DualPrimaryPrep(false, null);
        }
        else
        {
            // migrationSrcRsc stays null if there is no migration to prepare: the resource is already
            // in use on the target node itself or not in use anywhere (plain attach)
            @Nullable Resource migrationSrcRsc = findDualPrimaryMigrationSource(rscDfn, layerStack, tgtNodeNameRef);
            if (migrationSrcRsc != null && (rsc == null || disklessPeerRef))
            {
                ensureMigrationPeersOnline(migrationSrcRsc, tgtNodeNameRef);
            }
            prep = new DualPrimaryPrep(true, migrationSrcRsc);
        }
        return prep;
    }

    /**
     * A new migration target can only connect to a diskful peer once that peer's satellite has configured the new
     * resource, so the wait for the target's connections can never succeed while that satellite is offline.
     * Refuses before anything is created or set. An existing target is left to the wait, as the offline peer may
     * already have it configured.
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_NOT_CONNECTED} if the satellite of a diskful peer the target has
     *     to be connected to is offline, see {@link CtrlRscCrtApiHelper#getMigrationTargetExpectedPeers}
     */
    private static void ensureMigrationPeersOnline(Resource migrationSrcRsc, String tgtNodeNameRef)
    {
        List<String> offlineNodeNames = CtrlRscCrtApiHelper.getMigrationTargetExpectedPeers(migrationSrcRsc, null)
            .keySet()
            .stream()
            .map(Resource::getNode)
            .filter(peerNode -> !isNodeOnline(peerNode))
            .map(peerNode -> "'" + peerNode.getName().displayValue + "'")
            .sorted()
            .collect(Collectors.toList());
        if (!offlineNodeNames.isEmpty())
        {
            boolean single = offlineNodeNames.size() == 1;
            String nodes = (single ? "node " : "nodes ") + String.join(", ", offlineNodeNames);
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(
                    ApiConsts.FAIL_NOT_CONNECTED,
                    "The live migration target cannot connect to diskful peers whose satellite is offline"
                )
                    .setCause(
                        String.format(
                            "This call creates resource '%s' on node '%s', which has to connect to the diskful %s " +
                                "on %s before the migration. The controller cannot reach the %s there, so the new " +
                                "resource cannot be configured on that side.",
                            migrationSrcRsc.getResourceDefinition().getName().displayValue,
                            tgtNodeNameRef,
                            single ? "copy" : "copies",
                            nodes,
                            single ? "satellite" : "satellites"
                        )
                    )
                    .setCorrection(
                        "Reconnect the " + (single ? "satellite" : "satellites") + " on " + nodes + "."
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

    /**
     * Creates the given resource (built by {@link #getSharedResourceCreationPojo}) on the given node,
     * reusing the data of its shared storage pool.
     *
     * @param allowDualActiveSharedRef see
     *     {@link CtrlRscCrtApiCallHandler#createResource(List, Resource.DiskfulBy, boolean, List, boolean, boolean)}
     */
    private Flux<ApiCallRc> createSharedRsc(
        Node node,
        ResourceWithPayloadApi createRscPojo,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef,
        boolean allowDualActiveSharedRef
    )
    {
        return freeCapacityFetcher.fetchThinFreeCapacities(Collections.singleton(node.getName()))
            .flatMapMany(
                // fetchThinFreeCapacities also updates the freeSpaceManager. we can safely ignore
                // the freeCapacities parameter here
                ignoredFreeCapacities -> scopeRunner.fluxInTransactionalScope(
                    "create resource",
                    lockGuardFactory.buildDeferred(
                        LockType.WRITE,
                        LockObj.NODES_MAP,
                        LockObj.RSC_DFN_MAP,
                        LockObj.STOR_POOL_DFN_MAP
                    ),
                    () -> ctrlRscCrtApiCallHandler.createResource(
                        Collections.singletonList(createRscPojo),
                        Resource.DiskfulBy.MAKE_AVAILABLE,
                        copyAllSnapsRef,
                        snapNamesToCopyRef,
                        false,
                        allowDualActiveSharedRef
                    )
                )
            );
    }

    /**
     * Validates that the shared resource of the given rsc-dfn may be activated on the migration source
     * and the target node at once. Only needed if the target resource has to be created or activated,
     * an already active target resource is handled by the regular noop path. If no shared resource is
     * active at all there is no migration source and therefore nothing to validate: the request is a
     * plain attach.
     */
    private void ensureSharedDualActiveSupported(
        ResourceDefinition rscDfn,
        @Nullable Resource rsc,
        Node node,
        @Nullable ResourceWithPayloadApi createRscPojo
    )
    {
        @Nullable Resource activeSharedRsc = getActiveSharedRsc(rscDfn, rsc, node, createRscPojo);
        if (activeSharedRsc != null &&
            (rsc == null ||
                (isFlagSet(rsc, Resource.Flags.INACTIVE) &&
                    !isFlagSet(rsc, Resource.Flags.INACTIVE_PERMANENTLY))))
        {
            liveMigrateHelper.ensureSharedDualActiveSupported(activeSharedRsc);
        }
    }

    /**
     * Decides how make-available with autoManageDualPrimary treats a target whose shared data another node has
     * active while the resource uses DRBD, which cannot use that data on two nodes at once. With DRBD the
     * migration source is the node using the resource, and the active copy can be idle: only if there is no
     * migration source and the active copy is neither in use nor open, the target takes the shared data over as
     * with a plain make-available. Otherwise a target that was not requested diskful becomes a DRBD diskless
     * peer, replacing its INACTIVE copy if it has one.
     *
     * @param rsc the existing target resource, or null if it has to be created
     * @param createRscPojo the creation data of the target resource if it reuses shared data (see
     *     {@link #getSharedResourceCreationPojo}), otherwise null
     *
     * @return {@link SharedDataHandling#REGULAR} if the target is not such a case or the special handling does
     *     not apply (no autoManageDualPrimary, or a diskful target that is still in use elsewhere)
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_EXISTS_LIVE_MIGRATE} if the migration source cannot be
     *     determined, see {@link CtrlRscLiveMigrateHelper#findMigrationSource}, or
     *     {@link ApiConsts#FAIL_NOT_CONNECTED} if the node with the active copy is offline and not evicted
     */
    private SharedDataHandling getSharedDataHandling(
        ResourceDefinition rscDfn,
        @Nullable Resource rsc,
        Node node,
        @Nullable ResourceWithPayloadApi createRscPojo,
        List<DeviceLayerKind> layerStack,
        String tgtNodeNameRef,
        boolean autoManageDualPrimaryRef,
        boolean diskfulRequestedRef
    )
    {
        SharedDataHandling handling = SharedDataHandling.REGULAR;
        boolean applies = autoManageDualPrimaryRef && layerStack.contains(DeviceLayerKind.DRBD) &&
            (rsc == null || !isFlagSet(rsc, Resource.Flags.INACTIVE_PERMANENTLY));
        @Nullable Resource activeSharedRsc = applies ? getActiveSharedRsc(rscDfn, rsc, node, createRscPojo) : null;
        if (activeSharedRsc != null)
        {
            ctrlRscActivateApiCallHandler.ensureActiveSharedNodeOnline(activeSharedRsc);
            if (liveMigrateHelper.findMigrationSource(rscDfn, tgtNodeNameRef) == null &&
                !isInUseOrOpen(activeSharedRsc))
            {
                handling = SharedDataHandling.TAKE_OVER;
            }
            else if (!diskfulRequestedRef)
            {
                handling = SharedDataHandling.DISKLESS_PEER;
            }
        }
        return handling;
    }

    /**
     * Checks the satellite state of the given resource. A resource whose state is not known counts as in use,
     * so that its shared data is never taken over from a node the controller cannot see.
     *
     * @return true if the resource is Primary or its device is open, or if its state is not known
     */
    private boolean isInUseOrOpen(Resource rsc)
    {
        @Nullable Boolean inUseOrOpen = null;
        @Nullable Peer peer = rsc.getNode().getPeer();
        if (peer != null)
        {
            try (LockGuard ignored = LockGuard.createLocked(peer.getSatelliteStateLock().readLock()))
            {
                inUseOrOpen = peer.getSatelliteState().getFromResource(
                    rsc.getResourceDefinition().getName(),
                    SatelliteResourceState::isInUseOrOpen
                );
            }
        }
        return inUseOrOpen == null || inUseOrOpen;
    }

    /**
     * Replaces the INACTIVE resource on the given node with a DRBD diskless resource. Deleting the INACTIVE
     * resource only removes the LINSTOR object, the shared data stays with the copy that has it active.
     */
    private Flux<ApiCallRc> replaceWithDisklessPeer(
        String nodeNameRef,
        ResourceDefinition rscDfn,
        List<DeviceLayerKind> layerStack,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef
    )
    {
        return ctrlRscDeleteApiCallHandler.deleteResource(nodeNameRef, rscDfn.getName().displayValue)
            .concatWith(
                placeAnywhere(
                    nodeNameRef,
                    rscDfn,
                    layerStack,
                    false,
                    drbdTcpPortsRef,
                    copyAllSnapsRef,
                    snapNamesToCopyRef
                )
            );
    }

    /**
     * Finds an active copy of the shared data the target resource uses or will reuse.
     *
     * @param rsc the existing target resource, or null if it has to be created
     * @param createRscPojo the creation data of the target resource if it reuses shared data (see
     *     {@link #getSharedResourceCreationPojo}), otherwise null
     *
     * @return another active resource in the same shared storage pool as the target, or null if there is
     *     none
     */
    private @Nullable Resource getActiveSharedRsc(
        ResourceDefinition rscDfn,
        @Nullable Resource rsc,
        Node node,
        @Nullable ResourceWithPayloadApi createRscPojo
    )
    {
        @Nullable Resource activeSharedRsc = null;
        if (rsc != null)
        {
            activeSharedRsc = getActiveRsc(rsc);
        }
        else if (createRscPojo != null)
        {
            activeSharedRsc = getActiveRsc(createRscPojo, node, rscDfn);
        }
        return activeSharedRsc;
    }

    /**
     * Determines the live-migration source (the node the resource is currently in use on) for the
     * DRBD-based dual-primary preparation.
     *
     * @return the source resource, or null if there is no migration to prepare (the resource is in use
     *     on the target node itself or not in use anywhere)
     */
    private @Nullable Resource findDualPrimaryMigrationSource(
        ResourceDefinition rscDfn,
        List<DeviceLayerKind> layerStack,
        String tgtNodeNameRef
    )
    {
        if (!layerStack.contains(DeviceLayerKind.DRBD))
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_INVLD_LAYER_STACK,
                    "auto_manage_dual_primary requires DRBD (or a shared storage pool)",
                    true
                )
            );
        }
        return liveMigrateHelper.findMigrationSource(rscDfn, tgtNodeNameRef);
    }

    /**
     * @param connectDeadlineRef when the wait for the target's connections after setting the props has to end, or
     *     null for {@link #CONNECT_TIMEOUT} from its start
     */
    private Flux<ApiCallRc> applyDualPrimaryProps(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef,
        @Nullable Instant connectDeadlineRef
    )
    {
        return scopeRunner.fluxInTransactionalScope(
            "Set dual-primary properties",
            lockGuardFactory.buildDeferred(
                LockType.WRITE,
                LockObj.NODES_MAP,
                LockObj.RSC_DFN_MAP
            ),
            () -> applyDualPrimaryPropsInTransaction(rscNameRef, srcNodeNameRef, tgtNodeNameRef, connectDeadlineRef)
        );
    }

    private Flux<ApiCallRc> applyDualPrimaryPropsInTransaction(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef,
        @Nullable Instant connectDeadlineRef
    )
    {
        Resource srcRsc = dataLoader.loadRsc(srcNodeNameRef, rscNameRef);
        Resource tgtRsc = dataLoader.loadRsc(tgtNodeNameRef, rscNameRef);
        ResourceDefinition rscDfn = srcRsc.getResourceDefinition();

        // on a re-apply the target may already be Primary, so a failed wait must not revert the props then
        boolean revertOnFailure = !liveMigrateHelper.ensureNoOtherMigrationPrepared(
            rscDfn,
            srcNodeNameRef,
            tgtNodeNameRef
        );

        ApiCallRcImpl responses = liveMigrateHelper.setDualPrimaryProps(srcRsc, tgtRsc);
        // without a diskful peer nothing is prepared and the target never gets UpToDate data, so a wait could only fail
        boolean waitForConnections = liveMigrateHelper.getMarker(
            rscDfn,
            InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE
        ) != null;

        ctrlTransactionHelper.commit();

        Flux<ApiCallRc> flux = Flux.<ApiCallRc>just(responses)
            .concatWith(
                stltUpdateCaller.updateSatellites(rscDfn, Flux.empty())
                    .transform(
                        updateResponses -> CtrlResponseUtils.combineResponses(
                            errorReporter,
                            updateResponses,
                            rscDfn.getName(),
                            "Updated DRBD net options for the live migration on {0}"
                        )
                    )
            );
        if (waitForConnections)
        {
            flux = flux.concatWith(
                waitConnected(rscNameRef, srcNodeNameRef, tgtNodeNameRef, revertOnFailure, connectDeadlineRef)
            );
        }
        return flux;
    }

    /**
     * The migration target is promoted right after make-available returns, while the migration source is still Primary.
     * DRBD refuses that promotion while the target is not connected to the source, unless both are diskless, and
     * when the source demotes, DRBD outdates the copies the source is connected to and the target is not, so wait
     * until the target is connected to the source and those copies. A plain attach keeps the behavior of the create
     * path, so a peer whose connection is down, for example while the link between two sites is down, does not make
     * every attach fail.
     *
     * @param revertOnFailureRef whether to revert the dual-primary props if the target does not connect, so a
     *     failed call does not leave two Primaries allowed. Otherwise the error names the command that does
     * @param deadlineRef when the wait has to end, or null for {@link #CONNECT_TIMEOUT} from its start
     */
    private Flux<ApiCallRc> waitConnected(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef,
        boolean revertOnFailureRef,
        @Nullable Instant deadlineRef
    )
    {
        return waitTgtConnected(rscNameRef, srcNodeNameRef, tgtNodeNameRef, deadlineRef)
            .onErrorResume(
                ApiRcException.class,
                exc -> revertOnFailureRef ?
                    revertDualPrimaryProps(rscNameRef, srcNodeNameRef, tgtNodeNameRef).concatWith(Flux.error(exc)) :
                    Flux.error(withUnmakeAvailableHint(exc, rscNameRef, tgtNodeNameRef))
            );
    }

    private Flux<ApiCallRc> waitTgtConnected(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef,
        @Nullable Instant deadlineRef
    )
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Wait until the live migration target is connected",
            lockGuardFactory.buildDeferred(LockType.READ, LockObj.NODES_MAP, LockObj.RSC_DFN_MAP),
            () -> waitConnectedInScope(rscNameRef, srcNodeNameRef, tgtNodeNameRef, deadlineRef)
        );
    }

    private Flux<ApiCallRc> waitConnectedInScope(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef,
        @Nullable Instant deadlineRef
    )
    {
        Flux<ApiCallRc> flux = Flux.empty();
        @Nullable Resource srcRsc = dataLoader.loadRscOrNull(srcNodeNameRef, rscNameRef);
        @Nullable Resource tgtRsc = dataLoader.loadRscOrNull(tgtNodeNameRef, rscNameRef);
        if (srcRsc != null && tgtRsc != null && DrbdLayerUtils.isAnyDrbdResourceExpected(tgtRsc))
        {
            Duration timeout = deadlineRef == null ? CONNECT_TIMEOUT : Duration.between(Instant.now(), deadlineRef);
            if (timeout.compareTo(MIN_CONNECT_TIMEOUT) < 0)
            {
                timeout = MIN_CONNECT_TIMEOUT;
            }
            flux = ctrlRscCrtApiHelper.waitMigrationTargetConnected(tgtRsc, srcRsc, timeout).flux();
        }
        return flux;
    }

    private Flux<ApiCallRc> revertDualPrimaryProps(String rscNameRef, String srcNodeNameRef, String tgtNodeNameRef)
    {
        return scopeRunner.fluxInTransactionalScope(
            "Revert dual-primary properties",
            lockGuardFactory.buildDeferred(LockType.WRITE, LockObj.NODES_MAP, LockObj.RSC_DFN_MAP),
            () -> revertDualPrimaryPropsInTransaction(rscNameRef, srcNodeNameRef, tgtNodeNameRef)
        );
    }

    private Flux<ApiCallRc> revertDualPrimaryPropsInTransaction(
        String rscNameRef,
        String srcNodeNameRef,
        String tgtNodeNameRef
    )
    {
        ResourceDefinition rscDfn = dataLoader.loadRscDfn(rscNameRef);
        @Nullable String markerSrc = liveMigrateHelper.getMarker(
            rscDfn,
            InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE
        );
        @Nullable String markerTgt = liveMigrateHelper.getMarker(
            rscDfn,
            InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE
        );
        ApiCallRcImpl responses = new ApiCallRcImpl();
        Flux<ApiCallRc> flux = Flux.<ApiCallRc>just(responses);
        // while waiting, the preparation can have been reverted and another migration prepared
        if (srcNodeNameRef.equalsIgnoreCase(markerSrc) && tgtNodeNameRef.equalsIgnoreCase(markerTgt))
        {
            responses.addEntry(
                "Reverted the live migration preparation of resource '" + rscNameRef + "' to node '" +
                    tgtNodeNameRef + "'",
                ApiConsts.MASK_INFO
            );
            boolean propsChanged = liveMigrateHelper.cleanupDualPrimaryProps(
                rscDfn,
                dataLoader.loadRscOrNull(tgtNodeNameRef, rscNameRef),
                responses
            );

            ctrlTransactionHelper.commit();

            if (propsChanged)
            {
                flux = flux.concatWith(
                    stltUpdateCaller.updateSatellites(rscDfn, Flux.empty())
                        .transform(
                            updateResponses -> CtrlResponseUtils.combineResponses(
                                errorReporter,
                                updateResponses,
                                rscDfn.getName(),
                                "Reverted live-migration DRBD net options on {0}"
                            )
                        )
                );
            }
        }
        else
        {
            responses.addEntry(
                "The live migration preparation of resource '" + rscNameRef + "' from node '" + srcNodeNameRef +
                    "' to node '" + tgtNodeNameRef + "' was changed by another request in the meantime, " +
                    "not reverting it",
                ApiConsts.MASK_INFO
            );
        }
        return flux;
    }

    private static ApiRcException withUnmakeAvailableHint(ApiRcException exc, String rscNameRef, String tgtNodeNameRef)
    {
        ApiCallRc.RcEntry entry = exc.getApiCallRc().get(0);
        return new ApiRcException(
            ApiCallRcImpl.entryBuilder(entry.getReturnCode(), entry.getMessage())
                .setCorrection(
                    entry.getCorrection() + ", or revert the live migration that an earlier call prepared with " +
                        "'unmake-available " + tgtNodeNameRef + " " + rscNameRef + "'"
                )
                .setSkipErrorReport(true)
                .build()
        );
    }

    private Flux<ApiCallRc> updateSatellitesForSharedTarget(ResourceDefinition rscDfn)
    {
        return stltUpdateCaller.updateSatellites(rscDfn, Flux.empty())
            .transform(
                updateResponses -> CtrlResponseUtils.combineResponses(
                    errorReporter,
                    updateResponses,
                    rscDfn.getName(),
                    "Prepared shared LV locks for the live migration on {0}"
                )
            );
    }

    private Flux<ApiCallRc> abortDeactivateOldRsc(Resource oldActiveRsc, @Nullable Resource newActiveRsc)
    {
        return scopeRunner.fluxInTransactionalScope(
            "Abort deactivate old rsc",
            lockGuardFactory.create()
                .read(LockObj.NODES_MAP)
                .write(LockObj.RSC_DFN_MAP)
                .buildDeferred(),
            () -> abortDeactivateOldRscInTransaction(oldActiveRsc, newActiveRsc)
        );
    }

    private Flux<ApiCallRc> abortDeactivateOldRscInTransaction(
        Resource oldActiveRscRef,
        @Nullable Resource newActiveRscRef
    )
    {
        Flux<ApiCallRc> flux = Flux.empty();
        if (newActiveRscRef == null || isFlagSet(newActiveRscRef, Resource.Flags.INACTIVE))
        {
            flux = ctrlRscActivateApiCallHandler.activateRsc(
                oldActiveRscRef.getNode().getName().displayValue,
                oldActiveRscRef.getResourceDefinition().getName().displayValue
            );
        }
        return flux;
    }

    private boolean hasExternalLocking(Resource rsc)
    {
        boolean extLocking = false;
        for (StorPool sp : LayerVlmUtils.getStorPools(rsc))
        {
            if (sp.isExternalLocking())
            {
                extLocking = true;
                break;
            }
        }
        return extLocking;
    }

    private @Nullable Resource getActiveRsc(Resource myRsc)
    {
        Resource activeRsc = null;
        TreeSet<Resource> sharedResources = sharedRscMgr.getSharedResources(myRsc);
        for (Resource rsc : sharedResources)
        {
            if (!myRsc.equals(rsc) && !rsc.getStateFlags().isSet(Resource.Flags.INACTIVE))
            {
                activeRsc = rsc;
                break;
            }
        }
        return activeRsc;
    }

    private @Nullable Resource getActiveRsc(ResourceWithPayloadApi rscToCreate, Node node, ResourceDefinition rscDfn)
    {
        Resource activeRsc = null;
        Set<SharedStorPoolName> sharedSpNames = getSharedSpNamesByRscCreateApi(rscToCreate, node, rscDfn);
        TreeSet<Resource> sharedResources = sharedRscMgr.getSharedResources(sharedSpNames, rscDfn);
        for (Resource rsc : sharedResources)
        {
            if (!rsc.getStateFlags().isSet(Resource.Flags.INACTIVE))
            {
                activeRsc = rsc;
                break;
            }
        }
        return activeRsc;
    }

    private HashSet<SharedStorPoolName> getSharedSpNamesByRscCreateApi(
        ResourceWithPayloadApi rscToCreateRef,
        Node node,
        ResourceDefinition rscDfn
    )
    {
        HashSet<SharedStorPoolName> ret = new HashSet<>();
        try
        {
            Set<String> storPoolNames = new HashSet<>();

            for (VolumeApi vlmApi : rscToCreateRef.getRscApi().getVlmList())
            {
                List<Map<String, String>> prioMaps = new ArrayList<>();
                prioMaps.add(vlmApi.getVlmProps());
                prioMaps.add(rscToCreateRef.getRscApi().getProps());
                prioMaps.add(
                    rscDfn.getVolumeDfn(
                        LinstorParsingUtils.asVlmNr(vlmApi.getVlmNr())
                    )
                        .getProps().map()
                );
                prioMaps.add(rscDfn.getProps().map());
                prioMaps.add(rscDfn.getResourceGroup().getProps().map());
                prioMaps.add(node.getProps().map());

                String poolName = get(prioMaps, ApiConsts.KEY_STOR_POOL_NAME);

                if (poolName != null)
                {
                    storPoolNames.add(poolName);
                }

                String drbdMetaStorPoolName = get(prioMaps, ApiConsts.KEY_STOR_POOL_DRBD_META_NAME);
                if (drbdMetaStorPoolName != null)
                {
                    storPoolNames.add(drbdMetaStorPoolName);
                }
            }

            for (String storPoolName : storPoolNames)
            {
                StorPool sp = node.getStorPool(new StorPoolName(storPoolName));
                ret.add(sp.getSharedStorPoolName());
            }
        }
        catch (InvalidNameException exc)
        {
            throw new ImplementationError(exc);
        }
        return ret;
    }

    private @Nullable String get(List<Map<String, String>> prioMapsRef, String key)
    {
        String value = null;
        for (Map<String, String> map : prioMapsRef)
        {
            value = map.get(key);
            if (value != null)
            {
                break;
            }
        }
        return value;
    }

    private void setFlag(Resource rsc, Flags... flags)
    {
        try
        {
            rsc.getStateFlags().enableFlags(flags);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
    }

    private Flux<ApiCallRc> placeAnywhere(
        String nodeNameRef,
        ResourceDefinition rscDfnRef,
        List<DeviceLayerKind> layerStackRef,
        boolean diskfulRef,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef
    )
    {
        ResponseContext context = makeContext(nodeNameRef, rscDfnRef.getName().displayValue);

        return scopeRunner.fluxInTransactionalScope(
            "Place anywhere on node",
            lockGuardFactory.buildDeferred(
                LockType.WRITE,
                LockObj.NODES_MAP,
                LockObj.RSC_DFN_MAP,
                LockObj.STOR_POOL_DFN_MAP
            ),
            () -> placeAnywhereInTransaction(
                nodeNameRef,
                rscDfnRef,
                layerStackRef,
                diskfulRef,
                drbdTcpPortsRef,
                copyAllSnapsRef,
                snapNamesToCopyRef
            )
        )
            .transform(responses -> responseConverter.reportingExceptions(context, responses));
    }

    private Flux<ApiCallRc> placeAnywhereInTransaction(
        String nodeNameRef,
        ResourceDefinition rscDfn,
        List<DeviceLayerKind> layerStack,
        boolean diskfulRef,
        @Nullable List<Integer> drbdTcpPortsRef,
        boolean copyAllSnapsRef,
        List<String> snapNamesToCopyRef
    )
    {
        AutoSelectFilterPojo autoSelect = null;
        long rscFlags = 0;
        boolean disklessForErrorMsg = false;

        if (layerStack.contains(DeviceLayerKind.DRBD))
        {
            if (!diskfulRef && hasDrbdDiskfulPeer(rscDfn))
            {
                errorReporter.logTrace("Searching diskless storage pool for DRBD resource");
                // we can create a DRBD diskless resource
                autoSelect = createAutoSelectConfig(
                    nodeNameRef,
                    layerStack,
                    Resource.Flags.DRBD_DISKLESS
                );

                rscFlags = Resource.Flags.DRBD_DISKLESS.flagValue;
                disklessForErrorMsg = true;
            }
            else
            {
                /*
                 * No diskful peer (or forced diskful). "make resource available" is interpreted in this case as
                 * creating the first diskful resource. However, this might still mean that other layers like NVMe are
                 * involved
                 */
                if (layerStack.contains(DeviceLayerKind.NVME))
                {
                    if (hasNvmeTarget(rscDfn))
                    {
                        errorReporter.logTrace(
                            "Searching diskless storage pool for DRBD over NVME (initiator) resource"
                        );
                        // we want to connect as initiator
                        autoSelect = createAutoSelectConfig(
                            nodeNameRef,
                            layerStack,
                            Resource.Flags.NVME_INITIATOR
                        );
                        rscFlags = Resource.Flags.NVME_INITIATOR.flagValue;
                        disklessForErrorMsg = true;
                    }
                }
                else
                {
                    Node node = dataLoader.loadNode(nodeNameRef);
                    boolean isEbsInitSupported;
                    boolean hasEbsTargetWithoutInit = false;
                    isEbsInitSupported = node.getPeer().getExtToolsManager()
                        .isProviderSupported(DeviceProviderKind.EBS_INIT);
                    if (isEbsInitSupported)
                    {
                        String nodeName = node.getName().displayValue;
                        Iterator<StorPool> spIt = node.iterateStorPools();
                        while (spIt.hasNext() && !hasEbsTargetWithoutInit)
                        {
                            StorPool sp = spIt.next();
                            if (sp.getDeviceProviderKind().equals(DeviceProviderKind.EBS_INIT))
                            {
                                String az = RscStorageLayerHelper.getAvailabilityZone(remoteMap, sp);
                                Resource targetEbsResource = RscStorageLayerHelper.findTargetEbsResource(
                                    remoteMap,
                                    rscDfn,
                                    az,
                                    nodeName
                                );
                                hasEbsTargetWithoutInit = targetEbsResource != null;
                            }
                        }
                    }
                    if (hasEbsTargetWithoutInit)
                    {
                        errorReporter.logTrace(
                            "Searching diskless storage pool for DRBD over EBS (initiator) resource"
                        );
                        // we want to connect as initiator
                        autoSelect = createAutoSelectConfig(
                            nodeNameRef,
                            layerStack,
                            Resource.Flags.EBS_INITIATOR
                        );
                        rscFlags = Resource.Flags.EBS_INITIATOR.flagValue;
                        disklessForErrorMsg = true;
                    }
                    else
                    {
                        errorReporter.logTrace("Searching diskful storage pool for DRBD resource");
                        // default diskful DRBD setup with the given layers
                        autoSelect = createAutoSelectConfig(nodeNameRef, layerStack, null);
                        rscFlags = 0;
                        disklessForErrorMsg = false;
                    }
                }
            }
        }

        if (autoSelect == null)
        {
            // TODO: this will change once shared SP is merged into master

            // default diskful setup with the given layers
            autoSelect = createAutoSelectConfig(nodeNameRef, layerStack, null);
            rscFlags = 0;
            disklessForErrorMsg = false;
        }

        @Nullable Set<StorPool> storPoolSet = autoplacer.autoPlace(
            AutoSelectFilterPojo.merge(
                autoSelect,
                rscDfn.getResourceGroup().getAutoPlaceConfig().getApiData()
            ),
            rscDfn,
            CtrlRscAutoPlaceApiCallHandler.calculateResourceDefinitionSize(rscDfn)
        );

        @Nullable StorPool sp = getStorPoolOrNull(storPoolSet);
        if (sp == null)
        {
            // if diskless assignment, run autoplacer again without resource group restrictions
            if (disklessForErrorMsg)
            {
                storPoolSet = autoplacer.autoPlace(
                    autoSelect,
                    rscDfn,
                    CtrlRscAutoPlaceApiCallHandler.calculateResourceDefinitionSize(rscDfn)
                );
                sp = getStorPoolOrNull(storPoolSet);
            }

            if (sp == null)
            {
                throw failNoStorPoolFound(nodeNameRef, disklessForErrorMsg);
            }
        }
        ResourceWithPayloadPojo createRscPojo = new ResourceWithPayloadPojo(
            new RscPojo(
                rscDfn.getName().displayValue,
                nodeNameRef,
                rscFlags,
                Collections.singletonMap(
                    ApiConsts.KEY_STOR_POOL_NAME,
                    sp.getName().displayValue
                )
            ),
            layerStack.stream().map(DeviceLayerKind::name).collect(Collectors.toList()),
            null,
            autoSelect.getDrbdPortCount(),
            drbdTcpPortsRef,
            // rscs via make-available are always treated as drbd-clients (unless the given SP is diskful, but that is
            // handled in the createResource ACH)
            true
        );
        ctrlTransactionHelper.commit();
        return ctrlRscCrtApiCallHandler.createResource(
            Collections.singletonList(createRscPojo),
            Resource.DiskfulBy.MAKE_AVAILABLE,
            copyAllSnapsRef,
            snapNamesToCopyRef,
            false
        );
    }

    private boolean hasDrbdDiskfulPeer(ResourceDefinition rscDfnRef)
    {
        boolean ret;
        ret = !ResourceUtils.filterResourcesDrbdDiskfulActive(rscDfnRef).isEmpty();
        return ret;
    }

    private boolean hasNvmeTarget(ResourceDefinition rscDfnRef)
    {
        return hasPeerWithoutFlag(rscDfnRef, Resource.Flags.NVME_INITIATOR);
    }

    private boolean hasPeerWithoutFlag(ResourceDefinition rscDfn, Resource.Flags flag)
    {
        Iterator<Resource> rscIt = getRscIter(rscDfn);
        boolean foundPeer = false;
        while (rscIt.hasNext())
        {
            Resource peerRsc = rscIt.next();
            if (!isFlagSet(peerRsc, flag))
            {
                foundPeer = true;
                break;
            }
        }
        return foundPeer;
    }

    private @Nullable ResourceWithPayloadApi getSharedResourceCreationPojo(
        ResourceDefinition rscDfnRef,
        Node nodeRef
    )
    {
        @Nullable ResourceWithPayloadApi ret = null;
        // build Map<SharedStorPoolName, StorPool> of current node
        Map<SharedStorPoolName, StorPool> nodeStorPoolMap = new HashMap<>();
        {
            Iterator<StorPool> spIt = nodeRef.iterateStorPools();
            while (spIt.hasNext())
            {
                StorPool sp = spIt.next();
                nodeStorPoolMap.put(sp.getSharedStorPoolName(), sp);
            }
        }

        Iterator<Resource> rscIt = rscDfnRef.iterateResource();
        while (rscIt.hasNext() && ret == null)
        {
            Resource rsc = rscIt.next();
            boolean allVolumesShared = true;
            Iterator<Volume> vlmsIt = rsc.iterateVolumes();

            List<VolumeApi> vlmApiList = new ArrayList<>();

            while (vlmsIt.hasNext() && allVolumesShared)
            {
                Volume vlm = vlmsIt.next();

                Map<String, StorPool> storPoolMap = LayerVlmUtils.getStorPoolMap(vlm);

                // we need to ensure DATA and (if exists) DRBD_META paths are shared. the other storage pools can be
                // recreated

                StorPool dataSp = storPoolMap.get(RscLayerSuffixes.SUFFIX_DATA);
                StorPool drbdMetaSp = storPoolMap.get(RscLayerSuffixes.SUFFIX_DRBD_META);

                StorPool sharedDataSpFromNode = nodeStorPoolMap.get(dataSp.getSharedStorPoolName());
                StorPool sharedDrbdMetaSpFromNode = null;
                if (drbdMetaSp != null)
                {
                    sharedDrbdMetaSpFromNode = nodeStorPoolMap.get(drbdMetaSp.getSharedStorPoolName());
                }

                Map<String, String> vlmsProps = new HashMap<>();
                if (sharedDataSpFromNode != null)
                {
                    vlmsProps.put(
                        ApiConsts.KEY_STOR_POOL_NAME,
                        sharedDataSpFromNode.getName().displayValue
                    );
                    if (drbdMetaSp != null)
                    {
                        if (sharedDrbdMetaSpFromNode != null)
                        {
                            vlmsProps.put(
                                ApiConsts.KEY_STOR_POOL_DRBD_META_NAME,
                                sharedDrbdMetaSpFromNode.getName().displayValue
                            );
                        }
                        else
                        {
                            allVolumesShared = false;
                        }
                    }
                }
                else
                {
                    allVolumesShared = false;
                }
                if (allVolumesShared)
                {
                    vlmApiList.add(
                        new VlmPojo(
                            null,
                            null,
                            null,
                            vlm.getVolumeNumber().value,
                            0,
                            vlmsProps,
                            Optional.empty(),
                            Optional.empty(),
                            null,
                            null,
                            null,
                            null
                        )
                    );
                }
            }
            if (allVolumesShared)
            {
                Integer nodeId = null;
                {
                    Set<AbsRscLayerObject<Resource>> drbdRscData = LayerRscUtils.getRscDataByLayer(
                        rsc.getLayerData(),
                        DeviceLayerKind.DRBD
                    );
                    if (drbdRscData.size() == 1)
                    {
                        nodeId = ((DrbdRscData<Resource>) drbdRscData.iterator().next()).getNodeId().value;
                    }
                    else if (drbdRscData.size() > 1)
                    {
                        throw new ImplementationError("Unexpected drbdRscData count: " + drbdRscData.size());
                    }
                }
                ret = new ResourceWithPayloadPojo(
                    new RscPojo(
                        rscDfnRef.getName().displayValue,
                        nodeRef.getName().displayValue,
                        null,
                        null,
                        null,
                        0L,
                        Collections.emptyMap(),
                        vlmApiList,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null
                    ),
                    LayerRscUtils.getLayerStack(rsc).stream()
                        .map(DeviceLayerKind::name).collect(Collectors.toList()),
                    nodeId,
                    null,
                    null,
                    // rscs via make-available are always treated as drbd-clients, unless they are shared-resources
                    // in that case they should not be diskless at all, but shared diskful (regardless if DRBD is
                    // used or not)
                    null
                );
            }
        }
        return ret;
    }

    /**
     * Copies the given creation pojo (as built by {@link #getSharedResourceCreationPojo}) with the
     * given resource init flag additionally set, since the flags of a {@link RscPojo} are immutable.
     */
    private ResourceWithPayloadApi withAdditionalInitFlags(
        ResourceWithPayloadApi createRscPojoRef,
        Resource.Flags flagRef
    )
    {
        ResourceApi rscApi = createRscPojoRef.getRscApi();
        return new ResourceWithPayloadPojo(
            new RscPojo(
                rscApi.getName(),
                rscApi.getNodeName(),
                rscApi.getNodeUuid(),
                null,
                rscApi.getUuid(),
                rscApi.getFlags() | flagRef.flagValue,
                rscApi.getProps(),
                new ArrayList<>(rscApi.getVlmList()),
                null,
                null,
                null,
                null,
                rscApi.getLayerData(),
                rscApi.getCreateTimestamp().orElse(null),
                rscApi.getEffectivePropsPojo()
            ),
            createRscPojoRef.getLayerStack(),
            createRscPojoRef.getDrbdNodeId(),
            createRscPojoRef.getPortCount(),
            createRscPojoRef.getPorts(),
            createRscPojoRef.isDrbdClient()
        );
    }

    private AutoSelectFilterPojo createAutoSelectConfig(
        String nodeName,
        List<DeviceLayerKind> layerStack,
        @Nullable Resource.Flags disklessFlag
    )
    {
        return new AutoSelectFilterBuilder()
            .setPlaceCount(0)
            .setAdditionalPlaceCount(1)
            .setNodeNameList(Collections.singletonList(nodeName))
            .setLayerStackList(layerStack)
            .setDisklessType(disklessFlag == null ? null : disklessFlag.name())
            .build();
    }

    static @Nullable StorPool getStorPoolOrNull(@Nullable Set<StorPool> storPoolSetRef)
    {
        if (storPoolSetRef == null)
        {
            return null;
        }
        if (storPoolSetRef.isEmpty())
        {
            return null;
        }
        if (storPoolSetRef.size() != 1)
        {
            throw new ImplementationError(
                "Only one storPool expected. got: " + storPoolSetRef.size() + ". " + storPoolSetRef
            );
        }
        return storPoolSetRef.iterator().next();
    }

    static StorPool getStorPoolOrFail(@Nullable Set<StorPool> storPoolSetRef, String nodeName, boolean diskless)
    {
        @Nullable StorPool sp = getStorPoolOrNull(storPoolSetRef);
        if (sp == null)
        {
            throw failNoStorPoolFound(nodeName, diskless);
        }
        return sp;
    }

    static ApiRcException failNoStorPoolFound(String nodeName, boolean diskless)
    {
        return new ApiRcException(
            ApiCallRcImpl.simpleEntry(
                ApiConsts.FAIL_NOT_FOUND_STOR_POOL,
                "Autoplacer could not find " + (diskless ? "diskless" : "diskful") + " stor pool " +
                    (nodeName == null ? "" : "on node " + nodeName) +
                    " matching resource-groups autoplace-settings",
                    true
            )
        );
    }

    private List<DeviceLayerKind> getDeployedLayerStack(Resource rscRef)
    {
        List<DeviceLayerKind> layerStack;
        layerStack = LayerRscUtils.getLayerStack(rscRef);
        return layerStack;
    }

    private List<DeviceLayerKind> getLayerStack(@Nullable List<String> layerStackStr, ResourceDefinition rscDfnRef)
    {
        List<DeviceLayerKind> layerStack;
        if (layerStackStr == null || layerStackStr.isEmpty())
        {
            layerStack = rscDfnRef.getLayerStack();
        }
        else
        {
            layerStack = LinstorParsingUtils.asDeviceLayerKind(layerStackStr);
        }

        if (layerStack.isEmpty())
        {
            layerStack = Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE);
        }
        return layerStack;
    }

    private Iterator<Resource> getRscIter(ResourceDefinition rscDfnRef)
    {
        Iterator<Resource> rscIt;
        rscIt = rscDfnRef.iterateResource();
        return rscIt;
    }

    private boolean isFlagSet(Resource rsc, Resource.Flags... flags)
    {
        boolean isSet;
        isSet = rsc.getStateFlags().isSet(flags);
        return isSet;
    }

    private boolean isAnyFlagSet(Resource rsc, Resource.Flags... flags)
    {
        boolean isSet;
        isSet = rsc.getStateFlags().isSomeSet(flags);
        return isSet;
    }

    private void unsetFlag(Resource rsc, Resource.Flags... flags)
    {
        try
        {
            rsc.getStateFlags().disableFlags(flags);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }

    }

    private void unsetFlag(Volume vlm, Volume.Flags... flags)
    {
        try
        {
            vlm.getFlags().disableFlags(flags);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
    }

    private ResponseContext makeContext(String nodeName, String rscName)
    {
        Map<String, String> objRefs = new TreeMap<>();
        objRefs.put(ApiConsts.KEY_NODE, nodeName);
        objRefs.put(ApiConsts.KEY_RSC_DFN, rscName);

        return new ResponseContext(
            ApiOperation.makeRegisterOperation(),
            "Node: " + nodeName + ", Resource: '" + rscName + "'",
            "resource '" + rscName + "' on node " + nodeName + "",
            ApiConsts.MASK_RSC,
            objRefs
        );
    }

    /**
     * How make-available with autoManageDualPrimary treats a target whose shared data another node has active
     * while the resource uses DRBD, see {@link #getSharedDataHandling}.
     */
    private enum SharedDataHandling
    {
        /** Not such a target, the regular make-available paths decide */
        REGULAR,
        /** Nobody uses the shared data: plain make-available, the target takes the shared data over */
        TAKE_OVER,
        /** The shared data is in use: the target becomes a DRBD diskless peer, replacing its INACTIVE copy */
        DISKLESS_PEER
    }

    /**
     * Result of the autoManageDualPrimary validations: whether the dual-primary window is managed via
     * DRBD net options (in contrast to a dual-active shared resource) and if so, the migration-source
     * resource (null if there is no migration to prepare).
     */
    private static class DualPrimaryPrep
    {
        private final boolean drbdMode;
        private final @Nullable Resource migrationSrcRsc;
        // set by setDualPrimaryPropsBeforeActivation before the activation, read by the steps after it
        private boolean propsSetBeforeActivation;
        private boolean revertOnFailure;
        private boolean waitForConnections;

        DualPrimaryPrep(boolean drbdModeRef, @Nullable Resource migrationSrcRscRef)
        {
            drbdMode = drbdModeRef;
            migrationSrcRsc = migrationSrcRscRef;
        }
    }
}
