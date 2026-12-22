package com.linbit.linstor.tasks;

import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.ApiModule;
import com.linbit.linstor.api.LinStorScope;
import com.linbit.linstor.api.pojo.AutoSelectFilterPojo;
import com.linbit.linstor.api.pojo.builder.AutoSelectFilterBuilder;
import com.linbit.linstor.core.BackgroundRunner;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscDeleteApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscToggleDiskApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscToggleDiskApiCallHandler.ToggleOp;
import com.linbit.linstor.core.apicallhandler.controller.autoplacer.AutoUnplacer;
import com.linbit.linstor.core.apicallhandler.controller.autoplacer.Autoplacer;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.repository.ResourceDefinitionRepository;
import com.linbit.linstor.core.repository.SystemConfRepository;
import com.linbit.linstor.event.EventWaiter;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.logging.LogIdContext;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.netcom.PeerNotConnectedException;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.utils.LayerUtils;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.locks.LockGuardFactory.LockType;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

@Singleton
public class AutoDiskfulTask implements TaskScheduleService.Task
{
    private static final long MINUTES_TO_MS = 1000 * 60L;
    /** Value of {@link ApiConsts#KEY_DRBD_AUTO_DISKFUL} that disables auto-diskful regardless of higher levels */
    static final long AUTO_DISKFUL_DISABLED = -1;

    private static final long TASK_TIMEOUT = 10_000;

    private static final HashSet<String> DO_NOT_CLEANUP_TYPES = new HashSet<>();

    private final ErrorReporter errorReporter;
    private final CtrlRscToggleDiskApiCallHandler toggleDisklHandler;
    private final Autoplacer autoplacer;
    private final AutoUnplacer autoUnplacer;
    private final SystemConfRepository systemConfRepository;
    private final ResourceDefinitionRepository rscDfnRepo;

    private final SortedSet<AutoDiskfulConfig> configSet = new TreeSet<>();
    /*
     * Keyed by node and resource name rather than by Resource: a Resource deleted while queued must stay
     * comparable, otherwise every later lookup throws AccessToDeletedDataException and the task stops for good.
     */
    private final TreeMap<Resource.ResourceKey, AutoDiskfulConfig> configSetByRsc = new TreeMap<>();

    private final LinStorScope linstorScope;

    private final BackgroundRunner backgroundRunner;
    private final ResourceStateEvent resourceStateEvent;
    private final EventWaiter eventWaiter;
    private final ScopeRunner scopeRunner;
    private final LockGuardFactory lockGuardFactory;
    private final CtrlRscDeleteApiCallHandler rscDeleteApiCallHandler;


    static
    {
        DO_NOT_CLEANUP_TYPES.add(Resource.DiskfulBy.USER.getValue());
        DO_NOT_CLEANUP_TYPES.add(Resource.DiskfulBy.AUTO_PLACER.getValue());
    }

    @Inject
    public AutoDiskfulTask(
        ErrorReporter errorReporterRef,
        CtrlRscToggleDiskApiCallHandler toggleDisklHandlerRef,
        SystemConfRepository systemConfRepositoryRef,
        ResourceDefinitionRepository rscDfnRepoRef,
        Autoplacer autoplacerRef,
        AutoUnplacer autoUnplacerRef,
        LinStorScope linstorScopeRef,
        BackgroundRunner backgroundRunnerRef,
        ResourceStateEvent resourceStateEventRef,
        EventWaiter eventWaiterRef,
        ScopeRunner scopeRunnerRef,
        LockGuardFactory lockGuardFactoryRef,
        CtrlRscDeleteApiCallHandler rscDeleteApiCallHandlerRef
    )
    {
        errorReporter = errorReporterRef;
        toggleDisklHandler = toggleDisklHandlerRef;
        systemConfRepository = systemConfRepositoryRef;
        rscDfnRepo = rscDfnRepoRef;
        autoplacer = autoplacerRef;
        autoUnplacer = autoUnplacerRef;
        linstorScope = linstorScopeRef;
        backgroundRunner = backgroundRunnerRef;
        resourceStateEvent = resourceStateEventRef;
        eventWaiter = eventWaiterRef;
        scopeRunner = scopeRunnerRef;
        lockGuardFactory = lockGuardFactoryRef;
        rscDeleteApiCallHandler = rscDeleteApiCallHandlerRef;
    }

    /**
     * Checks the {@link PriorityProps} of {@link Resource}, {@link Node}, {@link ResourceDefinition},
     * {@link ResourceGroup} and Controller (in this order) whether or not the
     * {@link ApiConsts#NAMESPC_DRBD_OPTIONS}/{@link ApiConsts#KEY_DRBD_AUTO_DISKFUL} is set.
     *
     * If the property is set, a new autoDiskfull entry is created or the existing updated.
     * If the property is not set or set to {@value #AUTO_DISKFUL_DISABLED} on the first level that has it, the existing
     * entry will be deleted.
     *
     */
    public void update(Resource rsc)
    {
        if (LayerUtils.hasLayer(rsc.getLayerData(), DeviceLayerKind.DRBD))
        {
            if (rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS))
            {
                @Nullable String autoDiskful = getPrioProps(rsc)
                    .getProp(ApiConsts.KEY_DRBD_AUTO_DISKFUL, ApiConsts.NAMESPC_DRBD_OPTIONS);
                @Nullable SatelliteResourceState rscStates = rsc.getNode().getPeer()
                        .getSatelliteState().getResourceStates().get(rsc.getResourceDefinition().getName());
                @Nullable Boolean isPrimary = rscStates != null ? rscStates.isInUse() : null;

                @Nullable Long toggleDiskAfter = isPrimary != null && isPrimary ?
                    getToggleDiskAfterMs(autoDiskful) :
                    null;
                Resource.ResourceKey rscKey = new Resource.ResourceKey(rsc);
                synchronized (configSet)
                {
                    AutoDiskfulConfig cfg = configSetByRsc.get(rscKey);
                    if (toggleDiskAfter == null)
                    {
                        if (cfg != null)
                        {
                            configSet.remove(cfg);
                            configSetByRsc.remove(rscKey);
                            errorReporter.logTrace(
                                "Removed %s to autoDiskfulTask",
                                CtrlRscApiCallHandler.getRscDescription(rsc)
                            );
                        }
                    }
                    else
                    {
                        if (cfg != null)
                        {
                            /*
                             * changing toggleDiskAfter might change the configSet's order.
                             * To force the TreeSet to reorder, we need to remove and re-add the object
                             */
                            configSet.remove(cfg);
                            cfg.toggleDiskAfter = toggleDiskAfter;
                            configSet.add(cfg);
                            // no need to update configSetByRsc, as resource did not change
                            errorReporter.logTrace(
                                "Updated %s to autoDiskfulTask in %dms",
                                CtrlRscApiCallHandler.getRscDescription(rsc),
                                (cfg.disklessPrimarySince + toggleDiskAfter) - System.currentTimeMillis()
                            );
                        }
                        else
                        {
                            cfg = new AutoDiskfulConfig(System.currentTimeMillis(), rsc, toggleDiskAfter);
                            configSet.add(cfg);
                            configSetByRsc.put(rscKey, cfg);
                            errorReporter.logTrace(
                                "Added %s to autoDiskfulTask in %dms",
                                CtrlRscApiCallHandler.getRscDescription(rsc),
                                toggleDiskAfter
                            );
                        }
                    }
                }
            }
            else
            {
                // make sure to delete the no-longer diskless resource if we had it in our sets
                synchronized (configSet)
                {
                    AutoDiskfulConfig cfg = configSetByRsc.remove(new Resource.ResourceKey(rsc));
                    if (cfg != null)
                    {
                        configSet.remove(cfg);
                    }
                }
            }
        }
        else
        {
            errorReporter.logTrace(
                "Ignoring %s for autoDiskfulTask as it does not contain DRBD layer",
                CtrlRscApiCallHandler.getRscDescription(rsc)
            );
        }
    }

    /**
     * Converts the value of {@link ApiConsts#KEY_DRBD_AUTO_DISKFUL} (in minutes) to milliseconds.
     *
     * @return the time in ms after which a diskless primary is made diskful, or null if the property is not set or
     *     auto-diskful is disabled
     */
    static @Nullable Long getToggleDiskAfterMs(@Nullable String autoDiskfulMinutes)
    {
        @Nullable Long ret = null;
        if (autoDiskfulMinutes != null)
        {
            long minutes = Long.parseLong(autoDiskfulMinutes);
            if (minutes != AUTO_DISKFUL_DISABLED)
            {
                ret = minutes * MINUTES_TO_MS;
            }
        }
        return ret;
    }

    private PriorityProps getPrioProps(Resource rsc)
    {
        return new PriorityProps(
            rsc.getProps(),
            rsc.getNode().getProps(),
            rsc.getResourceDefinition().getProps(),
            rsc.getResourceDefinition().getResourceGroup().getProps(),
            // TODO: we should really either unify these props or start working on the generated version...
            systemConfRepository.getStltConfForView(),
            systemConfRepository.getCtrlConfForView()
        );
    }

    public void update(Node node)
    {
        node.streamResources()
            .forEach(this::update);
    }

    public void update(ResourceDefinition rscDfn)
    {
        rscDfn.streamResource()
            .forEach(this::update);
    }

    public void update(ResourceGroup rscGrp)
    {
        rscGrp.getRscDfns().stream().flatMap(ResourceDefinition::streamResource)
            .forEach(this::update);
    }

    /**
     * Updates ALL resources (controller-level update)
     */
    public void update()
    {
        rscDfnRepo.getMapForView().values().stream().flatMap(ResourceDefinition::streamResource)
            .forEach(this::update);
    }

    @Override
    public long run(long scheduleAt)
    {
        long nextRunIn = TASK_TIMEOUT;
        ArrayList<AutoDiskfulConfig> cfgsToExecute = new ArrayList<>();
        synchronized (configSet)
        {
            long now = System.currentTimeMillis();
            Iterator<AutoDiskfulConfig> cfgIt = configSet.iterator();
            while (cfgIt.hasNext())
            {
                AutoDiskfulConfig cfg = cfgIt.next();
                long toggleDiskAt = cfg.disklessPrimarySince + cfg.toggleDiskAfter;
                if (toggleDiskAt <= now)
                {
                    cfgsToExecute.add(cfg);
                    configSetByRsc.remove(cfg.rscKey);
                    cfgIt.remove();
                }
                else
                {
                    nextRunIn = toggleDiskAt - now;
                    break;
                }
            }
        }

        for (AutoDiskfulConfig cfg : cfgsToExecute)
        {
            Resource rsc = cfg.rsc;
            if (rsc.isDeleted())
            {
                errorReporter.logTrace("Skipping %s for autoDiskfulTask as it was deleted", cfg.rscKey);
                continue;
            }
            StateFlags<Resource.Flags> rscFlags = rsc.getStateFlags();
            if (
                rscFlags.isSet(Resource.Flags.DRBD_DISKLESS) &&
                    !rscFlags.isSet(Resource.Flags.DISK_ADD_REQUESTED) &&
                    !rscFlags.isSet(Resource.Flags.DISK_ADDING)
            )
            {
                @Nullable Set<StorPool> autoPlace;
                try (LinStorScope.ScopeAutoCloseable close = linstorScope.enter())
                {
                    ResourceDefinition rscDfn = rsc.getResourceDefinition();
                    long sizeInKib = getSize(rscDfn);


                    autoPlace = autoplacer.autoPlace(
                        AutoSelectFilterPojo.merge(
                            new AutoSelectFilterBuilder()
                                .setPlaceCount(1)
                                .setNodeNameList(Collections.singletonList(rsc.getNode().getName().displayValue))
                                .setSkipAlreadyPlacedOnNodeNamesCheck(
                                    rscDfn.streamResource()
                                        .map(tmpRsc -> tmpRsc.getNode().getName().displayValue)
                                        .collect(Collectors.toList())
                                )
                                .build(),
                            rscDfn.getResourceGroup().getAutoPlaceConfig().getApiData()
                        ),
                        rscDfn,
                        sizeInKib
                    );
                }
                // need to exit scope here to ensure the following subscribe does not try to use the same scope

                if (autoPlace == null || autoPlace.isEmpty())
                {
                    errorReporter.logError(
                        "Failed to automatically make %s diskful as autoplacer failed to find suitable " +
                            "storage pool",
                        CtrlRscApiCallHandler.getRscDescription(rsc)
                    );
                }
                else
                {
                    String storPoolNameStr = autoPlace.iterator().next().getName().displayValue;
                    toggleDisklHandler.resourceToggleDisk(
                        rsc.getNode().getName().displayValue,
                        rsc.getResourceDefinition().getName().displayValue,
                        storPoolNameStr,
                        null,
                        null, // TODO: could be a bad idea if not all layers from peer-resources are supported by
                              // the local node...
                        ToggleOp.INTO_DRBD_DISKFUL,
                        Resource.DiskfulBy.AUTO_DISKFUL
                    )
                        .concatWith(removeExcessFlux(rsc))
                        .contextWrite(
                            LogIdContext.putCurrentIfAbsent(Context.of(
                                ApiModule.API_CALL_NAME,
                                "Auto diskful task for " + CtrlRscApiCallHandler.getRscDescription(rsc),
                                Peer.class,
                                rsc.getNode().getPeer()
                            ))
                        )
                        .subscribe();
                }
            }
        }
        return getNextFutureReschedule(scheduleAt, Math.min(nextRunIn, TASK_TIMEOUT));
    }

    private Mono<ApiCallRc> removeExcessFlux(Resource rsc)
    {
        return Mono.fromRunnable(
            () -> backgroundRunner.runInBackground(
                "Remove excess rsc",
                eventWaiter.waitForStream(
                    resourceStateEvent.get(),
                    ObjectIdentifier.resource(rsc.getNode().getName(), rsc.getResourceDefinition().getName())
                )
                    .skipUntil(ResourceState::getUpToDate)
                    .next()
                    .thenMany(
                        scopeRunner.fluxInTransactionalScope(
                            "Delete excess after auto-diskful of " + CtrlRscApiCallHandler.getRscDescription(rsc),
                            lockGuardFactory.buildDeferred(LockType.WRITE, LockObj.RSC_DFN_MAP),
                            () -> removeExcessFluxInTransaction(rsc)
                        )
                    )
                    .onErrorResume(PeerNotConnectedException.class, ignored -> Flux.empty())
            )
        );
    }

    private Flux<ApiCallRc> removeExcessFluxInTransaction(Resource rsc)
        throws InvalidKeyException
    {
        Flux<ApiCallRc> retFlux;
        @Nullable Resource excessRsc = getExcessRsc(rsc);

        if (excessRsc == null)
        {
            errorReporter.logWarning("Could not find resource to automatically cleanup after auto-diskful.");
            retFlux = Flux.empty();
        }
        else
        {
            errorReporter.logInfo(
                "Deleting excess %s after auto-diskful of %s",
                CtrlRscApiCallHandler.getRscDescription(excessRsc),
                CtrlRscApiCallHandler.getRscDescription(rsc)
            );
            retFlux = rscDeleteApiCallHandler.deleteResource(
                excessRsc.getNode().getName().displayValue,
                excessRsc.getResourceDefinition().getName().displayValue,
                true
            ).contextWrite(
                LogIdContext.putCurrentIfAbsent(Context.of(
                    ApiModule.API_CALL_NAME,
                    "Deleting excess " + CtrlRscApiCallHandler.getRscDescription(excessRsc),
                    Peer.class,
                    excessRsc.getNode().getPeer()
                ))
            );
        }
        return retFlux;
    }

    /**
     * This method returns a single resource (or null) that can be deleted after the given <code>rscRef</code> fully
     * synced up.
     *
     * Null is returned in the following cases:
     * <ul>
     * <li>The current diskful count of the rscDfn does not exceed the rscGrp's place-count</li>
     * <li>
     *  No resources is allowed to be cleaned up <br />
     *  A resource is allowed to be cleaned up if:
     *  <ul>
     *   <li>It became diskful via previous auto-diskful or make-availeble</li>
     *   <li>The resource is explicitly marked to be allowed to be cleaned up (via property
     *       {@value ApiConsts#NAMESPC_DRBD_OPTIONS}/{@value ApiConsts#KEY_DRBD_AUTO_DISKFUL_ALLOW_CLEANUP})</li>
     *  </ul>
     *  The given resource <code>rscRef</code> will never be returned.
     * </li>
     * </ul>
     *
     */
    private @Nullable Resource getExcessRsc(Resource rscRef) throws InvalidKeyException
    {
        Set<Resource> fixedResources = new HashSet<>();
        fixedResources.add(rscRef);

        ResourceDefinition rscDfn = rscRef.getResourceDefinition();
        int replicaCount = rscDfn.getResourceGroup().getAutoPlaceConfig().getReplicaCount();
        if (replicaCount < rscDfn.getNotDeletedDiskfulCount())
        {
            Iterator<Resource> rscIt = rscDfn.iterateResource();
            while (rscIt.hasNext())
            {
                Resource rsc = rscIt.next();
                if (!rsc.equals(rscRef))
                {
                    @Nullable String createdBy = rsc.getProps().getProp(ApiConsts.KEY_RSC_DISKFUL_BY);
                    boolean explicitlyAllowed = "true".equalsIgnoreCase(
                        getPrioProps(rsc).getProp(
                            ApiConsts.KEY_DRBD_AUTO_DISKFUL_ALLOW_CLEANUP,
                            ApiConsts.NAMESPC_DRBD_OPTIONS
                        )
                    );
                    if ((createdBy == null || DO_NOT_CLEANUP_TYPES.contains(createdBy)) && !explicitlyAllowed)
                    {
                        fixedResources.add(rsc);
                    }
                }
            }
        }

        return autoUnplacer.unplace(rscDfn, fixedResources);
    }

    private long getSize(ResourceDefinition rscDfnRef)
    {
        long sum = 0;
        Iterator<VolumeDefinition> vlmDfnIt = rscDfnRef.iterateVolumeDfn();
        while (vlmDfnIt.hasNext())
        {
            VolumeDefinition vlmDfn = vlmDfnIt.next();
            sum += vlmDfn.getVolumeSize();
        }
        return sum;
    }

    private static class AutoDiskfulConfig implements Comparable<AutoDiskfulConfig>
    {
        final long disklessPrimarySince;
        final Resource rsc;
        final Resource.ResourceKey rscKey;
        long toggleDiskAfter;

        AutoDiskfulConfig(long disklessPrimarySinceRef, Resource rscRef, long toggleDiskAfterRef)
        {
            disklessPrimarySince = disklessPrimarySinceRef;
            rsc = rscRef;
            rscKey = new Resource.ResourceKey(rscRef);
            toggleDiskAfter = toggleDiskAfterRef;
        }

        @Override
        public int compareTo(AutoDiskfulConfig other)
        {
            int cmp = Long.compare(
                disklessPrimarySince + toggleDiskAfter,
                other.disklessPrimarySince + other.toggleDiskAfter
            );
            if (cmp == 0)
            {
                cmp = rscKey.compareTo(other.rscKey);
            }
            return cmp;
        }
    }
}
