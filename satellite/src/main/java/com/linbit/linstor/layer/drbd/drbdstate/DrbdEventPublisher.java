package com.linbit.linstor.layer.drbd.drbdstate;

import com.linbit.ImplementationError;
import com.linbit.InvalidNameException;
import com.linbit.ServiceName;
import com.linbit.SystemService;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ConnectionStateEvent;
import com.linbit.linstor.event.common.DonePercentageEvent;
import com.linbit.linstor.event.common.ReplicationStateEvent;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.event.common.VolumeDiskStateEvent;
import com.linbit.utils.PairNonNull;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;

/**
 * Publishes DRBD events as LinStor events.
 *
 * <p>A resource is only reported as open once a device of it stayed open for {@link #OPEN_REPORT_DELAY_MS}: short
 * opens (udev probes, LVM scans, a backup tool that opens the device once per extent) do not keep a resource from being
 * taken down, but reporting each of them floods the controller with resource state events, which then acts on an
 * outdated state until it has worked them off. That a device was closed is reported right away.</p>
 */
@Singleton
public class DrbdEventPublisher implements SystemService, ResourceObserver
{
    private static final ServiceName SERVICE_NAME;
    private static final String INSTANCE_PREFIX = "DrbdEventPublisher-";
    private static final String SERVICE_INFO = "DrbdEventPublisher";
    private static final AtomicInteger INSTANCE_COUNT = new AtomicInteger(0);

    /** How long a device has to stay open until its resource is reported as open */
    static final long OPEN_REPORT_DELAY_MS = 250;

    private final DrbdEventService drbdEventService;
    private final DrbdStateTracker drbdStateTracker;
    private final Scheduler scheduler;
    private final ResourceStateEvent resourceStateEvent;
    private final VolumeDiskStateEvent volumeDiskStateEvent;
    private final ReplicationStateEvent replicationStateEvent;
    private final DonePercentageEvent donePercentageEvent;
    private final ConnectionStateEvent connectionStateEvent;

    /**
     * What is reported about the open devices of the DRBD resources, by resource name. Also the lock that serializes
     * the resource state events: a deferred report runs on another thread than the DRBD events and must neither
     * overtake a newer state nor be overtaken by it.
     */
    private final Map<String, OpenReport> openReports = new HashMap<>();

    private ServiceName instanceName;
    private boolean started = false;

    static
    {
        try
        {
            SERVICE_NAME = new ServiceName("DrbdEventPublisher");
        }
        catch (InvalidNameException invalidNameExc)
        {
            throw new ImplementationError(invalidNameExc);
        }
    }

    @Inject
    public DrbdEventPublisher(
        DrbdEventService drbdEventServiceRef,
        DrbdStateTracker drbdStateTrackerRef,
        Scheduler schedulerRef,
        ResourceStateEvent resourceStateEventRef,
        VolumeDiskStateEvent volumeDiskStateEventRef,
        ReplicationStateEvent replicationStateEventRef,
        DonePercentageEvent donePercentageEventRef,
        ConnectionStateEvent connectionStateEventRef
    )
    {
        drbdEventService = drbdEventServiceRef;
        drbdStateTracker = drbdStateTrackerRef;
        scheduler = schedulerRef;
        resourceStateEvent = resourceStateEventRef;
        volumeDiskStateEvent = volumeDiskStateEventRef;
        replicationStateEvent = replicationStateEventRef;
        donePercentageEvent = donePercentageEventRef;
        connectionStateEvent = connectionStateEventRef;

        try
        {
            instanceName = new ServiceName(INSTANCE_PREFIX + INSTANCE_COUNT.incrementAndGet());
        }
        catch (InvalidNameException invalidNameExc)
        {
            throw new ImplementationError(invalidNameExc);
        }
    }

    @Override
    public ServiceName getServiceName()
    {
        return SERVICE_NAME;
    }

    @Override
    public String getServiceInfo()
    {
        return SERVICE_INFO;
    }

    @Override
    public ServiceName getInstanceName()
    {
        return instanceName;
    }

    @Override
    public boolean isStarted()
    {
        return started;
    }

    @Override
    public void setServiceInstanceName(ServiceName instanceNameRef)
    {
        instanceName = instanceNameRef;
    }

    @Override
    public void start()
    {
        drbdEventService.addObserver(this, DrbdStateTracker.OBS_ALL);
        started = true;
    }

    @Override
    public void shutdown(boolean ignoredJvmShutdownRef)
    {
        drbdEventService.removeObserver(this);
        started = false;
    }

    @Override
    public void awaitShutdown(long timeout)
    {
        // Nothing to do
    }

    @Override
    public void resourceCreated(@Nullable DrbdResource resource)
    {
        if (resource != null && resource.isKnownByLinstor())
        {
            triggerResourceStateEvent(resource);
        }
    }

    @Override
    public void promotionScoreChanged(DrbdResource resource, Integer prevPromitionScore, Integer current)
    {
        if (resource.isKnownByLinstor())
        {
            triggerResourceStateEvent(resource);
        }
    }

    @Override
    public void mayPromoteChanged(DrbdResource resource, @Nullable Boolean prevMayPromote, @Nullable Boolean current)
    {
        if (resource.isKnownByLinstor())
        {
            triggerResourceStateEvent(resource);
        }
    }

    @Override
    public void openChanged(
        DrbdResource resource,
        DrbdVolume volume,
        @Nullable Boolean previous,
        @Nullable Boolean current
    )
    {
        if (resource.isKnownByLinstor())
        {
            synchronized (openReports)
            {
                @Nullable Boolean reportedOpen = getOpenReport(resource).reportedOpen;
                // an open that is not reported yet stays deferred, and a short open was never reported
                if (!Objects.equals(reportedOpen, updateOpenReport(resource)))
                {
                    triggerResourceStateEvent(resource);
                }
            }
        }
    }

    @Override
    public void resourceDestroyed(DrbdResource resource)
    {
        synchronized (openReports)
        {
            @Nullable OpenReport report = openReports.get(resource.getNameString());
            if (report != null && isSame(report.resource, resource))
            {
                report.cancelDeferred();
                openReports.remove(resource.getNameString());
            }
        }
        if (resource.isKnownByLinstor() && !resource.isDestroyEventSuppressed())
        {
            resourceStateEvent.get().closeStream(ObjectIdentifier.resourceDefinition(resource.getResName()));
        }
    }

    @Override
    public void volumeCreated(
        DrbdResource resource,
        @Nullable DrbdConnection connection,
        DrbdVolume volume
    )
    {
        if (resource.isKnownByLinstor())
        {
            if (connection == null)
            {
                triggerVolumeDiskStateEvent(resource, volume);
            }
            else
            {
                connectionStateChanged(resource, connection, connection.getState(), connection.getState());
                triggerReplicationStateEvent(resource, volume);
                triggerDonePercentageEvent(resource, volume);
            }
        }
    }

    @Override
    public void volumeDestroyed(
        DrbdResource resource,
        DrbdConnection connection,
        DrbdVolume volume
    )
    {
        if (connection == null && resource.isKnownByLinstor())
        {
            replicationStateEvent.get().closeStream(
                ObjectIdentifier.volumeDefinition(resource.getResName(), volume.getVolNr()));
            volumeDiskStateEvent.get().closeStream(
                ObjectIdentifier.volumeDefinition(resource.getResName(), volume.getVolNr()));
        }
    }

    @Override
    public void diskStateChanged(
        DrbdResource resource,
        DrbdConnection connection,
        DrbdVolume volume,
        DiskState previous,
        DiskState current
    )
    {
        if (resource.isKnownByLinstor())
        {
            if (connection == null)
            {
                triggerVolumeDiskStateEvent(resource, volume);
            }
            triggerResourceStateEvent(resource);
        }
    }

    @Override
    public void replicationStateChanged(
        DrbdResource resource,
        DrbdConnection connection,
        DrbdVolume volume,
        ReplState previous,
        ReplState current
    )
    {
        if (resource.isKnownByLinstor())
        {
            triggerReplicationStateEvent(resource, volume);
            triggerResourceStateEvent(resource);
        }
    }

    @Override
    public void donePercentageChanged(
        DrbdResource resource,
        DrbdConnection connection,
        DrbdVolume volume,
        Float previous,
        Float current
    )
    {
        if (resource.isKnownByLinstor())
        {
            triggerDonePercentageEvent(resource, volume);
        }
    }

    @Override
    public void roleChanged(@Nullable DrbdResource resource, DrbdResource.Role previous, DrbdResource.Role current)
    {
        if (resource != null && resource.isKnownByLinstor())
        {
            triggerResourceStateEvent(resource);
        }
    }

    private void triggerResourceStateEvent(DrbdResource resource)
    {
        synchronized (openReports)
        {
            ResourceState rscState = determineResourceState(resource);
            boolean triggerEvent = true;
            if (Boolean.TRUE.equals(rscState.getInUse()))
            {
                triggerEvent = !resource.suppressRscEventsWhenPrimary;
            }
            if (triggerEvent)
            {
                resourceStateEvent.get()
                    .triggerEvent(
                        ObjectIdentifier.resourceDefinition(resource.getResName()),
                        rscState
                    );
            }
        }
    }

    /**
     * The open report of the given resource. A new DrbdResource instance of the same name (the DRBD state was
     * reinitialized) starts over. The caller must hold the lock of {@link #openReports}.
     */
    private OpenReport getOpenReport(DrbdResource resource)
    {
        @Nullable OpenReport report = openReports.get(resource.getNameString());
        if (report == null || !isSame(report.resource, resource))
        {
            if (report != null)
            {
                report.cancelDeferred();
            }
            report = new OpenReport(resource);
            openReports.put(resource.getNameString(), report);
        }
        return report;
    }

    /**
     * Brings the open report of the given resource up to date with its devices: closed (or unknown) is reported right
     * away, open only by {@link #reportOpenDeferred}, which is scheduled here if needed. The caller must hold the lock
     * of {@link #openReports}.
     *
     * @return what is to be reported as the open state of the resource
     */
    private @Nullable Boolean updateOpenReport(DrbdResource resource)
    {
        OpenReport report = getOpenReport(resource);
        @Nullable Boolean open = isAnyVolumeOpen(resource.getVolumesMap());
        if (!Boolean.TRUE.equals(open))
        {
            report.cancelDeferred();
            report.reportedOpen = open;
        }
        else
        if (!Boolean.TRUE.equals(report.reportedOpen) && report.deferred == null)
        {
            /*
             * Only the open state is reported deferred. The role is not: a resource that becomes Primary (in use) is
             * still reported right away by roleChanged(), just with the open state that was reported last.
             */
            final long deferredId = report.deferredId;
            report.deferred = scheduler.schedule(
                () -> reportOpenDeferred(report, deferredId),
                OPEN_REPORT_DELAY_MS,
                TimeUnit.MILLISECONDS
            );
        }
        return report.reportedOpen;
    }

    private void reportOpenDeferred(OpenReport report, long deferredId)
    {
        synchronized (openReports)
        {
            DrbdResource resource = report.resource;
            // neither canceled while this waited for the lock, nor is the resource gone or replaced
            if (report.deferred != null && report.deferredId == deferredId &&
                openReports.get(resource.getNameString()) == report &&
                isSame(drbdStateTracker.getResource(resource.getNameString()), resource))
            {
                report.deferred = null;
                report.deferredId++;
                if (resource.isKnownByLinstor() && Boolean.TRUE.equals(isAnyVolumeOpen(resource.getVolumesMap())))
                {
                    report.reportedOpen = true;
                    triggerResourceStateEvent(resource);
                }
            }
        }
    }

    private void triggerReplicationStateEvent(DrbdResource resource, DrbdVolume volume)
    {
        if (volume.connRef != null)
        {
            replicationStateEvent.get().triggerEvent(
                ObjectIdentifier.volumeDefinition(resource.getResName(), volume.getVolNr()),
                new PairNonNull<>(volume.connRef.peerName, volume.getReplState())
            );
        }
    }

    private void triggerDonePercentageEvent(DrbdResource resource, DrbdVolume volume)
    {
        if (volume.connRef != null)
        {
            donePercentageEvent.get().triggerEvent(
                ObjectIdentifier.volumeDefinition(resource.getResName(), volume.getVolNr()),
                new PairNonNull<>(volume.connRef.peerName, Optional.ofNullable(volume.donePercentage))
            );
        }
    }

    private void triggerVolumeDiskStateEvent(DrbdResource resource, DrbdVolume volume)
    {
        volumeDiskStateEvent.get().triggerEvent(
            ObjectIdentifier.volumeDefinition(resource.getResName(), volume.getVolNr()),
            volume.diskStateInfo()
        );
    }

    private ResourceState determineResourceState(DrbdResource drbdResource)
    {
        Map<VolumeNumber, DrbdVolume> volumesMap = drbdResource.getVolumesMap();

        return new ResourceState(
            !volumesMap.isEmpty() && volumesMap.values().stream().allMatch(this::allVolumesAccessToUpToDateData),
            connectedToPeers(volumesMap),
            drbdResource.getRole() == DrbdResource.Role.PRIMARY,
            volumesMap.values().stream().map(DrbdVolume::getDiskState)
                .allMatch(DiskState.UP_TO_DATE::equals),
            drbdResource.getPromotionScore(),
            drbdResource.mayPromote(),
            updateOpenReport(drbdResource)
        );
    }

    /**
     * Combines the open state of the local volumes into the open state of the resource.
     *
     * @return true if any volume is open, false if none is, null if DRBD does not report it for all volumes
     */
    public static @Nullable Boolean isAnyVolumeOpen(Map<VolumeNumber, DrbdVolume> volumesMap)
    {
        @Nullable Boolean open = volumesMap.isEmpty() ? null : false;
        for (DrbdVolume volume : volumesMap.values())
        {
            @Nullable Boolean vlmOpen = volume.getOpen();
            if (Boolean.TRUE.equals(vlmOpen))
            {
                open = true;
                break;
            }
            if (vlmOpen == null)
            {
                open = null;
            }
        }
        return open;
    }

    private boolean allVolumesAccessToUpToDateData(DrbdVolume volume)
    {
        boolean accessUpToDateData;

        if (volume.getDiskState() == DiskState.UP_TO_DATE)
        {
            accessUpToDateData = true;
        }
        else
        {
            accessUpToDateData = volume.getResource().getConnectionsMap().values().stream()
                .anyMatch(drbdConnection -> peerVolumeUpToDate(drbdConnection, volume.getVolNr()));
        }

        return accessUpToDateData;
    }

    private Map<VolumeNumber, Map<Integer /* peer-node-id */, Boolean /* peer connected */>> connectedToPeers(
        Map<VolumeNumber, DrbdVolume> volumesMapRef
    )
    {
        HashMap<VolumeNumber, Map<Integer, Boolean>> ret = new HashMap<>();
        for (DrbdVolume drbdVlm : volumesMapRef.values())
        {
            Map<Integer, Boolean> peers = ret.get(drbdVlm.volId);
            if (peers == null)
            {
                peers = new HashMap<>();
                ret.put(drbdVlm.volId, peers);
            }
            for (DrbdConnection drbdCon : drbdVlm.getResource().getConnectionsMap().values())
            {
                peers.put(drbdCon.peerNodeId, drbdCon.getState() == DrbdConnection.State.CONNECTED);
            }
        }

        return ret;
    }

    private boolean peerVolumeUpToDate(DrbdConnection connection, VolumeNumber volumeNumber)
    {
        DrbdVolume peerVolume = connection.getVolume(volumeNumber);
        return peerVolume != null && peerVolume.getDiskState() == DiskState.UP_TO_DATE;
    }

    @Override
    public void connectionStateChanged(
        DrbdResource resource, DrbdConnection connection, DrbdConnection.State previous, DrbdConnection.State current
    )
    {
        try
        {
            connectionStateEvent.get().triggerEvent(
                ObjectIdentifier.connection(new NodeName(connection.getConnectionName()), resource.getResName()),
                current.toString());
        }
        catch (InvalidNameException ignored)
        {
        }
    }

    @Override
    public void connectionDestroyed(DrbdResource resource, DrbdConnection connection)
    {
        try
        {
            connectionStateEvent.get().closeStream(
                ObjectIdentifier.connection(new NodeName(connection.getConnectionName()), resource.getResName())
            );
        }
        catch (InvalidNameException ignored)
        {
        }
    }

    /**
     * DrbdResource objects are compared by identity: the tracker gets new ones when the DRBD state is reinitialized.
     */
    @SuppressWarnings("ReferenceEquality")
    private static boolean isSame(@Nullable DrbdResource resource, DrbdResource other)
    {
        return resource == other;
    }

    private static final class OpenReport
    {
        private final DrbdResource resource;
        /** What was last reported as the open state of the resource */
        private @Nullable Boolean reportedOpen;
        /** The scheduled report that the resource is open */
        private @Nullable Disposable deferred;
        /** Tells a deferred report that was canceled while it waited for the lock that it is outdated */
        private long deferredId;

        private OpenReport(DrbdResource resourceRef)
        {
            resource = resourceRef;
        }

        private void cancelDeferred()
        {
            if (deferred != null)
            {
                deferred.dispose();
                deferred = null;
                deferredId++;
            }
        }
    }
}
