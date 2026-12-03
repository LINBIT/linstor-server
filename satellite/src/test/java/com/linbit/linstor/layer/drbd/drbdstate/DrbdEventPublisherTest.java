package com.linbit.linstor.layer.drbd.drbdstate;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.CoreModule;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.event.LinstorTriggerableEvent;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ConnectionStateEvent;
import com.linbit.linstor.event.common.DonePercentageEvent;
import com.linbit.linstor.event.common.ReplicationStateEvent;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.event.common.VolumeDiskStateEvent;
import com.linbit.linstor.testutils.EmptyErrorReporter;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests which open states of the DRBD devices the {@link DrbdEventPublisher} reports, and when.
 */
public class DrbdEventPublisherTest
{
    private static final String RSC = "rsc0";
    private static final String PEER = "node-b";

    private static final String[] INITIAL_STATE = {
        "exists resource name:" + RSC + " role:Secondary suspended:no may_promote:no promotion_score:10102",
        "exists connection name:" + RSC + " peer-node-id:1 conn-name:" + PEER + " connection:Connected role:Secondary",
        "exists device name:" + RSC + " volume:0 minor:1000 disk:UpToDate client:no open:no quorum:yes",
        "exists peer-device name:" + RSC + " peer-node-id:1 conn-name:" + PEER + " volume:0 " +
            "replication:Established peer-disk:UpToDate peer-client:no resync-suspended:no",
        "exists -"
    };

    private DrbdStateTracker tracker;
    private DrbdEventsMonitor monitor;
    private DrbdEventPublisher publisher;

    /** The open states of the published resource state events */
    private List<@Nullable Boolean> reported;
    private List<ScheduledTask> scheduled;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception
    {
        tracker = new DrbdStateTracker();
        monitor = new DrbdEventsMonitor(tracker, new EmptyErrorReporter(), new TestRscDfnMap());

        reported = new ArrayList<>();
        LinstorTriggerableEvent<ResourceState> rscStateEvent = mock(LinstorTriggerableEvent.class);
        doAnswer(invocation ->
        {
            reported.add(invocation.<ResourceState>getArgument(1).getOpen());
            return null;
        }).when(rscStateEvent).triggerEvent(any(ObjectIdentifier.class), any(ResourceState.class));
        ResourceStateEvent rscStateEventProvider = mock(ResourceStateEvent.class);
        when(rscStateEventProvider.get()).thenReturn(rscStateEvent);

        scheduled = new ArrayList<>();
        Scheduler scheduler = mock(Scheduler.class);
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation ->
        {
            assertThat(invocation.<Long>getArgument(1)).isEqualTo(DrbdEventPublisher.OPEN_REPORT_DELAY_MS);
            assertThat(invocation.<TimeUnit>getArgument(2)).isEqualTo(TimeUnit.MILLISECONDS);
            ScheduledTask task = new ScheduledTask(invocation.getArgument(0));
            scheduled.add(task);
            return task;
        });

        publisher = new DrbdEventPublisher(
            mock(DrbdEventService.class),
            tracker,
            scheduler,
            rscStateEventProvider,
            mock(VolumeDiskStateEvent.class, Mockito.RETURNS_DEEP_STUBS),
            mock(ReplicationStateEvent.class, Mockito.RETURNS_DEEP_STUBS),
            mock(DonePercentageEvent.class, Mockito.RETURNS_DEEP_STUBS),
            mock(ConnectionStateEvent.class, Mockito.RETURNS_DEEP_STUBS)
        );
        tracker.addObserver(publisher, DrbdStateTracker.OBS_ALL);

        receive(INITIAL_STATE);
        // as the satellite does when the controller sends the resource
        rsc().setKnownByLinstor(true);
        publisher.resourceCreated(rsc());
        assertThat(reported).containsExactly(false);
        reported.clear();
    }

    private void receive(String... eventLines) throws EventsSourceException
    {
        for (String line : eventLines)
        {
            monitor.receiveEvent(line);
        }
    }

    private DrbdResource rsc()
    {
        DrbdResource resource = tracker.getResource(RSC);
        assertThat(resource).isNotNull();
        return resource;
    }

    private void device(int vlmNr, String open) throws EventsSourceException
    {
        receive(
            "change device name:" + RSC + " volume:" + vlmNr + " minor:" + (1000 + vlmNr) +
                " disk:UpToDate client:no open:" + open + " quorum:yes"
        );
    }

    private void role(String role) throws EventsSourceException
    {
        receive("change resource name:" + RSC + " role:" + role + " suspended:no may_promote:no promotion_score:10102");
    }

    /** Lets the delay of the scheduled, not canceled tasks pass. */
    private void passDelay()
    {
        List<ScheduledTask> tasks = new ArrayList<>(scheduled);
        scheduled.clear();
        for (ScheduledTask task : tasks)
        {
            if (!task.isDisposed())
            {
                task.task.run();
            }
        }
    }

    @Test
    public void openIsReportedAfterTheDelayAndClosedRightAway() throws Exception
    {
        device(0, "yes");
        assertThat(reported).isEmpty();
        assertThat(scheduled).hasSize(1);

        passDelay();
        assertThat(reported).containsExactly(true);

        device(0, "no");
        assertThat(reported).containsExactly(true, false);
        assertThat(scheduled).isEmpty();
    }

    @Test
    public void shortOpensAreNotReported() throws Exception
    {
        // a backup tool that opens the device once per extent
        for (int idx = 0; idx < 200; idx++)
        {
            device(0, "yes");
            device(0, "no");
        }
        assertThat(reported).isEmpty();
        assertThat(scheduled).hasSize(200).allMatch(ScheduledTask::isDisposed);

        passDelay();
        assertThat(reported).isEmpty();

        // and the next open that lasts is reported
        device(0, "yes");
        passDelay();
        assertThat(reported).containsExactly(true);
    }

    @Test
    public void otherEventsDoNotReportAnOpenEarlier() throws Exception
    {
        device(0, "yes");
        // not a write opener, but the role is what triggers the next resource state event
        role("Primary");
        assertThat(reported).containsExactly(false);
        // and the open stays scheduled only once
        assertThat(scheduled).hasSize(1);

        passDelay();
        assertThat(reported).containsExactly(false, true);

        role("Secondary");
        assertThat(reported).containsExactly(false, true, true);
    }

    @Test
    public void resourceStaysOpenWhileAnyVolumeIsOpen() throws Exception
    {
        receive("create device name:" + RSC + " volume:1 minor:1001 disk:UpToDate client:no open:no quorum:yes");
        reported.clear();

        device(0, "yes");
        passDelay();
        assertThat(reported).containsExactly(true);

        // nothing new for the controller, however often the other volume is opened
        for (int idx = 0; idx < 10; idx++)
        {
            device(1, "yes");
            device(1, "no");
        }
        assertThat(reported).containsExactly(true);
        assertThat(scheduled).isEmpty();

        device(1, "yes");
        device(0, "no");
        assertThat(reported).containsExactly(true);
        device(1, "no");
        assertThat(reported).containsExactly(true, false);
    }

    @Test
    public void unknownOpenStateIsReportedRightAway() throws Exception
    {
        device(0, "unknown");
        assertThat(reported).hasSize(1).containsOnlyNulls();
        assertThat(scheduled).isEmpty();
    }

    @Test
    public void canceledReportThatAlreadyRunsDoesNotReport() throws Exception
    {
        device(0, "yes");
        ScheduledTask canceled = scheduled.get(0);
        device(0, "no");
        device(0, "yes");
        assertThat(scheduled).hasSize(2);

        // the first task was already waiting for the lock when it got canceled
        canceled.task.run();
        assertThat(reported).isEmpty();

        passDelay();
        assertThat(reported).containsExactly(true);
    }

    @Test
    public void destroyedResourceIsNotReported() throws Exception
    {
        device(0, "yes");
        ScheduledTask task = scheduled.get(0);
        receive("destroy resource name:" + RSC);
        assertThat(task.isDisposed()).isTrue();

        task.task.run();
        assertThat(reported).isEmpty();
    }

    @Test
    public void reinitializedResourceStartsOver() throws Exception
    {
        device(0, "yes");
        ScheduledTask outdated = scheduled.get(0);
        DrbdResource outdatedRsc = rsc();

        // "drbdsetup events2" was restarted: the tracker gets new objects, the device was closed in between
        receive(INITIAL_STATE);
        assertThat(rsc()).isNotSameAs(outdatedRsc);

        outdated.task.run();
        assertThat(reported).isEmpty();

        rsc().setKnownByLinstor(true);
        publisher.resourceCreated(rsc());
        assertThat(reported).containsExactly(false);
        assertThat(outdated.isDisposed()).isTrue();
    }

    private static class ScheduledTask implements Disposable
    {
        private final Runnable task;
        private boolean disposed;

        private ScheduledTask(Runnable taskRef)
        {
            task = taskRef;
        }

        @Override
        public void dispose()
        {
            disposed = true;
        }

        @Override
        public boolean isDisposed()
        {
            return disposed;
        }
    }

    private static class TestRscDfnMap extends TreeMap<ResourceName, ResourceDefinition>
        implements CoreModule.ResourceDefinitionMap
    {
        private static final long serialVersionUID = 1L;
    }
}
