package com.linbit.linstor.core.apicallhandler.controller.helpers;

import com.linbit.linstor.core.identifier.ResourceName;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import reactor.core.scheduler.Scheduler;

import static org.assertj.core.api.Assertions.assertThat;

public class CbtSessionActivityTrackerTest
{
    private static final long MIN_MS = TimeUnit.MINUTES.toMillis(1);

    private final AtomicLong nowMs = new AtomicLong();
    private CbtSessionActivityTracker tracker;
    private ResourceName session;
    private ResourceName otherSession;

    @Before
    public void setUp() throws Exception
    {
        // the tracker only asks the scheduler for the time
        Scheduler scheduler = Mockito.mock(Scheduler.class);
        Mockito.when(scheduler.now(TimeUnit.MILLISECONDS)).thenAnswer(ignored -> nowMs.get());
        tracker = new CbtSessionActivityTracker(scheduler);
        session = new ResourceName("rsc_cbt_000001");
        otherSession = new ResourceName("rsc_cbt_000002");
    }

    @Test
    public void idleSinceFirstAsked()
    {
        advanceMinutes(10);
        // not known before: active at the time it is asked for
        assertThat(tracker.getIdleMs(session)).isZero();

        advanceMinutes(5);
        assertThat(tracker.getIdleMs(session)).isEqualTo(5 * MIN_MS);
    }

    @Test
    public void touchRestartsIdleTime()
    {
        tracker.touch(session);
        advanceMinutes(5);
        assertThat(tracker.getIdleMs(session)).isEqualTo(5 * MIN_MS);
        tracker.touch(session);

        advanceMinutes(2);
        assertThat(tracker.getIdleMs(session)).isEqualTo(2 * MIN_MS);
        // case insensitive, as resource names are
        assertThat(tracker.getIdleMs(resourceName("RSC_CBT_000001"))).isEqualTo(2 * MIN_MS);
    }

    @Test
    public void runningRequestIsNotIdle()
    {
        tracker.requestStarted(session);
        tracker.requestStarted(session);
        advanceMinutes(60);
        assertThat(tracker.getIdleMs(session)).isZero();

        tracker.requestFinished(session);
        advanceMinutes(60);
        assertThat(tracker.getIdleMs(session)).as("the second request is still running").isZero();

        tracker.requestFinished(session);
        advanceMinutes(3);
        assertThat(tracker.getIdleMs(session)).isEqualTo(3 * MIN_MS);
    }

    @Test
    public void lastActiveOnlyMovesWithActivity()
    {
        advanceMinutes(10);
        tracker.touch(session);
        advanceMinutes(5);
        assertThat(tracker.getLastActiveMs(session)).isEqualTo(10 * MIN_MS);
        advanceMinutes(5);
        assertThat(tracker.getLastActiveMs(session)).isEqualTo(10 * MIN_MS);

        tracker.requestStarted(session);
        advanceMinutes(5);
        assertThat(tracker.getLastActiveMs(session)).as("active as long as the request is running")
            .isEqualTo(25 * MIN_MS);
        tracker.requestFinished(session);
        advanceMinutes(5);
        assertThat(tracker.getLastActiveMs(session)).isEqualTo(25 * MIN_MS);
    }

    @Test
    public void requestFinishedAfterSessionWasRemoved()
    {
        tracker.requestStarted(session);
        tracker.remove(session);
        tracker.requestFinished(session);

        // a later session of that name (there is none, names are unique) would not inherit anything
        advanceMinutes(1);
        assertThat(tracker.getIdleMs(session)).isZero();
        tracker.requestFinished(session);
        advanceMinutes(1);
        assertThat(tracker.getIdleMs(session)).isEqualTo(MIN_MS);
    }

    @Test
    public void deviceOpenedOnlyCountsForSessions()
    {
        tracker.touch(session);
        advanceMinutes(5);

        tracker.deviceOpened(session);
        // an ordinary resource: must not become a session by being opened
        tracker.deviceOpened(otherSession);

        advanceMinutes(1);
        assertThat(tracker.getIdleMs(session)).isEqualTo(MIN_MS);
        assertThat(tracker.getIdleMs(otherSession)).as("tracked since it was asked for, not since the open").isZero();
    }

    @Test
    public void deviceOpenedKeepsRunningRequests()
    {
        tracker.requestStarted(session);
        tracker.deviceOpened(session);
        tracker.touch(session);
        advanceMinutes(5);
        assertThat(tracker.getIdleMs(session)).isZero();
    }

    @Test
    public void retainAllForgetsOtherSessions()
    {
        tracker.touch(session);
        tracker.touch(otherSession);
        advanceMinutes(5);

        tracker.retainAll(List.of(session));

        assertThat(tracker.getIdleMs(session)).isEqualTo(5 * MIN_MS);
        assertThat(tracker.getIdleMs(otherSession)).isZero();
    }

    private void advanceMinutes(long minutes)
    {
        nowMs.addAndGet(minutes * MIN_MS);
    }

    private static ResourceName resourceName(String name)
    {
        try
        {
            return new ResourceName(name);
        }
        catch (Exception exc)
        {
            throw new IllegalArgumentException(exc);
        }
    }
}
