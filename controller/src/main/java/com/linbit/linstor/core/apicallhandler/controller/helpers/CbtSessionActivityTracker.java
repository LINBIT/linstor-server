package com.linbit.linstor.core.apicallhandler.controller.helpers;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.identifier.ResourceName;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import reactor.core.scheduler.Scheduler;

/**
 * Remembers when the CBT sessions were active the last time, for the cleanup of idle sessions. A session is
 * identified by the name of its temporary resource definition, which no other session ever had.
 *
 * <p>The activity is kept in memory only: after a controller restart a session counts as active at the time it is
 * asked for the first time.</p>
 */
@Singleton
public class CbtSessionActivityTracker
{
    private final Scheduler scheduler;
    private final Map<ResourceName, Activity> sessions = new ConcurrentHashMap<>();

    @Inject
    public CbtSessionActivityTracker(Scheduler schedulerRef)
    {
        scheduler = schedulerRef;
    }

    /**
     * The session is active now.
     */
    public void touch(ResourceName tmpRscNameRef)
    {
        long now = now();
        sessions.compute(tmpRscNameRef, (ignored, activity) -> new Activity(now, runningRequests(activity)));
    }

    /**
     * A device of the resource was reported as open, which is an activity if the resource is the temporary resource
     * of a session.
     */
    public void deviceOpened(ResourceName rscNameRef)
    {
        long now = now();
        sessions.computeIfPresent(rscNameRef, (ignored, activity) -> new Activity(now, activity.runningRequests));
    }

    /**
     * A request of the session is running until {@link #requestFinished}: the session is not idle meanwhile, no
     * matter how long the request takes.
     */
    public void requestStarted(ResourceName tmpRscNameRef)
    {
        long now = now();
        sessions.compute(tmpRscNameRef, (ignored, activity) -> new Activity(now, runningRequests(activity) + 1));
    }

    public void requestFinished(ResourceName tmpRscNameRef)
    {
        long now = now();
        // nothing to do if the session was finished meanwhile
        sessions.computeIfPresent(
            tmpRscNameRef,
            (ignored, activity) -> new Activity(now, Math.max(0, activity.runningRequests - 1))
        );
    }

    /**
     * Returns for how many milliseconds the session is idle, 0 while a request of it is running.
     */
    public long getIdleMs(ResourceName tmpRscNameRef)
    {
        long now = now();
        return Math.max(0, now - getLastActiveMs(tmpRscNameRef));
    }

    /**
     * Returns when the session was active the last time (epoch milliseconds), which is now while a request of it is
     * running. The time of an idle session does not change until its next activity.
     */
    public long getLastActiveMs(ResourceName tmpRscNameRef)
    {
        long now = now();
        Activity activity = sessions.computeIfAbsent(tmpRscNameRef, ignored -> new Activity(now, 0));
        return activity.runningRequests > 0 ? now : activity.lastActiveMs;
    }

    public void remove(ResourceName tmpRscNameRef)
    {
        sessions.remove(tmpRscNameRef);
    }

    /**
     * Forgets all sessions but the given ones.
     */
    public void retainAll(Collection<ResourceName> tmpRscNamesRef)
    {
        sessions.keySet().retainAll(tmpRscNamesRef);
    }

    private long now()
    {
        return scheduler.now(TimeUnit.MILLISECONDS);
    }

    private static int runningRequests(@Nullable Activity activityRef)
    {
        return activityRef == null ? 0 : activityRef.runningRequests;
    }

    private record Activity(long lastActiveMs, int runningRequests)
    {
    }
}
