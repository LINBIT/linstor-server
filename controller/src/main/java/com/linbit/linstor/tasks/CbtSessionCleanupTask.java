package com.linbit.linstor.tasks;

import com.linbit.linstor.core.BackgroundRunner;
import com.linbit.linstor.core.BackgroundRunner.RunConfig;
import com.linbit.linstor.core.apicallhandler.controller.CtrlCbtSessionApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlCbtSessionApiCallHandler.IdleCbtSession;
import com.linbit.locks.LockGuard;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.locks.LockGuardFactory.LockType;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.List;

/**
 * Finishes the CBT sessions that are idle for longer than their timeout ({@code Cbt/SessionIdleTimeout}), e.g.
 * because the integration that started them crashed.
 */
@Singleton
public class CbtSessionCleanupTask implements TaskScheduleService.Task
{
    private static final long CHECK_INTERVAL_MS = 30_000;

    private final CtrlCbtSessionApiCallHandler cbtSessionApiCallHandler;
    private final BackgroundRunner backgroundRunner;
    private final LockGuardFactory lockGuardFactory;

    @Inject
    public CbtSessionCleanupTask(
        CtrlCbtSessionApiCallHandler cbtSessionApiCallHandlerRef,
        BackgroundRunner backgroundRunnerRef,
        LockGuardFactory lockGuardFactoryRef
    )
    {
        cbtSessionApiCallHandler = cbtSessionApiCallHandlerRef;
        backgroundRunner = backgroundRunnerRef;
        lockGuardFactory = lockGuardFactoryRef;
    }

    @Override
    public long run(long scheduledAt)
    {
        List<IdleCbtSession> idleSessions;
        try (LockGuard ignored = lockGuardFactory.build(LockType.READ, LockObj.NODES_MAP, LockObj.RSC_DFN_MAP))
        {
            idleSessions = cbtSessionApiCallHandler.findIdleSessions();
        }
        for (IdleCbtSession idleSession : idleSessions)
        {
            /*
             * A session that is still being finished when the next run finds it again is queued twice. The second
             * flux then finds no idle session anymore and does nothing.
             */
            backgroundRunner.runInBackground(
                new RunConfig<>(
                    "Finish idle CBT session of snapshot '" + idleSession.snapName().displayValue +
                        "' of resource '" + idleSession.rscName().displayValue + "'",
                    cbtSessionApiCallHandler.finishIdleSession(idleSession),
                    idleSession.nodeNames(),
                    true
                )
            );
        }
        return getNextFutureReschedule(scheduledAt, CHECK_INTERVAL_MS);
    }
}
