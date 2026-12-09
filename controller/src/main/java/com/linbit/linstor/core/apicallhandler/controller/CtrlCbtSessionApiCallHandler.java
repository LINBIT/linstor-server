package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.ImplementationError;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.LinstorParsingUtils;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.pojo.ResourceWithPayloadPojo;
import com.linbit.linstor.api.pojo.RscPojo;
import com.linbit.linstor.api.protobuf.ProtoDeserializationUtils;
import com.linbit.linstor.core.apicallhandler.ScopeRunner;
import com.linbit.linstor.core.apicallhandler.controller.helpers.CbtSessionActivityTracker;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.SnapshotName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.repository.ResourceDefinitionRepository;
import com.linbit.linstor.core.repository.SystemConfRepository;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.event.EventWaiter;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.netcom.PeerNotConnectedException;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.propscon.ReadOnlyProps;
import com.linbit.linstor.proto.common.ApiCallResponseOuterClass.ApiCallResponse;
import com.linbit.linstor.proto.javainternal.c2s.MsgIntReqCbtExtentsOuterClass.MsgIntReqCbtExtents;
import com.linbit.linstor.proto.javainternal.c2s.MsgIntReqCbtSessionOuterClass.MsgIntReqCbtSession;
import com.linbit.linstor.proto.javainternal.s2c.MsgIntCbtExtentsOuterClass.MsgIntCbtExtents;
import com.linbit.linstor.proto.javainternal.s2c.MsgIntCbtSessionOuterClass.MsgIntCbtSession;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.locks.LockGuardFactory;
import com.linbit.locks.LockGuardFactory.LockObj;
import com.linbit.utils.TimeUtils;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.protobuf.Message;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

/**
 * CBT sessions: a backup integration reads a CBT snapshot ({@link SnapshotDefinition.Flags#CBT}) through a session.
 * A session has two independent parts:
 * <ul>
 *   <li>The data path: the snapshot restored into a temporary resource definition ("&lt;rsc&gt;_cbt_&lt;hex&gt;")
 *     with one diskful replica on a node holding the snapshot (the "snapshot node") and, if the integration runs
 *     elsewhere, a diskless replica on the integration's node (the "session node"). An integration that does not care
 *     where it reads gives no node, the snapshot node is then also the session node. The integration reads the DRBD
 *     devices of the session node, which the satellites set read-only. Nothing reads the metadata of the temporary
 *     resource; the restore stops the tracking it copied from the snapshot.</li>
 *   <li>The extents: the snapshot node opens the snapshot below DRBD read-only (as a clone opens its source
 *     snapshot) and keeps it open for the whole session. Each extents request runs {@code drbdmeta cbt-dump} on the
 *     DRBD metadata in the opened snapshot, which holds the tracking bitmap {@code cbt-flush} wrote right before the
 *     snapshot was taken. The extents cover the volume without gaps, as the extents of ovirt-imageio do: the dirty
 *     ones changed since the previous CBT snapshot (dirty mode, for incremental backups), the zero ones were never
 *     written (both modes; zero mode works without a tracking interval, for full backups).</li>
 * </ul>
 *
 * <p>Lifecycle:</p>
 * <ol>
 *   <li>{@link #startSession}: checks the snapshot and selects the snapshot node, creates the temporary resource
 *     definition with the session marks (see below) in one transaction, deploys it ({@code deploySession}) and
 *     flags it {@link ResourceDefinition.Flags#PREVENT_RESOURCE_CREATION} (a further replica would just copy the
 *     snapshot by a full sync), sends the open request to the snapshot node and returns the session as
 *     {@link #showSession} does. If anything after the transaction fails, the session is cleaned up as by
 *     {@link #finishSession}.</li>
 *   <li>{@link #showSession}: the temporary resource, its devices and sizes, and the snapshot's bookmark id.</li>
 *   <li>{@link #getExtents}: forwarded to the snapshot node, one page per request. If that satellite lost its open
 *     snapshot in between (restart or reconnect, it closes all sessions with its full sync), it reopens it.</li>
 *   <li>{@link #finishSession}: sends the close request to all nodes holding the snapshot, deletes the temporary
 *     resource definition and removes the session mark from the snapshot definition. If the deletion fails, the mark
 *     stays, so that finishing can be retried. A device of the session that is still open fails the deletion; one
 *     that was closed right before gets the time to be reported as closed ({@code waitForClosedDevices}).</li>
 * </ol>
 *
 * <p>State, all in {@link InternalApiConsts#NAMESPC_INTERNAL_CBT}:</p>
 * <ul>
 *   <li>Snapshot definition {@link InternalApiConsts#KEY_CBT_SESSION}: the name of the temporary resource
 *     definition. It marks the snapshot as read by a session: one session per snapshot, and the snapshot cannot be
 *     deleted before the session is finished.</li>
 *   <li>Temporary resource definition {@link InternalApiConsts#KEY_CBT_SESSION_SNAPSHOT} and
 *     {@link InternalApiConsts#KEY_CBT_SESSION_SOURCE_RSC}: the snapshot it is restored from. The snapshot's name
 *     also marks the resource definition as temporary resource of a session ({@link #isCbtSessionRscDfn}): the
 *     schedule and auto-snapshot services skip it and the satellites set its devices read-only.
 *     {@link InternalApiConsts#KEY_CBT_SESSION_NODE} and {@link InternalApiConsts#KEY_CBT_SESSION_SNAPSHOT_NODE}:
 *     the session and snapshot nodes. {@link InternalApiConsts#KEY_CBT_SESSION_STARTED}: the start time.</li>
 * </ul>
 *
 * <p>The temporary resource definition can be deleted or broken behind the session's back (e.g. a replica deleted):
 * show and extents requests then fail, finishing still cleans up (the close request does not depend on it).</p>
 *
 * <p>Idle sessions: an integration that crashed never finishes its session. The {@code CbtSessionCleanupTask}
 * therefore finishes the sessions that had no activity for longer than {@link ApiConsts#KEY_CBT_SESSION_IDLE_TIMEOUT}
 * ({@link #findIdleSessions}, {@link #finishIdleSession}). A session is active
 * <ul>
 *   <li>while a start or extents request of it is running and whenever an extents request arrives. Showing a
 *     session is no activity: a monitoring tool or a second integration that only looks at a session must not keep
 *     the session of a crashed integration alive,</li>
 *   <li>while a device of its temporary resource is reported as open, and</li>
 *   <li>while a node of its temporary resource is offline: the controller cannot tell whether the devices are read
 *     then, and the deletion would not get through either.</li>
 * </ul>
 * The {@link CbtSessionActivityTracker} keeps the time of the last activity in memory, so a controller restart
 * restarts the timeouts. Satellites report a device as open only if it stayed open for a moment: an integration
 * that reads with many short opens and without any extents request in between looks idle.</p>
 */
@Singleton
public class CtrlCbtSessionApiCallHandler
{
    public static final int DEFAULT_MAX_EXTENTS = 10_000;
    public static final String EXTENTS_MODE_DIRTY = "dirty";
    public static final String EXTENTS_MODE_ZERO = "zero";

    private static final String TMP_RSC_INFIX = "_cbt_";
    private static final int TMP_RSC_SOURCE_NAME_LEN = 36;
    /** 6 hex digits of random suffix */
    private static final int TMP_RSC_SUFFIX_BOUND = 0x1000000;
    private static final long KIB = 1024;
    /** How long finishing a session waits for its devices to be reported as closed */
    public static final Duration DEVICES_CLOSED_TIMEOUT = Duration.ofSeconds(10);
    /** Default of {@link ApiConsts#KEY_CBT_SESSION_IDLE_TIMEOUT} in minutes */
    public static final long DEFAULT_IDLE_TIMEOUT_MIN = 30;
    private static final String VAL_DRBD_QUORUM_OFF = "off";

    /** namespaces of the source's properties that would make LINSTOR act on the temporary resource on its own */
    private static final List<String> STRIPPED_NAMESPACES = List.of(
        ApiConsts.NAMESPC_AUTO_SNAPSHOT,
        InternalApiConsts.NAMESPC_SCHEDULE,
        ApiConsts.NAMESPC_BACKUP_SHIPPING,
        ApiConsts.NAMESPC_AUTOPLACER
    );

    private final ErrorReporter errorReporter;
    private final ScopeRunner scopeRunner;
    private final LockGuardFactory lockGuardFactory;
    private final CtrlApiDataLoader ctrlApiDataLoader;
    private final CtrlTransactionHelper ctrlTransactionHelper;
    private final CtrlSnapshotHelper ctrlSnapshotHelper;
    private final CtrlRscDfnApiCallHandler ctrlRscDfnApiCallHandler;
    private final CtrlSnapshotRestoreVlmDfnApiCallHandler ctrlSnapshotRestoreVlmDfnApiCallHandler;
    private final CtrlSnapshotRestoreApiCallHandler ctrlSnapshotRestoreApiCallHandler;
    private final CtrlRscCrtApiCallHandler ctrlRscCrtApiCallHandler;
    private final CtrlRscDfnDeleteApiCallHandler ctrlRscDfnDeleteApiCallHandler;
    private final EventWaiter eventWaiter;
    private final ResourceStateEvent resourceStateEvent;
    private final Scheduler scheduler;
    private final CbtSessionActivityTracker activityTracker;
    private final ResourceDefinitionRepository rscDfnRepo;
    private final SystemConfRepository systemConfRepo;

    @Inject
    public CtrlCbtSessionApiCallHandler(
        ErrorReporter errorReporterRef,
        ScopeRunner scopeRunnerRef,
        LockGuardFactory lockGuardFactoryRef,
        CtrlApiDataLoader ctrlApiDataLoaderRef,
        CtrlTransactionHelper ctrlTransactionHelperRef,
        CtrlSnapshotHelper ctrlSnapshotHelperRef,
        CtrlRscDfnApiCallHandler ctrlRscDfnApiCallHandlerRef,
        CtrlSnapshotRestoreVlmDfnApiCallHandler ctrlSnapshotRestoreVlmDfnApiCallHandlerRef,
        CtrlSnapshotRestoreApiCallHandler ctrlSnapshotRestoreApiCallHandlerRef,
        CtrlRscCrtApiCallHandler ctrlRscCrtApiCallHandlerRef,
        CtrlRscDfnDeleteApiCallHandler ctrlRscDfnDeleteApiCallHandlerRef,
        EventWaiter eventWaiterRef,
        ResourceStateEvent resourceStateEventRef,
        Scheduler schedulerRef,
        CbtSessionActivityTracker activityTrackerRef,
        ResourceDefinitionRepository rscDfnRepoRef,
        SystemConfRepository systemConfRepoRef
    )
    {
        errorReporter = errorReporterRef;
        scopeRunner = scopeRunnerRef;
        lockGuardFactory = lockGuardFactoryRef;
        ctrlApiDataLoader = ctrlApiDataLoaderRef;
        ctrlTransactionHelper = ctrlTransactionHelperRef;
        ctrlSnapshotHelper = ctrlSnapshotHelperRef;
        ctrlRscDfnApiCallHandler = ctrlRscDfnApiCallHandlerRef;
        ctrlSnapshotRestoreVlmDfnApiCallHandler = ctrlSnapshotRestoreVlmDfnApiCallHandlerRef;
        ctrlSnapshotRestoreApiCallHandler = ctrlSnapshotRestoreApiCallHandlerRef;
        ctrlRscCrtApiCallHandler = ctrlRscCrtApiCallHandlerRef;
        ctrlRscDfnDeleteApiCallHandler = ctrlRscDfnDeleteApiCallHandlerRef;
        eventWaiter = eventWaiterRef;
        resourceStateEvent = resourceStateEventRef;
        scheduler = schedulerRef;
        activityTracker = activityTrackerRef;
        rscDfnRepo = rscDfnRepoRef;
        systemConfRepo = systemConfRepoRef;
    }

    /**
     * Whether the resource definition is the temporary resource of a CBT session.
     */
    public static boolean isCbtSessionRscDfn(ResourceDefinition rscDfnRef)
    {
        return getProp(rscDfnRef.getProps(), InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT) != null;
    }

    /**
     * Starts the CBT session of the snapshot, see the class description.
     *
     * @param nodeNameStr the session node, where the integration reads the data. Without one, the session reads it
     *     on the snapshot node, picked as {@link #selectSnapshotNode} does.
     */
    public Mono<CbtSessionInfo> startSession(String rscNameStr, String snapNameStr, @Nullable String nodeNameStr)
    {
        ResourceName rscName = LinstorParsingUtils.asRscName(rscNameStr);
        SnapshotName snapName = LinstorParsingUtils.asSnapshotName(snapNameStr);
        return scopeRunner.fluxInTransactionalScope(
            "Prepare CBT session",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP).write(LockObj.RSC_DFN_MAP).build(),
            () -> Flux.just(prepareSessionInTransaction(rscName, snapName, nodeNameStr))
        )
            .next()
            .flatMap(
                // starting can take long (a thick restore copies the whole snapshot): not idle until it is done
                prepared -> Mono.using(
                    () ->
                    {
                        activityTracker.requestStarted(prepared.tmpRscName);
                        return prepared.tmpRscName;
                    },
                    ignored -> deploySession(prepared)
                        .then(sendSessionRequest(prepared.snapNode, InternalApiConsts.API_REQUEST_CBT_SESSION_OPEN,
                            rscName, snapName))
                        .then(showSession(rscNameStr, snapNameStr))
                        .onErrorResume(
                            exc -> cleanupSession(rscName, snapName)
                                .onErrorResume(cleanupExc ->
                                {
                                    errorReporter.reportError(cleanupExc);
                                    return Flux.empty();
                                })
                                .then(Mono.error(exc))
                        ),
                    activityTracker::requestFinished
                )
            );
    }

    public Mono<CbtSessionInfo> showSession(String rscNameStr, String snapNameStr)
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Show CBT session",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () -> Flux.just(getSessionInfo(rscNameStr, snapNameStr))
        ).next();
    }

    /**
     * Requests one page of the extents of a session's snapshot volume from the snapshot node.
     *
     * @param modeStr {@link #EXTENTS_MODE_DIRTY} or {@link #EXTENTS_MODE_ZERO}, case insensitive
     */
    public Mono<CbtExtentsInfo> getExtents(
        String rscNameStr,
        String snapNameStr,
        int vlmNr,
        long startOffset,
        int maxExtents,
        String modeStr
    )
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Get CBT extents",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () -> requestExtents(rscNameStr, snapNameStr, vlmNr, startOffset, maxExtents, modeStr)
        ).next();
    }

    public Flux<ApiCallRc> finishSession(String rscNameStr, String snapNameStr)
    {
        ResourceName rscName = LinstorParsingUtils.asRscName(rscNameStr);
        SnapshotName snapName = LinstorParsingUtils.asSnapshotName(snapNameStr);
        return scopeRunner.fluxInTransactionlessScope(
            "Finish CBT session",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () ->
            {
                // fails if there is no session
                getSessionRscName(loadSnapDfn(rscName, snapName));
                return Flux.<ApiCallRc>empty();
            }
        )
            .concatWith(cleanupSession(rscName, snapName))
            .concatWith(
                Flux.just(
                    ApiCallRcImpl.singleApiCallRc(
                        ApiConsts.DELETED,
                        "CBT session of snapshot '" + snapNameStr + "' of resource '" + rscNameStr + "' finished."
                    )
                )
            );
    }

    /**
     * The sessions that had no activity for longer than their idle timeout. Also notes the activity that only shows
     * up here (open devices, offline nodes) and forgets the sessions that are gone.
     *
     * <p>The caller has to hold the read locks of the nodes map and the resource definition map.</p>
     */
    public List<IdleCbtSession> findIdleSessions()
    {
        List<IdleCbtSession> idleSessions = new ArrayList<>();
        Set<ResourceName> tmpRscNames = new HashSet<>();
        for (ResourceDefinition rscDfn : rscDfnRepo.getMapForView().values())
        {
            for (SnapshotDefinition snapDfn : rscDfn.getSnapshotDfns())
            {
                @Nullable ResourceName tmpRscName = getSessionRscNameOrNull(snapDfn);
                if (tmpRscName != null)
                {
                    tmpRscNames.add(tmpRscName);
                    @Nullable IdleCbtSession idleSession = getIdleSession(snapDfn, tmpRscName);
                    if (idleSession != null)
                    {
                        idleSessions.add(idleSession);
                    }
                }
            }
        }
        activityTracker.retainAll(tmpRscNames);
        return idleSessions;
    }

    /**
     * Finishes the session as {@link #finishSession} does, unless it was finished or active since it was found. A
     * failure is only logged: the session then counts as active, so that it is found again after another timeout.
     */
    public Flux<ApiCallRc> finishIdleSession(IdleCbtSession idleSessionRef)
    {
        ResourceName rscName = idleSessionRef.rscName;
        SnapshotName snapName = idleSessionRef.snapName;
        ResourceName tmpRscName = idleSessionRef.tmpRscName;
        return scopeRunner.fluxInTransactionlessScope(
            "Finish idle CBT session",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () ->
            {
                Flux<ApiCallRc> flux = Flux.empty();
                @Nullable SnapshotDefinition snapDfn = ctrlApiDataLoader.loadSnapshotDfnOrNull(rscName, snapName);
                if (snapDfn != null && tmpRscName.equals(getSessionRscNameOrNull(snapDfn)))
                {
                    @Nullable IdleCbtSession idleSession = getIdleSession(snapDfn, tmpRscName);
                    if (idleSession != null)
                    {
                        errorReporter.logInfo(
                            "CBT session of snapshot '%s' of resource '%s' (temporary resource '%s') is idle for " +
                                "%s, finishing it",
                            snapName.displayValue,
                            rscName.displayValue,
                            tmpRscName.displayValue,
                            TimeUtils.formatDuration(Duration.ofMillis(idleSession.idleMs))
                        );
                        flux = cleanupSession(rscName, snapName);
                    }
                }
                return flux;
            }
        )
            .onErrorResume(exc ->
            {
                activityTracker.touch(tmpRscName);
                if (exc instanceof ApiRcException apiRcExc)
                {
                    // e.g. a device that is open although it was not reported as such
                    errorReporter.logWarning(
                        "Finishing the idle CBT session of snapshot '%s' of resource '%s' failed: %s",
                        snapName.displayValue,
                        rscName.displayValue,
                        apiRcExc.getApiCallRc()
                            .stream()
                            .map(ApiCallRc.RcEntry::getMessage)
                            .collect(Collectors.joining("; "))
                    );
                }
                else
                {
                    errorReporter.reportError(exc);
                }
                return Flux.empty();
            });
    }

    /**
     * Returns the session if it is idle for longer than its timeout.
     */
    private @Nullable IdleCbtSession getIdleSession(SnapshotDefinition snapDfn, ResourceName tmpRscName)
    {
        @Nullable IdleCbtSession ret = null;
        @Nullable ResourceDefinition tmpRscDfn = ctrlApiDataLoader.loadRscDfnOrNull(tmpRscName);
        long idleMs = getIdleMs(tmpRscName, tmpRscDfn);
        long timeoutMs = getIdleTimeoutMs(snapDfn.getResourceDefinition());
        if (timeoutMs > 0 && idleMs >= timeoutMs)
        {
            List<NodeName> nodeNames = new ArrayList<>();
            if (tmpRscDfn != null)
            {
                Iterator<Resource> rscIt = tmpRscDfn.iterateResource();
                while (rscIt.hasNext())
                {
                    nodeNames.add(rscIt.next().getNode().getName());
                }
            }
            ret = new IdleCbtSession(snapDfn.getResourceName(), snapDfn.getName(), tmpRscName, nodeNames, idleMs);
        }
        return ret;
    }

    /**
     * Returns for how many milliseconds the session is idle. A session that is in use in a way only the resource
     * states tell (see the class comment) is noted as active first.
     */
    private long getIdleMs(ResourceName tmpRscName, @Nullable ResourceDefinition tmpRscDfn)
    {
        boolean inUse = false;
        if (tmpRscDfn != null)
        {
            Iterator<Resource> rscIt = tmpRscDfn.iterateResource();
            while (rscIt.hasNext() && !inUse)
            {
                inUse = !rscIt.next().getNode().getPeer().isOnline();
            }
            inUse = inUse || tmpRscDfn.anyResourceInUseOrOpen().isPresent();
        }
        long idleMs;
        if (inUse)
        {
            activityTracker.touch(tmpRscName);
            idleMs = 0;
        }
        else
        {
            idleMs = activityTracker.getIdleMs(tmpRscName);
        }
        return idleMs;
    }

    /**
     * The idle timeout of the sessions of the given (source) resource definition in milliseconds, 0 if disabled.
     */
    private long getIdleTimeoutMs(ResourceDefinition rscDfn)
    {
        @Nullable String timeoutStr;
        try
        {
            timeoutStr = new PriorityProps(
                rscDfn.getProps(),
                rscDfn.getResourceGroup().getProps(),
                systemConfRepo.getCtrlConfForView()
            ).getProp(ApiConsts.KEY_CBT_SESSION_IDLE_TIMEOUT, ApiConsts.NAMESPC_CBT);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        // a duration like "40m" or "0", as the property rules ensure. A number without unit has no meaning here
        return timeoutStr == null ?
            TimeUnit.MINUTES.toMillis(DEFAULT_IDLE_TIMEOUT_MIN) :
            TimeUtils.parseDuration(timeoutStr, null).toMillis();
    }

    private PreparedSession prepareSessionInTransaction(
        ResourceName rscName,
        SnapshotName snapName,
        @Nullable String nodeNameStr
    )
    {
        try
        {
            ResourceDefinition rscDfn = ctrlApiDataLoader.loadRscDfn(rscName);
            SnapshotDefinition snapDfn = ctrlApiDataLoader.loadSnapshotDfn(rscDfn, snapName);
            @Nullable Node node = nodeNameStr == null ? null : ctrlApiDataLoader.loadNode(nodeNameStr);

            if (!snapDfn.getFlags().isSet(SnapshotDefinition.Flags.CBT))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_CBT_FULL_BACKUP_REQUIRED,
                        describe(rscName, snapName) + " is not a CBT snapshot."
                    )
                        .setCorrection("Make a full backup.")
                        .setSkipErrorReport(true)
                        .build()
                );
            }
            ctrlSnapshotHelper.ensureSnapshotSuccessful(snapDfn);
            @Nullable String existingSession = getProp(snapDfn.getSnapDfnProps(), InternalApiConsts.KEY_CBT_SESSION);
            if (existingSession != null)
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_IN_USE,
                        describe(rscName, snapName) + " already has a CBT session (resource '" + existingSession +
                            "')."
                    )
                        .setSkipErrorReport(true)
                        .build()
                );
            }
            if (node != null && !node.getPeer().isOnline())
            {
                throw new ApiRcException(
                    ApiCallRcImpl.simpleEntry(
                        ApiConsts.FAIL_NOT_CONNECTED,
                        "Node '" + nodeNameStr + "' is not connected.",
                        true
                    )
                );
            }
            final Node snapNode = selectSnapshotNode(snapDfn, node);
            final Node sessionNode = node == null ? snapNode : node;

            ResourceName tmpRscName = generateTmpRscName(rscName);
            List<String> layerStack = new ArrayList<>();
            for (DeviceLayerKind kind : rscDfn.getLayerStack())
            {
                layerStack.add(kind.name());
            }
            ApiCallRcImpl responses = new ApiCallRcImpl();
            ResourceDefinition tmpRscDfn = ctrlRscDfnApiCallHandler.createResourceDefinition(
                tmpRscName.displayValue,
                null,
                Collections.emptyMap(),
                Collections.emptyList(),
                layerStack,
                null,
                rscDfn.getResourceGroup().getName().displayValue,
                true,
                responses,
                false
            );
            if (tmpRscDfn == null)
            {
                throw new ApiRcException(responses);
            }
            ctrlSnapshotRestoreVlmDfnApiCallHandler.restoreVlmDfnsInTransaction(snapDfn, tmpRscDfn, responses);

            snapDfn.getSnapDfnProps().setProp(
                InternalApiConsts.KEY_CBT_SESSION,
                tmpRscName.displayValue,
                InternalApiConsts.NAMESPC_INTERNAL_CBT
            );
            Props tmpProps = tmpRscDfn.getProps();
            setCbtProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_SOURCE_RSC, rscName.displayValue);
            setCbtProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT, snapName.displayValue);
            setCbtProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_NODE, sessionNode.getName().displayValue);
            setCbtProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT_NODE, snapNode.getName().displayValue);
            setCbtProp(
                tmpProps,
                InternalApiConsts.KEY_CBT_SESSION_STARTED,
                Long.toString(System.currentTimeMillis())
            );

            ctrlTransactionHelper.commit();
            return new PreparedSession(rscName, snapName, tmpRscName, snapNode.getName(), sessionNode.getName());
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

    /**
     * The diskful replica of the temporary resource goes to a node holding the snapshot. The node needs the source
     * resource (diskful) and has to be online. The given node comes first, then a node where the source resource is
     * not in use, so that the backup's reads do not load the node of the workload, then any other.
     */
    private Node selectSnapshotNode(SnapshotDefinition snapDfn, @Nullable Node preferredNode)
    {
        ResourceDefinition rscDfn = snapDfn.getResourceDefinition();
        @Nullable Node ret = null;
        int retRank = Integer.MAX_VALUE;
        for (Snapshot snap : snapDfn.getAllSnapshots())
        {
            Node snapNode = snap.getNode();
            @Nullable Resource rsc = rscDfn.getResource(snapNode.getName());
            if (rsc != null && !rsc.isDrbdDiskless() && !snap.getFlags().isSet(Snapshot.Flags.DELETE) &&
                snapNode.getPeer().isOnline())
            {
                int rank;
                if (snapNode.equals(preferredNode))
                {
                    rank = 0;
                }
                else if (rscDfn.anyResourceInUse(rsc::equals).isEmpty())
                {
                    rank = 1;
                }
                else
                {
                    rank = 2;
                }
                if (rank < retRank)
                {
                    ret = snapNode;
                    retRank = rank;
                }
            }
        }
        if (ret == null)
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_NOT_CONNECTED,
                    "No online node holds " + describe(rscDfn.getName(), snapDfn.getName()) +
                        " together with a diskful replica of the resource.",
                    true
                )
            );
        }
        return ret;
    }

    private ResourceName generateTmpRscName(ResourceName rscName)
    {
        String base = rscName.displayValue.length() > TMP_RSC_SOURCE_NAME_LEN ?
            rscName.displayValue.substring(0, TMP_RSC_SOURCE_NAME_LEN) :
            rscName.displayValue;
        ResourceName ret;
        do
        {
            ret = LinstorParsingUtils.asRscName(
                base + TMP_RSC_INFIX + String.format("%06x", ThreadLocalRandom.current().nextInt(TMP_RSC_SUFFIX_BOUND))
            );
        }
        while (ctrlApiDataLoader.loadRscDfnOrNull(ret) != null);
        return ret;
    }

    /**
     * Restores the snapshot into the temporary resource definition, adds the diskless replica and then prevents
     * further resources in it. The flag cannot be set earlier: the restore clears it and it would also reject the
     * diskless replica.
     */
    private Mono<Void> deploySession(PreparedSession preparedRef)
    {
        Flux<ApiCallRc> flux = ctrlSnapshotRestoreApiCallHandler.restoreSnapshotForCbtSession(
            preparedRef.snapNode.displayValue,
            preparedRef.srcRscName,
            preparedRef.snapName,
            preparedRef.tmpRscName,
            this::prepareTmpRscDfn
        );
        if (!preparedRef.snapNode.equals(preparedRef.sessionNode))
        {
            flux = flux.concatWith(
                ctrlRscCrtApiCallHandler.createResource(
                    List.of(
                        new ResourceWithPayloadPojo(
                            new RscPojo(
                                preparedRef.tmpRscName.displayValue,
                                preparedRef.sessionNode.displayValue,
                                Resource.Flags.DRBD_DISKLESS.flagValue,
                                Collections.emptyMap()
                            ),
                            Collections.emptyList(),
                            null,
                            null,
                            null,
                            false
                        )
                    ),
                    null,
                    false,
                    Collections.emptyList(),
                    false
                )
            );
        }
        /*
         * Only the errors matter: the caller answers with the session itself, the success messages of the restore and
         * of the diskless resource creation are dropped.
         */
        return flux.collectList()
            .flatMap(rcList ->
            {
                ApiCallRcImpl merged = new ApiCallRcImpl();
                rcList.forEach(merged::addEntries);
                return merged.hasErrors() ? Mono.error(new ApiRcException(merged)) : Mono.empty();
            })
            .then(
                scopeRunner.fluxInTransactionalScope(
                    "Prevent resources of CBT session",
                    lockGuardFactory.createDeferred().write(LockObj.RSC_DFN_MAP).build(),
                    () -> preventResourceCreationInTransaction(preparedRef.tmpRscName)
                ).then()
            );
    }

    private Flux<ApiCallRc> preventResourceCreationInTransaction(ResourceName tmpRscNameRef)
    {
        try
        {
            ctrlApiDataLoader.loadRscDfn(tmpRscNameRef)
                .getFlags()
                .enableFlags(ResourceDefinition.Flags.PREVENT_RESOURCE_CREATION);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
        ctrlTransactionHelper.commit();
        return Flux.empty();
    }

    /**
     * Removes or overrides what the restore copied from the source and would make LINSTOR act on the temporary
     * resource on its own (snapshots, shipping, placement, quorum, balancing). The temporary resource definition
     * stays in the source's resource group, so whatever the group or the controller could enable is set explicitly
     * on the resource definition. The schedule and auto-snapshot services skip temporary resources anyway, so their
     * namespaces are only removed.
     */
    private void prepareTmpRscDfn(ResourceDefinition tmpRscDfnRef)
        throws InvalidKeyException, InvalidValueException, DatabaseException
    {
        Props props = tmpRscDfnRef.getProps();
        for (String namespace : STRIPPED_NAMESPACES)
        {
            props.removeNamespace(namespace);
        }
        props.setProp(ApiConsts.KEY_BALANCE_AFTER_RESTORE, ApiConsts.VAL_FALSE, ApiConsts.NAMESPC_SNAPSHOT);
        props.setProp(ApiConsts.KEY_BALANCE_AFTER_CLONE, ApiConsts.VAL_FALSE, ApiConsts.NAMESPC_CLONE);
        // DRBD's read-only open on a Secondary needs quorum. Set by "the user", so auto-quorum leaves it alone.
        props.setProp(
            InternalApiConsts.KEY_DRBD_QUORUM,
            VAL_DRBD_QUORUM_OFF,
            ApiConsts.NAMESPC_DRBD_RESOURCE_OPTIONS
        );
        props.setProp(
            ApiConsts.KEY_QUORUM_SET_BY,
            InternalApiConsts.SET_BY_VALUE_USER,
            ApiConsts.NAMESPC_INTERNAL_DRBD
        );
        props.setProp(ApiConsts.KEY_DRBD_AUTO_ADD_QUORUM_TIEBREAKER, ApiConsts.VAL_FALSE,
            ApiConsts.NAMESPC_DRBD_OPTIONS);
        props.setProp(ApiConsts.KEY_DRBD_AUTO_DISKFUL, "-1", ApiConsts.NAMESPC_DRBD_OPTIONS);
        props.setProp(ApiConsts.KEY_BALANCE_RESOURCES_ENABLED, ApiConsts.VAL_FALSE);
    }

    /**
     * Closes the snapshot, deletes the temporary resource definition (if it still exists) and removes the session mark
     * from the snapshot definition. If the deletion fails, the mark stays, so that the cleanup can be retried, and
     * the returned flux fails with the deletion's errors.
     */
    private Flux<ApiCallRc> cleanupSession(ResourceName rscName, SnapshotName snapName)
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Clean up CBT session",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () -> closeSnapshotAndDeleteTmpRscDfn(rscName, snapName)
        )
            .collectList()
            .flatMapMany(rcList ->
            {
                ApiCallRcImpl merged = new ApiCallRcImpl();
                rcList.forEach(merged::addEntries);
                return merged.hasErrors() ?
                    Flux.error(new ApiRcException(merged)) :
                    Flux.fromIterable(rcList).concatWith(removeSessionMark(rscName, snapName));
            });
    }

    private Flux<ApiCallRc> closeSnapshotAndDeleteTmpRscDfn(ResourceName rscName, SnapshotName snapName)
    {
        SnapshotDefinition snapDfn = loadSnapDfn(rscName, snapName);
        @Nullable String tmpRscNameStr = getProp(snapDfn.getSnapDfnProps(), InternalApiConsts.KEY_CBT_SESSION);
        Flux<ApiCallRc> flux = Flux.empty();
        if (tmpRscNameStr != null)
        {
            /*
             * Only the temporary resource definition knows the snapshot node, but it might have been deleted already.
             * Closing is a no-op on a node without the session, so all nodes holding the snapshot get the request.
             * Offline nodes close their sessions when they reconnect.
             */
            for (Snapshot snap : snapDfn.getAllSnapshots())
            {
                Node node = snap.getNode();
                if (node.getPeer().isOnline())
                {
                    flux = flux.concatWith(closeSnapshot(node.getName(), rscName, snapName));
                }
            }
            if (ctrlApiDataLoader.loadRscDfnOrNull(tmpRscNameStr) != null)
            {
                // reports its failures as error entries
                flux = flux
                    .concatWith(waitForClosedDevices(tmpRscNameStr))
                    .concatWith(ctrlRscDfnDeleteApiCallHandler.deleteResourceDefinition(tmpRscNameStr));
            }
        }
        return flux;
    }

    /**
     * Completes as soon as no resource of the temporary resource definition is reported as in use or open, at the
     * latest after {@link #DEVICES_CLOSED_TIMEOUT}. The satellites report that a device was closed with a short delay
     * (longer if the controller has a lot of events to work off): an integration that closes the device and finishes
     * the session right away must not be told that the device is still in use. Whether a device really stayed open is
     * left to the deletion to check and to report.
     */
    private Flux<ApiCallRc> waitForClosedDevices(String tmpRscNameStr)
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Wait for closed CBT session devices",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP, LockObj.RSC_DFN_MAP).build(),
            () ->
            {
                List<Mono<ResourceState>> closedMonos = new ArrayList<>();
                @Nullable ResourceDefinition tmpRscDfn = ctrlApiDataLoader.loadRscDfnOrNull(tmpRscNameStr);
                if (tmpRscDfn != null)
                {
                    Iterator<Resource> rscIt = tmpRscDfn.iterateResource();
                    while (rscIt.hasNext())
                    {
                        Resource rsc = rscIt.next();
                        if (tmpRscDfn.anyResourceInUseOrOpen(rsc::equals).isPresent())
                        {
                            closedMonos.add(
                                eventWaiter
                                    .waitForStream(
                                        resourceStateEvent.get(),
                                        ObjectIdentifier.resource(rsc.getNode().getName(), tmpRscDfn.getName())
                                    )
                                    .filter(CtrlCbtSessionApiCallHandler::isClosed)
                                    .next()
                            );
                        }
                    }
                }
                return Mono.when(closedMonos)
                    .timeout(DEVICES_CLOSED_TIMEOUT, scheduler)
                    // also if the satellite went offline: the deletion decides what that means
                    .onErrorResume(ignored -> Mono.empty())
                    .thenMany(Flux.<ApiCallRc>empty());
            }
        );
    }

    private static boolean isClosed(ResourceState rscState)
    {
        return !Boolean.TRUE.equals(rscState.getInUse()) && !Boolean.TRUE.equals(rscState.getOpen());
    }

    private Flux<ApiCallRc> closeSnapshot(NodeName nodeName, ResourceName rscName, SnapshotName snapName)
    {
        return sendSessionRequest(nodeName, InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE, rscName, snapName)
            .onErrorResume(ApiRcException.class, exc ->
            {
                // a node that went offline closes its sessions when it reconnects, and a satellite forgets the
                // session also if closing it failed: keeping the session does not help
                errorReporter.reportError(exc);
                return Mono.empty();
            })
            .thenMany(Flux.empty());
    }

    private Flux<ApiCallRc> removeSessionMark(ResourceName rscName, SnapshotName snapName)
    {
        return scopeRunner.fluxInTransactionalScope(
            "Remove CBT session",
            lockGuardFactory.createDeferred().write(LockObj.RSC_DFN_MAP).build(),
            () ->
            {
                @Nullable SnapshotDefinition snapDfn = ctrlApiDataLoader.loadSnapshotDfnOrNull(
                    rscName.displayValue,
                    snapName.displayValue
                );
                if (snapDfn != null)
                {
                    @Nullable ResourceName tmpRscName = getSessionRscNameOrNull(snapDfn);
                    snapDfn.getSnapDfnProps().removeProp(
                        InternalApiConsts.KEY_CBT_SESSION,
                        InternalApiConsts.NAMESPC_INTERNAL_CBT
                    );
                    ctrlTransactionHelper.commit();
                    if (tmpRscName != null)
                    {
                        activityTracker.remove(tmpRscName);
                    }
                }
                return Flux.<ApiCallRc>empty();
            }
        );
    }

    private CbtSessionInfo getSessionInfo(String rscNameStr, String snapNameStr)
    {
        SnapshotDefinition snapDfn = loadSnapDfn(
            LinstorParsingUtils.asRscName(rscNameStr),
            LinstorParsingUtils.asSnapshotName(snapNameStr)
        );
        String tmpRscNameStr = getSessionRscName(snapDfn);
        ResourceDefinition tmpRscDfn = loadTmpRscDfn(tmpRscNameStr);
        ReadOnlyProps tmpProps = tmpRscDfn.getProps();
        String sessionNodeStr = getRequiredProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_NODE);
        String snapNodeStr = getRequiredProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT_NODE);

        /*
         * The integration reads the devices of the session node's replica (sessionRsc), which reads the data of the
         * snapshot node's diskful replica (snapRsc, the same resource if both nodes are the same). The diskful replica
         * is the only one holding the restored data: without either of them (or a volume of them) the session has no
         * data path anymore and cannot be repaired, a new session has to be started.
         */
        @Nullable Resource sessionRsc = tmpRscDfn.getResource(LinstorParsingUtils.asNodeName(sessionNodeStr));
        @Nullable Resource snapRsc = tmpRscDfn.getResource(LinstorParsingUtils.asNodeName(snapNodeStr));
        if (sessionRsc == null || snapRsc == null)
        {
            throw sessionBroken(tmpRscNameStr, "a replica of it was deleted");
        }
        List<CbtSessionVolumeInfo> volumes = new ArrayList<>();
        Iterator<Volume> vlmIt = sessionRsc.iterateVolumes();
        while (vlmIt.hasNext())
        {
            Volume vlm = vlmIt.next();
            @Nullable Volume snapVlm = snapRsc.getVolume(vlm.getVolumeNumber());
            if (snapVlm == null)
            {
                throw sessionBroken(tmpRscNameStr, "volume " + vlm.getVolumeNumber().value + " of it was deleted");
            }
            /*
             * The readable size is the usable size of the diskful replica's DRBD device (DRBD hides its metadata),
             * as its satellite reported it. The volume definition's size is the fallback until the report arrived.
             */
            long sizeKib = snapVlm.isUsableSizeSet() ?
                snapVlm.getUsableSize() :
                vlm.getVolumeDefinition().getVolumeSize();
            volumes.add(new CbtSessionVolumeInfo(vlm.getVolumeNumber().value, vlm.getDevicePath(), sizeKib * KIB));
        }
        long idleTimeoutMs = getIdleTimeoutMs(snapDfn.getResourceDefinition());
        @Nullable Long expiresAt = null;
        if (idleTimeoutMs > 0)
        {
            // showing is no activity (see the class comment), a running start request is
            long idleMs = getIdleMs(LinstorParsingUtils.asRscName(tmpRscNameStr), tmpRscDfn);
            expiresAt = scheduler.now(TimeUnit.MILLISECONDS) - idleMs + idleTimeoutMs;
        }
        return new CbtSessionInfo(
            tmpRscNameStr,
            sessionNodeStr,
            getRequiredProp(snapDfn.getSnapDfnProps(), ApiConsts.KEY_CBT_ID, ApiConsts.NAMESPC_CBT),
            volumes,
            Long.parseLong(getRequiredProp(tmpProps, InternalApiConsts.KEY_CBT_SESSION_STARTED)),
            expiresAt
        );
    }

    private Flux<CbtExtentsInfo> requestExtents(
        String rscNameStr,
        String snapNameStr,
        int vlmNr,
        long startOffset,
        int maxExtents,
        String modeStr
    )
    {
        if (startOffset < 0 || maxExtents < 1 || maxExtents > InternalApiConsts.CBT_MAX_EXTENTS_LIMIT)
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_INVLD_REQUEST,
                    "start_offset must not be negative and max_extents must be between 1 and " +
                        InternalApiConsts.CBT_MAX_EXTENTS_LIMIT + ".",
                    true
                )
            );
        }
        MsgIntReqCbtExtents.Mode mode;
        if (EXTENTS_MODE_DIRTY.equalsIgnoreCase(modeStr))
        {
            mode = MsgIntReqCbtExtents.Mode.DIRTY;
        }
        else if (EXTENTS_MODE_ZERO.equalsIgnoreCase(modeStr))
        {
            mode = MsgIntReqCbtExtents.Mode.ZERO;
        }
        else
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_INVLD_REQUEST,
                    "mode must be '" + EXTENTS_MODE_DIRTY + "' or '" + EXTENTS_MODE_ZERO + "', not '" + modeStr + "'.",
                    true
                )
            );
        }
        ResourceName rscName = LinstorParsingUtils.asRscName(rscNameStr);
        SnapshotName snapName = LinstorParsingUtils.asSnapshotName(snapNameStr);
        SnapshotDefinition snapDfn = loadSnapDfn(rscName, snapName);
        String tmpRscNameStr = getSessionRscName(snapDfn);
        ResourceName tmpRscName = LinstorParsingUtils.asRscName(tmpRscNameStr);
        activityTracker.touch(tmpRscName);
        if (snapDfn.getSnapshotVolumeDefinition(LinstorParsingUtils.asVlmNr(vlmNr)) == null)
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_NOT_FOUND_SNAPSHOT_VLM_DFN,
                    describe(rscName, snapName) + " has no volume " + vlmNr + ".",
                    true
                )
            );
        }
        NodeName snapNodeName = LinstorParsingUtils.asNodeName(
            getRequiredProp(loadTmpRscDfn(tmpRscNameStr).getProps(), InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT_NODE)
        );
        Peer peer = ctrlApiDataLoader.loadNode(snapNodeName).getPeer();
        byte[] reqMsg = toBytes(
            MsgIntReqCbtExtents.newBuilder()
                .setRscName(rscName.displayValue)
                .setSnapName(snapName.displayValue)
                .setVlmNr(vlmNr)
                .setStartOffset(startOffset)
                .setMaxExtents(maxExtents)
                .setMode(mode)
                .build()
        );
        // a dump can take minutes: not idle until the satellite answered
        return Flux.using(
            () ->
            {
                activityTracker.requestStarted(tmpRscName);
                return tmpRscName;
            },
            ignored -> peer.apiCall(InternalApiConsts.API_REQUEST_CBT_EXTENTS, reqMsg)
                .onErrorMap(PeerNotConnectedException.class, exc -> notConnected(snapNodeName))
                .switchIfEmpty(Flux.error(() -> notConnected(snapNodeName)))
                .map(this::parseExtents),
            activityTracker::requestFinished
        );
    }

    private CbtExtentsInfo parseExtents(ByteArrayInputStream dataIn)
    {
        MsgIntCbtExtents msg;
        try
        {
            msg = MsgIntCbtExtents.parseDelimitedFrom(dataIn);
        }
        catch (IOException exc)
        {
            throw new ImplementationError(exc);
        }
        throwIfErrors(msg.getErrorsList());
        // no dirty flags in zero mode
        boolean hasDirty = msg.getDirtyCount() > 0;
        List<CbtExtentInfo> extents = new ArrayList<>(msg.getStartsCount());
        for (int idx = 0; idx < msg.getStartsCount(); ++idx)
        {
            extents.add(
                new CbtExtentInfo(
                    msg.getStarts(idx),
                    msg.getLengths(idx),
                    hasDirty ? msg.getDirty(idx) : null,
                    msg.getZero(idx)
                )
            );
        }
        return new CbtExtentsInfo(
            msg.getBaseCbtId().isEmpty() ? null : msg.getBaseCbtId(),
            msg.getSince().isEmpty() ? null : msg.getSince(),
            msg.getVolumeSize(),
            extents,
            msg.hasNextOffset() ? msg.getNextOffset() : null
        );
    }

    /**
     * Sends an open or close request for the session's snapshot to the node holding it and fails with the
     * satellite's errors.
     */
    private Mono<Void> sendSessionRequest(
        NodeName snapNodeName,
        String apiCallName,
        ResourceName rscName,
        SnapshotName snapName
    )
    {
        return scopeRunner.fluxInTransactionlessScope(
            "Send CBT session request",
            lockGuardFactory.createDeferred().read(LockObj.NODES_MAP).build(),
            () ->
            {
                Peer peer = ctrlApiDataLoader.loadNode(snapNodeName).getPeer();
                byte[] reqMsg = toBytes(
                    MsgIntReqCbtSession.newBuilder()
                        .setRscName(rscName.displayValue)
                        .setSnapName(snapName.displayValue)
                        .build()
                );
                return peer.apiCall(apiCallName, reqMsg)
                    .onErrorMap(PeerNotConnectedException.class, exc -> notConnected(snapNodeName))
                    .switchIfEmpty(Flux.error(() -> notConnected(snapNodeName)))
                    .map(dataIn ->
                    {
                        try
                        {
                            throwIfErrors(MsgIntCbtSession.parseDelimitedFrom(dataIn).getErrorsList());
                        }
                        catch (IOException exc)
                        {
                            throw new ImplementationError(exc);
                        }
                        return dataIn;
                    });
            }
        ).then();
    }

    private static void throwIfErrors(List<ApiCallResponse> errorsRef)
    {
        if (!errorsRef.isEmpty())
        {
            ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
            for (ApiCallResponse msgApiCallResponse : errorsRef)
            {
                apiCallRc.addEntry(ProtoDeserializationUtils.parseApiCallRc(msgApiCallResponse, ""));
            }
            throw new ApiRcException(apiCallRc);
        }
    }

    private static byte[] toBytes(Message msgRef)
    {
        try
        {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            msgRef.writeDelimitedTo(baos);
            return baos.toByteArray();
        }
        catch (IOException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    private SnapshotDefinition loadSnapDfn(ResourceName rscName, SnapshotName snapName)
    {
        return ctrlApiDataLoader.loadSnapshotDfn(ctrlApiDataLoader.loadRscDfn(rscName), snapName);
    }

    private String getSessionRscName(SnapshotDefinition snapDfn)
    {
        @Nullable String tmpRscNameStr = getProp(snapDfn.getSnapDfnProps(), InternalApiConsts.KEY_CBT_SESSION);
        if (tmpRscNameStr == null)
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_NOT_FOUND_RSC_DFN,
                    describe(snapDfn.getResourceName(), snapDfn.getName()) + " has no CBT session.",
                    true
                )
            );
        }
        return tmpRscNameStr;
    }

    private static @Nullable ResourceName getSessionRscNameOrNull(SnapshotDefinition snapDfn)
    {
        @Nullable String tmpRscNameStr = getProp(snapDfn.getSnapDfnProps(), InternalApiConsts.KEY_CBT_SESSION);
        return tmpRscNameStr == null ? null : LinstorParsingUtils.asRscName(tmpRscNameStr);
    }

    private ResourceDefinition loadTmpRscDfn(String tmpRscNameStr)
    {
        @Nullable ResourceDefinition tmpRscDfn = ctrlApiDataLoader.loadRscDfnOrNull(tmpRscNameStr);
        if (tmpRscDfn == null)
        {
            throw sessionBroken(tmpRscNameStr, "it was deleted");
        }
        return tmpRscDfn;
    }

    private static ApiRcException sessionBroken(String tmpRscNameStr, String reasonRef)
    {
        return new ApiRcException(
            ApiCallRcImpl.entryBuilder(
                ApiConsts.FAIL_NOT_FOUND_RSC_DFN,
                "The temporary resource '" + tmpRscNameStr + "' of the CBT session is unusable: " + reasonRef + "."
            )
                .setCorrection("Finish the CBT session and start a new one.")
                .setSkipErrorReport(true)
                .build()
        );
    }

    private static ApiRcException notConnected(NodeName nodeNameRef)
    {
        return new ApiRcException(
            ApiCallRcImpl.simpleEntry(
                ApiConsts.FAIL_NOT_CONNECTED,
                "Node '" + nodeNameRef.displayValue + "' holding the snapshot of the CBT session is not connected.",
                true
            )
        );
    }

    private static String describe(ResourceName rscName, SnapshotName snapName)
    {
        return "Snapshot '" + snapName.displayValue + "' of resource '" + rscName.displayValue + "'";
    }

    private static void setCbtProp(Props propsRef, String keyRef, String valueRef)
        throws InvalidKeyException, InvalidValueException, DatabaseException
    {
        propsRef.setProp(keyRef, valueRef, InternalApiConsts.NAMESPC_INTERNAL_CBT);
    }

    private static @Nullable String getProp(ReadOnlyProps propsRef, String keyRef)
    {
        return getProp(propsRef, keyRef, InternalApiConsts.NAMESPC_INTERNAL_CBT);
    }

    private static @Nullable String getProp(ReadOnlyProps propsRef, String keyRef, String namespaceRef)
    {
        try
        {
            return propsRef.getProp(keyRef, namespaceRef);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    private static String getRequiredProp(ReadOnlyProps propsRef, String keyRef)
    {
        return getRequiredProp(propsRef, keyRef, InternalApiConsts.NAMESPC_INTERNAL_CBT);
    }

    private static String getRequiredProp(ReadOnlyProps propsRef, String keyRef, String namespaceRef)
    {
        @Nullable String value = getProp(propsRef, keyRef, namespaceRef);
        if (value == null)
        {
            throw new ImplementationError("Property " + namespaceRef + "/" + keyRef + " of a CBT session is missing");
        }
        return value;
    }

    private record PreparedSession(
        ResourceName srcRscName,
        SnapshotName snapName,
        ResourceName tmpRscName,
        NodeName snapNode,
        NodeName sessionNode
    )
    {
    }

    /**
     * A session as the show request returns it.
     *
     * @param startedAt start of the session, epoch milliseconds
     * @param expiresAt when the session is finished automatically unless it is active until then, epoch
     *     milliseconds; null without an idle timeout
     */
    public record CbtSessionInfo(
        String rscName,
        String nodeName,
        String cbtId,
        List<CbtSessionVolumeInfo> volumes,
        long startedAt,
        @Nullable Long expiresAt
    )
    {
    }

    /**
     * A session without activity for longer than its idle timeout.
     *
     * @param nodeNames the nodes of the temporary resource
     */
    public record IdleCbtSession(
        ResourceName rscName,
        SnapshotName snapName,
        ResourceName tmpRscName,
        List<NodeName> nodeNames,
        long idleMs
    )
    {
    }

    public record CbtSessionVolumeInfo(int vlmNr, String devicePath, long sizeBytes)
    {
    }

    public record CbtExtentsInfo(
        @Nullable String baseCbtId,
        @Nullable String since,
        long volumeSize,
        List<CbtExtentInfo> extents,
        @Nullable Long nextOffset
    )
    {
    }

    /**
     * A range of a volume in bytes.
     *
     * @param dirty changed since the previous CBT snapshot, null in zero mode
     * @param zero never written since the DRBD metadata was created
     */
    public record CbtExtentInfo(long start, long length, @Nullable Boolean dirty, boolean zero)
    {
    }
}
