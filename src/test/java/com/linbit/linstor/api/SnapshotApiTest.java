package com.linbit.linstor.api;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.utils.AbsApiCallTester;
import com.linbit.linstor.backupshipping.BackupShippingUtils;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlCbtSessionApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlCbtSessionApiCallHandler.CbtSessionInfo;
import com.linbit.linstor.core.apicallhandler.controller.CtrlCbtSessionApiCallHandler.IdleCbtSession;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlSnapshotApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlSnapshotCrtApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlSnapshotDeleteApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlSnapshotRestoreApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlSnapshotRollbackApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.helpers.CbtSessionActivityTracker;
import com.linbit.linstor.core.apicallhandler.controller.req.CreateMultiSnapRequest;
import com.linbit.linstor.core.apicallhandler.controller.req.CreateMultiSnapRequest.SnapReq;
import com.linbit.linstor.core.apicallhandler.response.ApiOperation;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.apicallhandler.response.ResponseContext;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.identifier.SnapshotName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.FreeSpaceMgr;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.SnapshotVolumeDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.proto.javainternal.s2c.MsgIntCbtSessionOuterClass.MsgIntCbtSession;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.satellitestate.SatelliteVolumeState;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.scheduler.VirtualTimeScheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings("checkstyle:magicnumber")
public class SnapshotApiTest extends ApiTestBase
{
    private static final String TEST_NODE_NAME = "TestSatellite";
    private static final String TEST_NODE_2_NAME = "TestSatellite2";
    private static final String TEST_NODE_3_NAME = "TestSatellite3";
    private static final String TEST_RSC_NAME = "TestRsc";
    private static final String TEST_TARGET_RSC_NAME = "TargetRsc";
    private static final String TEST_SP_NAME = "TestStorPool";
    private static final String TEST_SNAP_NAME = "snap1";
    private static final String SHARED_RSC_NAME = "SharedRsc";
    private static final String SHARED_SP_NAME = "SharedPool";
    private static final String SHARED_SPACE_NAME = "SharedSpace";
    private static final long CBT_SESSION_STARTED = 1_700_000_000_000L;

    @Inject
    private Provider<CtrlSnapshotCrtApiCallHandler> snapCrtApiCallHandlerProvider;
    @Inject
    private Provider<CtrlSnapshotDeleteApiCallHandler> snapDelApiCallHandlerProvider;
    @Inject
    private Provider<CtrlSnapshotRestoreApiCallHandler> snapRestoreApiCallHandlerProvider;
    @Inject
    private Provider<CtrlSnapshotRollbackApiCallHandler> snapRollbackApiCallHandlerProvider;
    @Inject
    private Provider<CtrlCbtSessionApiCallHandler> cbtSessionApiCallHandlerProvider;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private ResourceStateEvent resourceStateEvent;
    @Inject
    private CbtSessionActivityTracker cbtSessionActivityTracker;


    @Mock
    protected Peer mockSatellite;

    @Mock
    protected Peer mockSatellite2;

    @Mock
    protected Peer mockSatellite3;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final NodeName testNodeName;
    private final NodeName testNode2Name;
    private final NodeName testNode3Name;
    private final ResourceName testRscName;
    private final ResourceName sharedRscName;
    private final SnapshotName testSnapName;
    private final StorPoolName testStorPoolName;

    private Node testNode;
    private Node testNode2;
    private Node testNode3;
    private SatelliteState satelliteState;
    private SatelliteState satelliteState2;
    private SatelliteState satelliteState3;

    public SnapshotApiTest() throws Exception
    {
        testNodeName = new NodeName(TEST_NODE_NAME);
        testNode2Name = new NodeName(TEST_NODE_2_NAME);
        testNode3Name = new NodeName(TEST_NODE_3_NAME);
        testRscName = new ResourceName(TEST_RSC_NAME);
        sharedRscName = new ResourceName(SHARED_RSC_NAME);
        testSnapName = new SnapshotName(TEST_SNAP_NAME);
        testStorPoolName = new StorPoolName(TEST_SP_NAME);
        // bound by setUp
        scheduler = new TickingScheduler();
    }

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        satelliteState = new SatelliteState();

        stubSatellitePeer(mockSatellite, mockExtToolsMgr, satelliteState, false);
        stubAllExtToolsSupported(mockExtToolsMgr);
        // the first versions with changed block tracking
        stubDrbdVersions(new ExtToolsInfo.Version(9, 3, 5), new ExtToolsInfo.Version(9, 36, 0));
        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(any()))
            .thenReturn(Mono.just(Collections.emptyMap()));

        testNode = nodeFactory.create(
            testNodeName,
            Node.Type.SATELLITE,
            null
        );
        testNode.setPeer(mockSatellite);
        nodesMap.put(testNodeName, testNode);

        leaveScope();
    }

    /*
     * snapshot create tests (flux based, must not run within the testScope)
     */

    @Test
    public void crtSnapUnknownRscDfn() throws Exception
    {
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void crtSnapInvalidName() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_INVLD_SNAPSHOT_NAME)
                .setSnapName("Invalid Name") // blank is not allowed
        );
    }

    @Test
    public void crtSnapDuplicate() throws Exception
    {
        // the duplicate check happens before any resource / storage pool validation
        createRscDfnWithVlmDfn(TEST_RSC_NAME);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME);

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_EXISTS_SNAPSHOT_DFN)
        );
    }

    @Test
    public void crtSnapNoResources() throws Exception
    {
        // a resource definition without deployed resources has no diskful satellite to take the snapshot
        createRscDfnWithVlmDfn(TEST_RSC_NAME);

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_NOT_CONNECTED)
        );
    }

    @Test
    public void crtSnapProviderNotSupported() throws Exception
    {
        // storage spaces does not support snapshots
        deployTestResource(DeviceProviderKind.STORAGE_SPACES);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_SNAPSHOTS_NOT_SUPPORTED)
        );
    }

    @Test
    public void crtSnapOfflineSatellite() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        // mockSatellite stays offline

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_NOT_CONNECTED)
        );
    }

    @Test
    public void crtSnapSuccess() throws Exception
    {
        createDeployedSnapshot();

        SnapshotDefinition snapDfn = rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(1);
        // only requested changed block tracking starts a new interval
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.CBT)).isFalse();
        assertThat(snapDfn.getSnapDfnProps().getProp(ApiConsts.KEY_CBT_ID, ApiConsts.NAMESPC_CBT)).isNull();
    }

    /*
     * changed block tracking (CBT) snapshot create tests
     */

    @Test
    public void crtSnapCbtSuccess() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags("cbt") // case insensitive
        );

        SnapshotDefinition snapDfn = rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.CBT)).isTrue();
        // formatted as DRBD prints the bookmark id
        assertThat(snapDfn.getSnapDfnProps().getProp(ApiConsts.KEY_CBT_ID, ApiConsts.NAMESPC_CBT))
            .matches("[0-9A-F]{16}");
    }

    @Test
    public void crtSnapCbtProviderNotSupported() throws Exception
    {
        // FILE_THIN supports snapshots, but a CBT session cannot open them read-only
        deployTestResource(DeviceProviderKind.FILE_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_CBT_NOT_SUPPORTED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void crtSnapCbtWithoutDrbd() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN, DeviceLayerKind.STORAGE);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_CBT_NOT_SUPPORTED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void crtSnapCbtDrbdTooOld() throws Exception
    {
        stubDrbdVersions(new ExtToolsInfo.Version(9, 3, 4), new ExtToolsInfo.Version(9, 36, 0));
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_CBT_NOT_SUPPORTED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void crtSnapCbtDrbdUtilsTooOld() throws Exception
    {
        stubDrbdVersions(new ExtToolsInfo.Version(9, 3, 5), new ExtToolsInfo.Version(9, 35, 0));
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_CBT_NOT_SUPPORTED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void crtSnapCbtDrbdNotSupported() throws Exception
    {
        Mockito.when(mockExtToolsMgr.getExtToolInfo(ExtTools.DRBD9_KERNEL))
            .thenReturn(new ExtToolsInfo(ExtTools.DRBD9_KERNEL, false, null, null, null, null));
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_CBT_NOT_SUPPORTED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void crtSnapUnknownFlag() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_INVLD_REQUEST)
                .setFlags(ApiConsts.FLAG_CBT, "SUCCESSFUL")
        );
    }

    @Test
    public void crtSnapNullFlags() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setNullFlags()
        );

        SnapshotDefinition snapDfn = rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.CBT)).isFalse();
    }

    @Test
    public void crtSnapNotUpToDateAborted() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        setDiskState("Inconsistent");

        evaluateTest(new CreateSnapshotCall(), false);

        @Nullable SnapshotDefinition snapDfn = rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn == null || snapDfn.getFlags().isSet(SnapshotDefinition.Flags.DELETE)).isTrue();
    }

    /*
     * a snapshot copied into a node with a deployed resource (node evacuate copies the snapshots of the evacuated
     * node to the new replica) is filled by the shipment, not taken from the DRBD device, which might still be
     * syncing
     */
    @Test
    public void takeSnapBackupTargetNotUpToDate() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        Resource rsc = rscDfnMap.get(testRscName).getResource(testNodeName);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rsc, TEST_SNAP_NAME);
        markAsBackupTarget(snapDfn, testNodeName);
        satelliteOnline();
        setDiskState("Inconsistent");

        collect(snapCrtApiCallHandlerProvider.get().postCreateSnapshot(snapDfn, false));

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isSameAs(snapDfn);
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.DELETE)).isFalse();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.FAILED_DEPLOYMENT)).isFalse();
    }

    /*
     * CBT session tests (the parts before the satellites are involved)
     */

    @Test
    public void cbtSessionOfOrdinarySnapshot() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
        );

        assertCbtSessionFails(
            ApiConsts.FAIL_CBT_FULL_BACKUP_REQUIRED,
            cbtSessionApiCallHandlerProvider.get().startSession(TEST_RSC_NAME, TEST_SNAP_NAME, TEST_NODE_NAME)
        );
        // no temporary resource definition was left behind
        assertThat(rscDfnMap.keySet()).containsExactly(testRscName);
    }

    @Test
    public void cbtSessionAlreadyOpen() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        openCbtSession("TestRsc_cbt_000000");

        assertCbtSessionFails(
            ApiConsts.FAIL_IN_USE,
            cbtSessionApiCallHandlerProvider.get().startSession(TEST_RSC_NAME, TEST_SNAP_NAME, TEST_NODE_NAME)
        );
        // the snapshot can't be deleted before the session is finished
        evaluateTest(new DeleteSnapshotCall(ApiConsts.FAIL_IN_USE));
        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNotNull();
    }

    @Test
    public void cbtSessionMissing() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );

        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        assertCbtSessionFails(ApiConsts.FAIL_NOT_FOUND_RSC_DFN, handler.showSession(TEST_RSC_NAME, TEST_SNAP_NAME));
        assertCbtSessionFails(
            ApiConsts.FAIL_NOT_FOUND_RSC_DFN,
            handler.finishSession(TEST_RSC_NAME, TEST_SNAP_NAME).then()
        );
        assertCbtSessionFails(
            ApiConsts.FAIL_NOT_FOUND_RSC_DFN,
            handler.getExtents(
                TEST_RSC_NAME,
                TEST_SNAP_NAME,
                0,
                0,
                CtrlCbtSessionApiCallHandler.DEFAULT_MAX_EXTENTS,
                CtrlCbtSessionApiCallHandler.EXTENTS_MODE_DIRTY
            )
        );
    }

    @Test
    public void cbtExtentsInvalidRequest() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        openCbtSession("TestRsc_cbt_000000");

        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        String dirty = CtrlCbtSessionApiCallHandler.EXTENTS_MODE_DIRTY;
        assertCbtSessionFails(
            ApiConsts.FAIL_INVLD_REQUEST,
            handler.getExtents(TEST_RSC_NAME, TEST_SNAP_NAME, 0, 0, 0, dirty)
        );
        assertCbtSessionFails(
            ApiConsts.FAIL_INVLD_REQUEST,
            handler.getExtents(
                TEST_RSC_NAME,
                TEST_SNAP_NAME,
                0,
                0,
                InternalApiConsts.CBT_MAX_EXTENTS_LIMIT + 1,
                dirty
            )
        );
        assertCbtSessionFails(
            ApiConsts.FAIL_INVLD_REQUEST,
            handler.getExtents(TEST_RSC_NAME, TEST_SNAP_NAME, 0, -1, 1, dirty)
        );
        assertCbtSessionFails(
            ApiConsts.FAIL_INVLD_REQUEST,
            handler.getExtents(TEST_RSC_NAME, TEST_SNAP_NAME, 0, 0, 1, "hole")
        );
    }

    @Test
    public void cbtSessionFinishWithoutTmpRscDfn() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        // the temporary resource definition was deleted behind the session's back
        openCbtSession("TestRsc_cbt_000000");
        stubCbtSessionClose();

        cbtSessionApiCallHandlerProvider.get()
            .finishSession(TEST_RSC_NAME, TEST_SNAP_NAME)
            .contextWrite(contextWrite())
            .blockLast();

        // the snapshot is closed anyway, as only the temporary resource definition knew the snapshot node
        Mockito.verify(mockSatellite)
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any());
        assertThat(getCbtSessionMark()).isNull();
    }

    @Test
    public void cbtSessionFinishKeepsSessionIfDeleteFails() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        // a snapshot of the temporary resource prevents its deletion
        createRscDfnWithVlmDfn("TestRsc_cbt_000000");
        createSnapDfn("TestRsc_cbt_000000", "blocker");
        openCbtSession("TestRsc_cbt_000000");
        stubCbtSessionClose();

        assertCbtSessionFails(
            // as the resource definition deletion reports it
            ApiConsts.MASK_RSC_DFN | ApiConsts.MASK_DEL | ApiConsts.FAIL_EXISTS_SNAPSHOT_DFN,
            cbtSessionApiCallHandlerProvider.get().finishSession(TEST_RSC_NAME, TEST_SNAP_NAME).then()
        );

        // finishing can be retried, the snapshot stays protected until then
        assertThat(getCbtSessionMark()).isEqualTo("TestRsc_cbt_000000");
        assertThat(rscDfnMap.get(new ResourceName("TestRsc_cbt_000000"))).isNotNull();
    }

    @Test
    public void cbtSessionFinishWaitsUntilDeviceIsReportedClosed() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        ResourceName tmpRscName = deployCbtSessionRsc("TestRsc_cbt_000000");
        // the integration closed the device, but the controller did not process that event of the satellite yet
        reportCbtSessionDevice(tmpRscName, true);

        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch finished = subscribeCbtSessionFinish(error);
        assertThat(finished.await(500, TimeUnit.MILLISECONDS))
            .as("finishing must wait for the device to be reported as closed")
            .isFalse();
        assertThat(rscDfnMap.get(tmpRscName)).isNotNull();

        reportCbtSessionDevice(tmpRscName, false);

        assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        assertThat(rscDfnMap.get(tmpRscName)).isNull();
        assertThat(getCbtSessionMark()).isNull();
    }

    @Test
    public void cbtSessionFinishFailsIfDeviceStaysOpen() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        ResourceName tmpRscName = deployCbtSessionRsc("TestRsc_cbt_000000");
        reportCbtSessionDevice(tmpRscName, true);

        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch finished = subscribeCbtSessionFinish(error);
        assertThat(finished.await(500, TimeUnit.MILLISECONDS)).isFalse();

        ((VirtualTimeScheduler) scheduler).advanceTimeBy(CtrlCbtSessionApiCallHandler.DEVICES_CLOSED_TIMEOUT);

        assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isInstanceOf(ApiRcException.class);
        assertThat(((ApiRcException) error.get()).getApiCallRc())
            .extracting(ApiCallRc.RcEntry::getReturnCode)
            // as the resource definition deletion reports it
            .contains(ApiConsts.MASK_RSC_DFN | ApiConsts.MASK_DEL | ApiConsts.FAIL_IN_USE);
        // finishing can be retried
        assertThat(getCbtSessionMark()).isEqualTo("TestRsc_cbt_000000");
        assertThat(rscDfnMap.get(tmpRscName)).isNotNull();
    }

    @Test
    public void cbtSessionWithoutNodePicksNodeWhereRscIsNotInUse() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        deployTestResourceOnNode2();
        satelliteOnline();
        createCbtSnapshotOnBothNodes();
        // the workload runs on the first node, which comes first otherwise
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.TRUE);
        satelliteState2.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.FALSE);
        stubCbtSessionOpen(mockSatellite2);
        long timeoutMs = TimeUnit.MINUTES.toMillis(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        long startedMs = scheduler.now(TimeUnit.MILLISECONDS);

        CbtSessionInfo info = cbtSessionApiCallHandlerProvider.get()
            .startSession(TEST_RSC_NAME, TEST_SNAP_NAME, null)
            .contextWrite(contextWrite())
            .block();

        assertThat(info).isNotNull();
        assertThat(info.nodeName()).isEqualTo(TEST_NODE_2_NAME);
        // the start request is an activity
        assertThat(info.expiresAt())
            .isBetween(startedMs + timeoutMs, scheduler.now(TimeUnit.MILLISECONDS) + timeoutMs);
        Mockito.verify(mockSatellite, Mockito.never())
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_OPEN), Mockito.any());
        // the data is read where the snapshot is, no diskless replica
        ResourceDefinition tmpRscDfn = rscDfnMap.get(new ResourceName(info.rscName()));
        assertThat(tmpRscDfn.getResourceCount()).isEqualTo(1);
        assertThat(tmpRscDfn.getResource(testNode2Name)).isNotNull();
    }

    @Test
    public void cbtSessionWithoutNodeAndNoOnlineSnapshotNode() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        SnapshotDefinition snapDfn = createSnapshotOnNode(
            rscDfnMap.get(testRscName).getResource(testNodeName),
            TEST_SNAP_NAME
        );
        setCbtSnapshot(snapDfn);

        assertCbtSessionFails(
            ApiConsts.FAIL_NOT_CONNECTED,
            cbtSessionApiCallHandlerProvider.get().startSession(TEST_RSC_NAME, TEST_SNAP_NAME, null)
        );
        assertThat(rscDfnMap.keySet()).containsExactly(testRscName);
    }

    /**
     * Creates the second node with the test storage pool and the test resource, both online.
     */
    private void deployTestResourceOnNode2() throws Exception
    {
        satelliteState2 = new SatelliteState();
        stubSatellitePeer(mockSatellite2, mockExtToolsMgr, satelliteState2, true);

        enterScope();

        testNode2 = nodeFactory.create(testNode2Name, Node.Type.SATELLITE, null);
        testNode2.setPeer(mockSatellite2);
        nodesMap.put(testNode2Name, testNode2);

        StorPoolDefinition storPoolDfn = storPoolDfnMap.get(testStorPoolName);
        StorPool storPool = storPoolFactory.create(
            testNode2,
            storPoolDfn,
            DeviceProviderKind.LVM_THIN,
            getFreeSpaceMgr(storPoolDfn, testNode2),
            false
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, TEST_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            TEST_NODE_2_NAME,
            TEST_RSC_NAME,
            0L,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            Resource.DiskfulBy.USER,
            false
        );

        leaveScope();
    }

    /**
     * Creates the test snapshot as a successful CBT snapshot on the first and the second node.
     */
    private void createCbtSnapshotOnBothNodes() throws Exception
    {
        ResourceDefinition rscDfn = rscDfnMap.get(testRscName);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscDfn.getResource(testNodeName), TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscDfn.getResource(testNode2Name));
        setCbtSnapshot(snapDfn);
    }

    /**
     * Flags the snapshot as CBT snapshot with a bookmark id, as a successful CBT snapshot has it.
     */
    private void setCbtSnapshot(SnapshotDefinition snapDfn) throws Exception
    {
        enterScope();
        snapDfn.getFlags().enableFlags(SnapshotDefinition.Flags.CBT);
        snapDfn.getSnapDfnProps().setProp(ApiConsts.KEY_CBT_ID, "1", ApiConsts.NAMESPC_CBT);
        leaveScope();
    }

    /**
     * Lets the given mocked satellite answer open requests of CBT sessions successfully.
     */
    private void stubCbtSessionOpen(Peer satelliteRef) throws Exception
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        MsgIntCbtSession.getDefaultInstance().writeDelimitedTo(baos);
        byte[] answer = baos.toByteArray();
        Mockito.when(
            satelliteRef.apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_OPEN), Mockito.any())
        )
            .thenAnswer(ignored -> Flux.just(new ByteArrayInputStream(answer)));
    }

    /*
     * CBT session idle timeout tests
     */

    @Test
    public void cbtSessionIdleIsFinished() throws Exception
    {
        ResourceName tmpRscName = deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();

        // seen the first time (as after a controller restart): active now
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN - 1);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);

        List<IdleCbtSession> idleSessions = handler.findIdleSessions();
        assertThat(idleSessions).hasSize(1);
        IdleCbtSession idleSession = idleSessions.get(0);
        assertThat(idleSession.rscName()).isEqualTo(testRscName);
        assertThat(idleSession.snapName()).isEqualTo(testSnapName);
        assertThat(idleSession.tmpRscName()).isEqualTo(tmpRscName);
        assertThat(idleSession.nodeNames()).containsExactly(testNodeName);
        assertThat(idleSession.idleMs())
            .isEqualTo(TimeUnit.MINUTES.toMillis(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN));

        finishIdleCbtSession(idleSession);

        Mockito.verify(mockSatellite)
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any());
        assertThat(rscDfnMap.get(tmpRscName)).isNull();
        assertThat(getCbtSessionMark()).isNull();
        assertThat(handler.findIdleSessions()).isEmpty();
    }

    @Test
    public void cbtSessionWithOpenDeviceIsNotIdle() throws Exception
    {
        ResourceName tmpRscName = deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        reportCbtSessionDevice(tmpRscName, true);

        assertThat(handler.findIdleSessions()).isEmpty();
        // a full backup reads the device for hours without any request
        advanceMinutes(5 * CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        assertThat(handler.findIdleSessions()).isEmpty();
        // the session expires a timeout after the device is closed, which is now at the earliest
        assertThat(showCbtSession().expiresAt())
            .isEqualTo(TimeUnit.MINUTES.toMillis(6 * CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN));

        // the timeout starts when the device is closed
        reportCbtSessionDevice(tmpRscName, false);
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN - 1);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionDeviceOpenedBetweenChecksIsNotIdle() throws Exception
    {
        ResourceName tmpRscName = deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        assertThat(handler.findIdleSessions()).isEmpty();

        advanceMinutes(20);
        // opened and closed again before anybody looked at the resource: the ResourceStateEventHandler notes the open
        cbtSessionActivityTracker.deviceOpened(tmpRscName);

        advanceMinutes(20);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(10);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionWithOfflineNodeIsNotIdle() throws Exception
    {
        deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        assertThat(handler.findIdleSessions()).isEmpty();

        // nobody reports whether the device is read, and the temporary resource could not be deleted either
        setSatelliteOnline(mockSatellite, false);
        advanceMinutes(2 * CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        assertThat(handler.findIdleSessions()).isEmpty();

        setSatelliteOnline(mockSatellite, true);
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN - 1);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionShowIsNoActivity() throws Exception
    {
        deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        long timeoutMs = TimeUnit.MINUTES.toMillis(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        // active now
        assertThat(handler.findIdleSessions()).isEmpty();

        // a monitoring tool polling the session must not keep the session of a crashed integration alive
        advanceMinutes(20);
        CbtSessionInfo session = showCbtSession();
        assertThat(session.startedAt()).isEqualTo(CBT_SESSION_STARTED);
        assertThat(session.expiresAt()).isEqualTo(timeoutMs);

        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN - 21);
        assertThat(showCbtSession().expiresAt()).isEqualTo(timeoutMs);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionExpiryDoesNotDependOnTimeOfShow() throws Exception
    {
        deployIdleCbtSession();
        long timeoutMs = TimeUnit.MINUTES.toMillis(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        // active now
        assertThat(cbtSessionApiCallHandlerProvider.get().findIdleSessions()).isEmpty();
        advanceMinutes(20);

        // the time goes on while the session is shown
        ((TickingScheduler) scheduler).ticking = true;
        assertThat(showCbtSession().expiresAt()).isEqualTo(timeoutMs);
        assertThat(showCbtSession().expiresAt()).isEqualTo(timeoutMs);
    }

    @Test
    public void cbtSessionRunningExtentsRequestIsNotIdle() throws Exception
    {
        deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        // a dump that takes its time
        Mockito.when(
            mockSatellite.apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_EXTENTS), Mockito.any())
        )
            .thenReturn(Flux.never());

        Disposable extentsRequest = handler
            .getExtents(
                TEST_RSC_NAME,
                TEST_SNAP_NAME,
                0,
                0,
                CtrlCbtSessionApiCallHandler.DEFAULT_MAX_EXTENTS,
                CtrlCbtSessionApiCallHandler.EXTENTS_MODE_DIRTY
            )
            .contextWrite(contextWrite())
            .subscribe();
        Mockito.verify(mockSatellite, Mockito.timeout(10_000))
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_EXTENTS), Mockito.any());

        advanceMinutes(2 * CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        assertThat(handler.findIdleSessions()).isEmpty();

        // the timeout starts when the request ends, however it ends
        extentsRequest.dispose();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN - 1);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionIdleTimeoutProperty() throws Exception
    {
        deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();
        assertThat(handler.findIdleSessions()).isEmpty();

        enterScope();
        ctrlConf.setProp(ApiConsts.KEY_CBT_SESSION_IDLE_TIMEOUT, "5m", ApiConsts.NAMESPC_CBT);
        commitAndCleanUp(true);
        inScope = false;
        advanceMinutes(4);
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(1);
        assertThat(handler.findIdleSessions()).hasSize(1);

        // the resource group overrides the controller
        setCbtSessionIdleTimeout(rscDfnMap.get(testRscName).getResourceGroup().getProps(), "9m60s");
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(5);
        assertThat(handler.findIdleSessions()).hasSize(1);

        // the resource definition overrides both, 0 disables the timeout
        setCbtSessionIdleTimeout(rscDfnMap.get(testRscName).getProps(), "0");
        advanceMinutes(24 * 60);
        assertThat(handler.findIdleSessions()).isEmpty();
        assertThat(showCbtSession().expiresAt()).isNull();

        // the idle time went on meanwhile
        setCbtSessionIdleTimeout(rscDfnMap.get(testRscName).getProps(), "1h");
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionIdleWithoutTmpRscDfnIsFinished() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        // the temporary resource definition was deleted behind the session's back: the snapshot is still protected
        openCbtSession("TestRsc_cbt_000000");
        stubCbtSessionClose();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();

        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        List<IdleCbtSession> idleSessions = handler.findIdleSessions();
        assertThat(idleSessions).hasSize(1);
        assertThat(idleSessions.get(0).nodeNames()).isEmpty();

        finishIdleCbtSession(idleSessions.get(0));

        Mockito.verify(mockSatellite)
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any());
        assertThat(getCbtSessionMark()).isNull();
    }

    @Test
    public void cbtSessionIdleFinishFailureIsRetriedAfterTimeout() throws Exception
    {
        ResourceName tmpRscName = deployIdleCbtSession();
        // lets the deletion of the temporary resource definition fail
        createSnapDfn(tmpRscName.displayValue, "blocker");
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();

        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        List<IdleCbtSession> idleSessions = handler.findIdleSessions();
        assertThat(idleSessions).hasSize(1);

        // the failure is logged, the background flux must not fail
        finishIdleCbtSession(idleSessions.get(0));

        assertThat(getCbtSessionMark()).isEqualTo(tmpRscName.displayValue);
        assertThat(rscDfnMap.get(tmpRscName)).isNotNull();
        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        assertThat(handler.findIdleSessions()).hasSize(1);
    }

    @Test
    public void cbtSessionUsedSinceFoundIdleIsKept() throws Exception
    {
        ResourceName tmpRscName = deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();

        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        List<IdleCbtSession> idleSessions = handler.findIdleSessions();
        assertThat(idleSessions).hasSize(1);

        // the integration is back before the session gets finished: it opened a device (and closed it again)
        cbtSessionActivityTracker.deviceOpened(tmpRscName);
        finishIdleCbtSession(idleSessions.get(0));

        assertThat(getCbtSessionMark()).isEqualTo(tmpRscName.displayValue);
        assertThat(rscDfnMap.get(tmpRscName)).isNotNull();
        Mockito.verify(mockSatellite, Mockito.never())
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any());
    }

    @Test
    public void cbtSessionFinishedInBetweenIsNotFinishedAgain() throws Exception
    {
        deployIdleCbtSession();
        CtrlCbtSessionApiCallHandler handler = cbtSessionApiCallHandlerProvider.get();

        assertThat(handler.findIdleSessions()).isEmpty();
        advanceMinutes(CtrlCbtSessionApiCallHandler.DEFAULT_IDLE_TIMEOUT_MIN);
        List<IdleCbtSession> idleSessions = handler.findIdleSessions();
        assertThat(idleSessions).hasSize(1);

        handler.finishSession(TEST_RSC_NAME, TEST_SNAP_NAME).contextWrite(contextWrite()).blockLast();
        Mockito.clearInvocations(mockSatellite);
        finishIdleCbtSession(idleSessions.get(0));

        Mockito.verify(mockSatellite, Mockito.never())
            .apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any());
        assertThat(getCbtSessionMark()).isNull();
    }

    /**
     * A CBT session as starting it leaves it behind: the temporary resource deployed on the test node, its device
     * closed.
     */
    private ResourceName deployIdleCbtSession() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();
        evaluateTest(
            new CreateSnapshotCall(ApiConsts.CREATED, ApiConsts.MODIFIED, ApiConsts.MODIFIED, ApiConsts.MODIFIED)
                .setFlags(ApiConsts.FLAG_CBT)
        );
        ResourceName tmpRscName = deployCbtSessionRsc("TestRsc_cbt_000000");

        enterScope();
        Props tmpProps = rscDfnMap.get(tmpRscName).getProps();
        String cbtNamespace = InternalApiConsts.NAMESPC_INTERNAL_CBT;
        tmpProps.setProp(InternalApiConsts.KEY_CBT_SESSION_SOURCE_RSC, TEST_RSC_NAME, cbtNamespace);
        tmpProps.setProp(InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT, TEST_SNAP_NAME, cbtNamespace);
        tmpProps.setProp(InternalApiConsts.KEY_CBT_SESSION_NODE, TEST_NODE_NAME, cbtNamespace);
        tmpProps.setProp(InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT_NODE, TEST_NODE_NAME, cbtNamespace);
        tmpProps.setProp(InternalApiConsts.KEY_CBT_SESSION_STARTED, Long.toString(CBT_SESSION_STARTED), cbtNamespace);
        commitAndCleanUp(true);
        inScope = false;

        reportCbtSessionDevice(tmpRscName, false);
        return tmpRscName;
    }

    private void setCbtSessionIdleTimeout(Props propsRef, String timeoutRef) throws Exception
    {
        enterScope();
        propsRef.setProp(ApiConsts.KEY_CBT_SESSION_IDLE_TIMEOUT, timeoutRef, ApiConsts.NAMESPC_CBT);
        commitAndCleanUp(true);
        inScope = false;
    }

    private CbtSessionInfo showCbtSession()
    {
        return cbtSessionApiCallHandlerProvider.get()
            .showSession(TEST_RSC_NAME, TEST_SNAP_NAME)
            .contextWrite(contextWrite())
            .block();
    }

    private void finishIdleCbtSession(IdleCbtSession idleSessionRef)
    {
        cbtSessionApiCallHandlerProvider.get()
            .finishIdleSession(idleSessionRef)
            .contextWrite(contextWrite())
            .blockLast();
    }

    /**
     * A virtual time that, if requested, goes on by a millisecond whenever somebody asks for it.
     */
    private static class TickingScheduler extends VirtualTimeScheduler
    {
        private final AtomicLong ticksMs = new AtomicLong();
        private volatile boolean ticking = false;

        TickingScheduler()
        {
            super(false);
        }

        @Override
        public long now(TimeUnit unitRef)
        {
            long ticks = ticking ? ticksMs.incrementAndGet() : ticksMs.get();
            return super.now(unitRef) + unitRef.convert(ticks, TimeUnit.MILLISECONDS);
        }
    }

    private void advanceMinutes(long minutes)
    {
        ((VirtualTimeScheduler) scheduler).advanceTimeBy(Duration.ofMinutes(minutes));
    }

    /**
     * Creates the temporary resource definition of a CBT session with a resource on the test node and marks the
     * snapshot as read by that session.
     */
    private ResourceName deployCbtSessionRsc(String tmpRscNameRef) throws Exception
    {
        createRscDfnWithVlmDfn(tmpRscNameRef);

        enterScope();
        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, TEST_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            TEST_NODE_NAME,
            tmpRscNameRef,
            0L,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            Resource.DiskfulBy.USER,
            false
        );
        leaveScope();

        openCbtSession(tmpRscNameRef);
        stubCbtSessionClose();
        return new ResourceName(tmpRscNameRef);
    }

    /**
     * Lets the test node report whether the device of the given (Secondary) resource is open, as the
     * ResourceStateEventHandler processes it.
     */
    private void reportCbtSessionDevice(ResourceName rscName, boolean open)
    {
        satelliteState.setOnResource(rscName, SatelliteResourceState::setInUse, Boolean.FALSE);
        satelliteState.setOnResource(rscName, SatelliteResourceState::setOpen, open);
        resourceStateEvent.get().triggerEvent(
            ObjectIdentifier.resource(testNodeName, rscName),
            new ResourceState(true, Collections.emptyMap(), false, true, null, null, open)
        );
    }

    private CountDownLatch subscribeCbtSessionFinish(AtomicReference<Throwable> errorRef)
    {
        CountDownLatch finished = new CountDownLatch(1);
        cbtSessionApiCallHandlerProvider.get()
            .finishSession(TEST_RSC_NAME, TEST_SNAP_NAME)
            .contextWrite(contextWrite())
            .subscribe(
                ignored ->
                {
                },
                exc ->
                {
                    errorRef.set(exc);
                    finished.countDown();
                },
                finished::countDown
            );
        return finished;
    }

    /**
     * Marks the snapshot as read by a CBT session, as starting a session does.
     */
    private void openCbtSession(String tmpRscNameRef) throws Exception
    {
        enterScope();
        rscDfnMap.get(testRscName)
            .getSnapshotDfn(testSnapName)
            .getSnapDfnProps()
            .setProp(InternalApiConsts.KEY_CBT_SESSION, tmpRscNameRef, InternalApiConsts.NAMESPC_INTERNAL_CBT);
        commitAndCleanUp(true);
        inScope = false;
    }

    private @Nullable String getCbtSessionMark() throws Exception
    {
        return rscDfnMap.get(testRscName)
            .getSnapshotDfn(testSnapName)
            .getSnapDfnProps()
            .getProp(InternalApiConsts.KEY_CBT_SESSION, InternalApiConsts.NAMESPC_INTERNAL_CBT);
    }

    /**
     * Lets the mocked satellite answer close requests of CBT sessions successfully.
     */
    private void stubCbtSessionClose() throws Exception
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        MsgIntCbtSession.getDefaultInstance().writeDelimitedTo(baos);
        byte[] answer = baos.toByteArray();
        Mockito.when(
            mockSatellite.apiCall(Mockito.eq(InternalApiConsts.API_REQUEST_CBT_SESSION_CLOSE), Mockito.any())
        )
            .thenAnswer(ignored -> Flux.just(new ByteArrayInputStream(answer)));
    }

    private void assertCbtSessionFails(long expectedRc, Mono<?> mono)
    {
        ApiRcException exc = catchThrowableOfType(
            ApiRcException.class,
            () -> mono.contextWrite(contextWrite()).block()
        );
        assertThat(exc).isNotNull();
        assertThat(exc.getApiCallRc())
            .extracting(ApiCallRc.RcEntry::getReturnCode)
            .contains(expectedRc);
    }

    /*
     * shared storage pool snapshot tests: the snapshot data exists once on the shared pool, so the
     * snapshot objects are registered on every node holding a copy of the resource, while only the
     * node with the active copy takes the snapshot of the shared data
     */

    @Test
    public void crtSnapSharedSpRegistersOnAllCopies() throws Exception
    {
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        SnapshotDefinition snapDfn = rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(2);
        assertThat(snapDfn.getSnapshot(testNodeName)).isNotNull();
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNotNull();
        // the inactive copy only registered the snapshot, its activation state is unchanged
        assertThat(rscs[1].getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void crtSnapSharedSpAllInactiveActivatesOne() throws Exception
    {
        // no copy of the shared storage pool is active: one has to be activated before the
        // snapshot can be taken
        Resource[] rscs = deploySharedResource();
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        SnapshotDefinition snapDfn = rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(2);

        int activeCount = 0;
        for (Resource rsc : rscs)
        {
            if (!rsc.getStateFlags().isSet(Resource.Flags.INACTIVE))
            {
                activeCount++;
            }
        }
        assertThat(activeCount).isEqualTo(1);
    }

    @Test
    public void crtSnapSharedSpActivationSelfHealsSnapshotObjects() throws Exception
    {
        // a legacy snapshot registered on only one copy (created before the snapshots-follow-copies
        // invariant): activating another copy creates the missing snapshot objects there, and the
        // new snapshot is registered on all copies
        Resource[] rscs = deploySharedResource();
        SnapshotDefinition snap0Dfn = createSnapshotOnNode(rscs[1], "snap0");
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        // all copies were inactive: the first copy was activated and received the missing snap0
        assertThat(rscs[0].getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rscs[1].getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(snap0Dfn.getSnapshot(testNodeName)).isNotNull();
        assertThat(snap0Dfn.getAllSnapshots()).hasSize(2);

        SnapshotDefinition snapDfn = rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(2);
    }

    @Test
    public void crtSnapSharedSpExplicitInactiveNodeRegistersOnAllCopies() throws Exception
    {
        // explicitly requesting the snapshot on a node whose copy is inactive is allowed: the active
        // copy takes the snapshot of the shared data, the objects are registered on both
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeNames(TEST_NODE_2_NAME),
            false
        );

        SnapshotDefinition snapDfn = rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(2);
        // the activation states are unchanged
        assertThat(rscs[0].getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rscs[1].getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void crtSnapSharedSpAllInactiveExplicitNodeActivatesRequested() throws Exception
    {
        // all copies inactive and the snapshot requested on a specific node: that copy is preferred
        // for the activation, even if an older snapshot is not registered there (it is self-healed
        // by the activation)
        Resource[] rscs = deploySharedResource();
        SnapshotDefinition snap0Dfn = createSnapshotOnNode(rscs[0], "snap0");
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeNames(TEST_NODE_2_NAME),
            false
        );

        assertThat(rscs[0].getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(rscs[1].getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(snap0Dfn.getSnapshot(testNode2Name)).isNotNull();

        SnapshotDefinition snapDfn = rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName);
        assertThat(snapDfn).isNotNull();
        assertThat(snapDfn.getFlags().isSet(SnapshotDefinition.Flags.SUCCESSFUL)).isTrue();
        assertThat(snapDfn.getAllSnapshots()).hasSize(2);
    }

    @Test
    public void crtSnapSharedSpRefusedWhileDualActive() throws Exception
    {
        // during the dual-active window of a live migration both copies use the shared data at
        // once: the snapshot has to wait until only one copy is active again
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        setRscActive(rscs[1], true);
        satelliteOnline();
        satellite2Online();

        evaluateTest(
            new CreateSnapshotCall(ApiConsts.FAIL_IN_USE)
                .setRscName(SHARED_RSC_NAME)
        );

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    /*
     * snapshot delete tests (flux based)
     */

    @Test
    public void delSnapUnknownRscDfn() throws Exception
    {
        evaluateTest(
            new DeleteSnapshotCall(ApiConsts.WARN_NOT_FOUND)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void delSnapUnknownSnapshot() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);

        evaluateTest(
            new DeleteSnapshotCall(ApiConsts.WARN_NOT_FOUND)
        );
    }

    @Test
    public void delSnapRegisteredDfnOnly() throws Exception
    {
        // a snapshot definition without snapshots on any node is deleted right away
        createRscDfnWithVlmDfn(TEST_RSC_NAME);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME);

        evaluateTest(
            new DeleteSnapshotCall(ApiConsts.DELETED)
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void delSnapDeployed() throws Exception
    {
        createDeployedSnapshot();

        evaluateTest(
            new DeleteSnapshotCall(
                // snapshot marked for deletion
                ApiConsts.DELETED,
                // satellite update
                ApiConsts.MODIFIED,
                // snapshot deleted
                ApiConsts.DELETED,
                // snapshot definition deleted
                ApiConsts.DELETED
            )
        );

        assertThat(rscDfnMap.get(testRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void delSnapSharedSpAllInactiveDeletesAllCopiesAtOnce() throws Exception
    {
        // no copy is active, so no node holds kernel mappings of the shared data, and the
        // controller serializes the satellites via the shared storage pool locks: all per-node
        // snapshots can be marked for deletion at once
        Resource[] rscs = deploySharedResource();
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        satelliteOnline();
        satellite2Online();
        List<Integer> deleteMarkedPerUpdate = recordDeleteMarkedSnapshotsPerUpdate(snapDfn);

        evaluateTest(
            new DeleteSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
        assertThat(deleteMarkedPerUpdate).contains(2);
    }

    @Test
    public void delSnapSharedSpDfnAlreadyDeletingWithInactiveCopy() throws Exception
    {
        // a snapshot canceled because a peer is not UpToDate has its definition flagged DELETE
        // before the deletion starts: the staggered deletion still has to remove the inactive
        // copy's snapshot before the definition
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        enterScope();
        snapDfn.getFlags().enableFlags(SnapshotDefinition.Flags.DELETE);
        leaveScope();
        satelliteOnline();
        satellite2Online();
        List<Integer> deleteMarkedPerUpdate = recordDeleteMarkedSnapshotsPerUpdate(snapDfn);

        evaluateTest(
            new DeleteSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
        // the inactive copy's snapshot is removed in the second phase, never together with the executor's
        assertThat(deleteMarkedPerUpdate).contains(1).doesNotContain(2);
    }

    @Test
    public void reconnectFinishesDeferredSharedSnapshotDeletion() throws Exception
    {
        // the executor's deletion was not confirmed before its satellite went away, so the second phase never ran
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        enterScope();
        snapDfn.getFlags().enableFlags(SnapshotDefinition.Flags.DELETE);
        for (Snapshot snap : snapDfn.getAllSnapshots())
        {
            if (snap.getNode().equals(rscs[0].getNode()))
            {
                snap.getFlags().enableFlags(Snapshot.Flags.DELETE);
            }
        }
        leaveScope();
        satelliteOnline();
        satellite2Online();

        ResponseContext context = CtrlSnapshotApiCallHandler.makeSnapshotDfnContext(
            ApiOperation.makeDeleteOperation(),
            sharedRscName,
            testSnapName
        );
        for (Flux<ApiCallRc> flux : snapDelApiCallHandlerProvider.get()
            .resourceDefinitionConnected(rscDfnMap.get(sharedRscName), context))
        {
            collect(flux);
        }

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
    }

    @Test
    public void reconnectStaggersSharedSnapshotDeletionNotStarted() throws Exception
    {
        // a canceled snapshot whose satellite update failed has its definition flagged DELETE, but no snapshot
        Resource[] rscs = deploySharedResource();
        setRscActive(rscs[0], true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        enterScope();
        snapDfn.getFlags().enableFlags(SnapshotDefinition.Flags.DELETE);
        leaveScope();
        satelliteOnline();
        satellite2Online();
        List<Integer> deleteMarkedPerUpdate = recordDeleteMarkedSnapshotsPerUpdate(snapDfn);

        ResponseContext context = CtrlSnapshotApiCallHandler.makeSnapshotDfnContext(
            ApiOperation.makeDeleteOperation(),
            sharedRscName,
            testSnapName
        );
        for (Flux<ApiCallRc> flux : snapDelApiCallHandlerProvider.get()
            .resourceDefinitionConnected(rscDfnMap.get(sharedRscName), context))
        {
            collect(flux);
        }

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
        assertThat(deleteMarkedPerUpdate).contains(1).doesNotContain(2);
    }

    @Test
    public void delSnapSharedSpExternallyLockedSingleExecutor() throws Exception
    {
        // without LINSTOR locking the external lock manager (e.g. lvmlockd) only serializes the
        // individual storage commands, not the satellite's exists-check + remove sequence: even
        // with no active copy only a single node at a time may see its copy marked for deletion,
        // the other copy has to wait until the backing snapshot is confirmed gone
        Resource[] rscs = deploySharedResource(true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        satelliteOnline();
        satellite2Online();
        List<Integer> deleteMarkedPerUpdate = recordDeleteMarkedSnapshotsPerUpdate(snapDfn);

        evaluateTest(
            new DeleteSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
        assertThat(deleteMarkedPerUpdate).isNotEmpty();
        assertThat(deleteMarkedPerUpdate).allMatch(marked -> marked <= 1);
    }

    @Test
    public void delSnapSharedSpExternallyLockedThreeCopiesKeepSingleExecutor() throws Exception
    {
        // with three registered copies the staggering must still hold: while all three per-node
        // snapshots are registered the backing snapshot may still exist, so at most one of them
        // (the executor) may be marked for deletion. Once the executor confirmed the backing
        // snapshot gone - its per-node object is deleted - the remaining copies may be marked
        // together, their satellites find nothing left to remove
        Resource[] rscs = deploySharedResource(true);
        Resource rsc3 = deployThirdSharedRscCopy(true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rscs[0], TEST_SNAP_NAME);
        addSnapshotOnNode(snapDfn, rscs[1]);
        addSnapshotOnNode(snapDfn, rsc3);
        satelliteOnline();
        satellite2Online();
        satellite3Online();
        List<int[]> countsPerUpdate = recordDeleteMarkedAndRegisteredSnapshotsPerUpdate(snapDfn);

        evaluateTest(
            new DeleteSnapshotCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rscDfnMap.get(sharedRscName).getSnapshotDfn(testSnapName)).isNull();
        // the executor round happened: exactly one copy marked while all three were registered
        assertThat(countsPerUpdate).anyMatch(counts -> counts[0] == 1 && counts[1] == 3);
        // no update may see more than one marked copy unless a copy is already gone, i.e. the
        // executor confirmed the deletion of the backing snapshot
        assertThat(countsPerUpdate).allMatch(counts -> counts[0] <= 1 || counts[1] < 3);
    }

    /*
     * snapshot restore tests (flux based) - validation paths only
     */

    @Test
    public void restoreUnknownFromRscDfn() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_TARGET_RSC_NAME);

        evaluateTest(
            new RestoreSnapshotCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setFromRscName("UnknownRsc")
        );
    }

    @Test
    public void restoreUnknownSnapshot() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);
        createRscDfnWithVlmDfn(TEST_TARGET_RSC_NAME);

        evaluateTest(
            new RestoreSnapshotCall(ApiConsts.FAIL_NOT_FOUND_SNAPSHOT_DFN)
        );
    }

    @Test
    public void restoreUnknownTargetRscDfn() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME, SnapshotDefinition.Flags.SUCCESSFUL);

        evaluateTest(
            new RestoreSnapshotCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setToRscName("UnknownRsc")
        );
    }

    @Test
    public void restoreTargetHasResources() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME, SnapshotDefinition.Flags.SUCCESSFUL);

        evaluateTest(
            new RestoreSnapshotCall(ApiConsts.FAIL_EXISTS_RSC)
                .setToRscName(TEST_RSC_NAME)
        );
    }

    @Test
    public void restoreFailedSnapshotRejected() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);
        createRscDfnWithVlmDfn(TEST_TARGET_RSC_NAME);
        // snapshot definition without the SUCCESSFUL flag, i.e. a failed / still in progress snapshot
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME);

        evaluateTest(
            new RestoreSnapshotCall(ApiConsts.FAIL_UNKNOWN_ERROR)
        );
    }

    /*
     * snapshot rollback tests (flux based) - validation paths only
     */

    @Test
    public void rollbackUnknownRscDfn() throws Exception
    {
        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void rollbackUnknownSnapshot() throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME);

        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_NOT_FOUND_SNAPSHOT_DFN)
        );
    }

    @Test
    public void rollbackFailedSnapshotRejected() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME);

        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_UNKNOWN_ERROR)
        );
    }

    @Test
    public void rollbackOfflineSatelliteRejected() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME, SnapshotDefinition.Flags.SUCCESSFUL);
        // mockSatellite stays offline

        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_NOT_CONNECTED)
        );
    }

    @Test
    public void rollbackResourceInUseRejected() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME, SnapshotDefinition.Flags.SUCCESSFUL);
        satelliteOnline();
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.TRUE);

        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_IN_USE)
        );
    }

    @Test
    public void rollbackResourceOpenWhileSecondaryRejected() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        createSnapDfn(TEST_RSC_NAME, TEST_SNAP_NAME, SnapshotDefinition.Flags.SUCCESSFUL);
        satelliteOnline();
        // DRBD device opened (e.g. read-only) without being Primary
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.FALSE);
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setOpen, Boolean.TRUE);

        evaluateTest(
            new RollbackSnapshotCall(ApiConsts.FAIL_IN_USE)
        );
    }

    private void satelliteOnline()
    {
        setSatelliteOnline(mockSatellite, true);
    }

    /** The DRBD versions all satellites report, they share the same ext-tools mock */
    private void stubDrbdVersions(ExtToolsInfo.Version kmodVersion, ExtToolsInfo.Version utilsVersion)
    {
        Mockito.when(mockExtToolsMgr.getExtToolInfo(ExtTools.DRBD9_KERNEL))
            .thenReturn(new ExtToolsInfo(ExtTools.DRBD9_KERNEL, true, kmodVersion, null));
        Mockito.when(mockExtToolsMgr.getExtToolInfo(ExtTools.DRBD9_UTILS))
            .thenReturn(new ExtToolsInfo(ExtTools.DRBD9_UTILS, true, utilsVersion, null));
    }

    private void satellite2Online()
    {
        setSatelliteOnline(mockSatellite2, true);
    }

    private void satellite3Online()
    {
        setSatelliteOnline(mockSatellite3, true);
    }

    private Resource[] deploySharedResource() throws Exception
    {
        return deploySharedResource(false);
    }

    /**
     * Creates a second node and a shared storage pool on both nodes, and deploys a STORAGE-only
     * resource {@link #SHARED_RSC_NAME} on both nodes. Both copies are flagged INACTIVE; use
     * {@link #setRscActive(Resource, boolean)} to activate one.
     *
     * @param externalLocking if true, an external lock manager (e.g. lvmlockd) serializes the
     * access to the shared data instead of LINSTOR's shared storage pool locks
     *
     * @return the two resources, index 0 on the first node, index 1 on the second
     */
    private Resource[] deploySharedResource(boolean externalLocking) throws Exception
    {
        satelliteState2 = new SatelliteState();
        stubSatellitePeer(mockSatellite2, mockExtToolsMgr, satelliteState2, false);

        enterScope();

        testNode2 = nodeFactory.create(
            testNode2Name,
            Node.Type.SATELLITE,
            null
        );
        testNode2.setPeer(mockSatellite2);
        nodesMap.put(testNode2Name, testNode2);

        StorPoolName sharedSpName = new StorPoolName(SHARED_SP_NAME);
        StorPoolDefinition storPoolDfn = storPoolDefinitionFactory.create(sharedSpName);
        storPoolDfnMap.put(sharedSpName, storPoolDfn);
        FreeSpaceMgr fsm = freeSpaceMgrFactory.getInstance(new SharedStorPoolName(SHARED_SPACE_NAME));
        for (Node node : new Node[] {testNode, testNode2})
        {
            StorPool storPool = storPoolFactory.create(
                node,
                storPoolDfn,
                DeviceProviderKind.LVM,
                fsm,
                externalLocking
            );
            storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);
        }

        rscDfnMap.put(
            sharedRscName,
            resourceDefinitionTestFactory.builder(SHARED_RSC_NAME)
                .setLayerStack(new ArrayList<>(Collections.singletonList(DeviceLayerKind.STORAGE)))
                .build()
        );
        volumeDefinitionTestFactory.builder(SHARED_RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();

        leaveScope();

        Resource[] rscs = new Resource[2];
        rscs[0] = createSharedRscOnNode(testNodeName);
        rscs[1] = createSharedRscOnNode(testNode2Name);
        return rscs;
    }

    /**
     * Adds a third node with a copy of the shared resource to the setup created by
     * {@link #deploySharedResource(boolean)}. The copy is flagged INACTIVE like the others.
     */
    private Resource deployThirdSharedRscCopy(boolean externalLocking) throws Exception
    {
        satelliteState3 = new SatelliteState();
        stubSatellitePeer(mockSatellite3, mockExtToolsMgr, satelliteState3, false);

        enterScope();

        testNode3 = nodeFactory.create(
            testNode3Name,
            Node.Type.SATELLITE,
            null
        );
        testNode3.setPeer(mockSatellite3);
        nodesMap.put(testNode3Name, testNode3);

        StorPool storPool = storPoolFactory.create(
            testNode3,
            storPoolDfnMap.get(new StorPoolName(SHARED_SP_NAME)),
            DeviceProviderKind.LVM,
            freeSpaceMgrFactory.getInstance(new SharedStorPoolName(SHARED_SPACE_NAME)),
            externalLocking
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        leaveScope();

        return createSharedRscOnNode(testNode3Name);
    }

    private Resource createSharedRscOnNode(NodeName nodeName) throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, SHARED_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeName.displayValue,
            SHARED_RSC_NAME,
            0L,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            Resource.DiskfulBy.USER,
            false
        );
        Resource rsc = nodesMap.get(nodeName).getResource(sharedRscName);
        rsc.getStateFlags().enableFlags(Resource.Flags.INACTIVE);

        leaveScope();

        return rsc;
    }

    private void setRscActive(Resource rsc, boolean active) throws Exception
    {
        enterScope();
        if (active)
        {
            rsc.getStateFlags().disableFlags(Resource.Flags.INACTIVE);
        }
        else
        {
            rsc.getStateFlags().enableFlags(Resource.Flags.INACTIVE);
        }
        leaveScope();
    }

    /**
     * Creates a snapshot definition with a single snapshot on the given resource's node. No snapshot
     * volumes are created - the tests using this only care about the snapshot's existence per node.
     */
    private void setDiskState(String diskState) throws Exception
    {
        satelliteState.setOnVolume(testRscName, new VolumeNumber(0), SatelliteVolumeState::setDiskState, diskState);
    }

    /**
     * Marks the snapshot of the given node as the target of a running backup shipment, like
     * CtrlBackupRestoreApiCallHandler does for a received backup
     */
    private void markAsBackupTarget(SnapshotDefinition snapDfn, NodeName nodeName) throws Exception
    {
        enterScope();

        Props snapDfnProps = snapDfn.getSnapDfnProps();
        snapDfnProps.setProp(
            InternalApiConsts.KEY_SHIPPING_STATUS,
            InternalApiConsts.VALUE_SHIPPING,
            BackupShippingUtils.BACKUP_TARGET_PROPS_NAMESPC
        );
        snapDfnProps.setProp(
            InternalApiConsts.KEY_BACKUP_DST_NODE,
            nodeName.displayValue,
            BackupShippingUtils.BACKUP_TARGET_PROPS_NAMESPC
        );
        assertThat(BackupShippingUtils.isBackupTarget(snapDfn, nodesMap.get(nodeName))).isTrue();

        leaveScope();
    }

    private SnapshotDefinition createSnapshotOnNode(Resource rsc, String snapNameRef) throws Exception
    {
        enterScope();

        SnapshotDefinition snapDfn = snapshotDefinitionFactory.create(
            rsc.getResourceDefinition(),
            new SnapshotName(snapNameRef),
            new SnapshotDefinition.Flags[] {SnapshotDefinition.Flags.SUCCESSFUL}
        );
        SnapshotVolumeDefinition snapVlmDfn = snapshotVolumeDefinitionFactory.create(
            snapDfn,
            rsc.getResourceDefinition().getVolumeDfn(new VolumeNumber(0)),
            100 * 1024L,
            new SnapshotVolumeDefinition.Flags[0]
        );
        Snapshot snap = snapshotFactory.create(rsc, snapDfn, new Snapshot.Flags[] {});
        snapshotVolumeFactory.create(rsc, snap, snapVlmDfn);

        leaveScope();

        return snapDfn;
    }

    /**
     * Registers an additional per-node snapshot of the given snapshot definition on the given
     * resource's node, as it happens for every copy of a shared storage pool resource.
     */
    private Snapshot addSnapshotOnNode(SnapshotDefinition snapDfn, Resource rsc) throws Exception
    {
        enterScope();

        Snapshot snap = snapshotFactory.create(rsc, snapDfn, new Snapshot.Flags[] {});
        snapshotVolumeFactory.create(
            rsc,
            snap,
            snapDfn.getSnapshotVolumeDefinition(new VolumeNumber(0))
        );

        leaveScope();

        return snap;
    }

    /**
     * Restubs both mocked satellites to record, at the time of each satellite update, how many
     * per-node snapshots of the given snapshot definition are marked for deletion - i.e. how many
     * satellites would remove the backing snapshot at once.
     */
    private List<Integer> recordDeleteMarkedSnapshotsPerUpdate(SnapshotDefinition snapDfn)
    {
        List<Integer> deleteMarkedPerUpdate = Collections.synchronizedList(new ArrayList<>());
        Answer<Object> recordDeleteMarked = ignored ->
        {
            int marked = 0;
            for (Snapshot snap : new ArrayList<>(snapDfn.getAllSnapshots()))
            {
                if (!snap.isDeleted() && snap.getFlags().isSet(Snapshot.Flags.DELETE))
                {
                    marked++;
                }
            }
            deleteMarkedPerUpdate.add(marked);
            return Flux.empty();
        };
        Mockito.when(mockSatellite.apiCall(Mockito.anyString(), Mockito.any()))
            .thenAnswer(recordDeleteMarked);
        Mockito.when(mockSatellite2.apiCall(Mockito.anyString(), Mockito.any()))
            .thenAnswer(recordDeleteMarked);
        return deleteMarkedPerUpdate;
    }

    /**
     * Restubs all three mocked satellites to record, at the time of each satellite update, how many
     * per-node snapshots of the given snapshot definition are marked for deletion and how many are
     * still registered (not deleted), as an int pair [marked, registered]. A registered count lower
     * than the initial one means the executor's copy is gone, i.e. the deletion of the backing
     * snapshot was confirmed.
     */
    private List<int[]> recordDeleteMarkedAndRegisteredSnapshotsPerUpdate(SnapshotDefinition snapDfn)
    {
        List<int[]> countsPerUpdate = Collections.synchronizedList(new ArrayList<>());
        Answer<Object> recordCounts = ignored ->
        {
            int marked = 0;
            int registered = 0;
            for (Snapshot snap : new ArrayList<>(snapDfn.getAllSnapshots()))
            {
                if (!snap.isDeleted())
                {
                    registered++;
                    if (snap.getFlags().isSet(Snapshot.Flags.DELETE))
                    {
                        marked++;
                    }
                }
            }
            countsPerUpdate.add(new int[] {marked, registered});
            return Flux.empty();
        };
        Mockito.when(mockSatellite.apiCall(Mockito.anyString(), Mockito.any()))
            .thenAnswer(recordCounts);
        Mockito.when(mockSatellite2.apiCall(Mockito.anyString(), Mockito.any()))
            .thenAnswer(recordCounts);
        Mockito.when(mockSatellite3.apiCall(Mockito.anyString(), Mockito.any()))
            .thenAnswer(recordCounts);
        return countsPerUpdate;
    }

    private void createRscDfnWithVlmDfn(String rscNameStr) throws Exception
    {
        createRscDfnWithVlmDfn(rscNameStr, DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE);
    }

    private void createRscDfnWithVlmDfn(String rscNameStr, DeviceLayerKind... layerStack) throws Exception
    {
        enterScope();

        rscDfnMap.put(
            new ResourceName(rscNameStr),
            resourceDefinitionTestFactory.builder(rscNameStr)
                .setLayerStack(new ArrayList<>(Arrays.asList(layerStack)))
                .build()
        );
        volumeDefinitionTestFactory.builder(rscNameStr, 0)
            .setSize(100 * 1024L)
            .build();

        leaveScope();
    }

    private void deployTestResource(DeviceProviderKind providerKind) throws Exception
    {
        deployTestResource(providerKind, DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE);
    }

    private void deployTestResource(DeviceProviderKind providerKind, DeviceLayerKind... layerStack) throws Exception
    {
        createRscDfnWithVlmDfn(TEST_RSC_NAME, layerStack);

        enterScope();

        StorPoolDefinition storPoolDfn = storPoolDefinitionFactory.create(testStorPoolName);
        storPoolDfnMap.put(testStorPoolName, storPoolDfn);
        StorPool storPool = storPoolFactory.create(
            testNode,
            storPoolDfn,
            providerKind,
            getFreeSpaceMgr(storPoolDfn, testNode),
            false
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);
        if (providerKind == DeviceProviderKind.FILE || providerKind == DeviceProviderKind.FILE_THIN)
        {
            // reported by the satellite for file storage pools
            storPool.setSupportsSnapshot(true);
        }

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, TEST_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            TEST_NODE_NAME,
            TEST_RSC_NAME,
            0L,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            Resource.DiskfulBy.USER,
            false
        );

        leaveScope();
    }

    private SnapshotDefinition createSnapDfn(
        String rscNameStr,
        String snapNameStr,
        SnapshotDefinition.Flags... flags
    )
        throws Exception
    {
        enterScope();

        SnapshotDefinition snapDfn = snapshotDefinitionFactory.create(
            rscDfnMap.get(new ResourceName(rscNameStr)),
            new SnapshotName(snapNameStr),
            flags
        );

        leaveScope();

        return snapDfn;
    }

    private void createDeployedSnapshot() throws Exception
    {
        deployTestResource(DeviceProviderKind.LVM_THIN);
        satelliteOnline();

        // the mocked satellite reports no DRBD states, which counts as UpToDate, and immediately
        // "responds" to all updates, so the snapshot create flux runs through all of its stages
        evaluateTest(
            new CreateSnapshotCall(
                // snapshot registered
                ApiConsts.CREATED,
                // suspended IO
                ApiConsts.MODIFIED,
                // took snapshot
                ApiConsts.MODIFIED,
                // resumed IO
                ApiConsts.MODIFIED
            )
        );
    }

    private class CreateSnapshotCall extends AbsApiCallTester
    {
        private final List<String> nodeNames;
        private @Nullable List<String> flags;
        private String rscName;
        private String snapName;

        CreateSnapshotCall(long... expectedRcs)
        {
            super(
                ApiConsts.MASK_SNAPSHOT,
                ApiConsts.MASK_CRT,
                expectedRcs
            );
            nodeNames = new ArrayList<>();
            flags = new ArrayList<>();
            rscName = TEST_RSC_NAME;
            snapName = TEST_SNAP_NAME;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            // as the REST API does
            return collect(
                snapCrtApiCallHandlerProvider.get().createSnapshot(
                    new CreateMultiSnapRequest(
                        Collections.singleton(
                            new SnapReq(nodeNames, rscName, snapName, Collections.emptyMap(), flags)
                        )
                    )
                )
            );
        }

        public CreateSnapshotCall setFlags(String... flagsRef)
        {
            flags = new ArrayList<>(Arrays.asList(flagsRef));
            return this;
        }

        /**
         * As the REST API passes a JSON {@code "flags": null}.
         */
        public CreateSnapshotCall setNullFlags()
        {
            flags = null;
            return this;
        }

        public CreateSnapshotCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }

        public CreateSnapshotCall setSnapName(String snapNameRef)
        {
            snapName = snapNameRef;
            return this;
        }

        public CreateSnapshotCall setNodeNames(String... nodeNamesRef)
        {
            nodeNames.clear();
            nodeNames.addAll(Arrays.asList(nodeNamesRef));
            return this;
        }
    }

    private class DeleteSnapshotCall extends AbsApiCallTester
    {
        private String rscName;
        private String snapName;

        DeleteSnapshotCall(long... expectedRcs)
        {
            super(
                ApiConsts.MASK_SNAPSHOT,
                ApiConsts.MASK_DEL,
                expectedRcs
            );
            rscName = TEST_RSC_NAME;
            snapName = TEST_SNAP_NAME;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            return collect(
                snapDelApiCallHandlerProvider.get().deleteSnapshot(
                    rscName,
                    snapName,
                    null,
                    false
                )
            );
        }

        public DeleteSnapshotCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }
    }

    private class RestoreSnapshotCall extends AbsApiCallTester
    {
        private String fromRscName;
        private String snapName;
        private String toRscName;

        RestoreSnapshotCall(long... expectedRcs)
        {
            super(
                // exceptions of the restore handler are converted with a resource ("restoring") context
                ApiConsts.MASK_RSC,
                ApiConsts.MASK_CRT,
                expectedRcs
            );
            fromRscName = TEST_RSC_NAME;
            snapName = TEST_SNAP_NAME;
            toRscName = TEST_TARGET_RSC_NAME;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            return collect(
                snapRestoreApiCallHandlerProvider.get().restoreSnapshot(
                    Collections.emptyList(),
                    fromRscName,
                    snapName,
                    toRscName,
                    Collections.emptyMap()
                )
            );
        }

        public RestoreSnapshotCall setFromRscName(String fromRscNameRef)
        {
            fromRscName = fromRscNameRef;
            return this;
        }

        public RestoreSnapshotCall setToRscName(String toRscNameRef)
        {
            toRscName = toRscNameRef;
            return this;
        }
    }

    private class RollbackSnapshotCall extends AbsApiCallTester
    {
        private String rscName;
        private String snapName;

        RollbackSnapshotCall(long... expectedRcs)
        {
            super(
                ApiConsts.MASK_SNAPSHOT,
                ApiConsts.MASK_MOD,
                expectedRcs
            );
            rscName = TEST_RSC_NAME;
            snapName = TEST_SNAP_NAME;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            return collect(
                snapRollbackApiCallHandlerProvider.get().rollbackSnapshot(
                    rscName,
                    snapName,
                    null
                )
            );
        }

        public RollbackSnapshotCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }
    }
}
