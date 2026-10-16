package com.linbit.linstor.api;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.pojo.ResourceWithPayloadPojo;
import com.linbit.linstor.api.pojo.RscPojo;
import com.linbit.linstor.api.utils.AbsApiCallTester;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscToggleDiskApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscToggleDiskApiCallHandler.ToggleOp;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.FreeSpaceMgr;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscDfnObject.TransportType;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings("checkstyle:magicnumber")
public class RscToggleDiskApiTest extends ApiTestBase
{
    private static final String TEST_NODE_NAME = "TestSatellite";
    private static final String TEST_NODE_2_NAME = "TestSatellite2";
    private static final String TEST_RSC_NAME = "TestRsc";
    private static final String TEST_SP_NAME = "TestStorPool";
    private static final String TEST_DISKLESS_SP_NAME = "TestDisklessPool";
    private static final String TEST_SHARED_SPACE_NAME = "TestSharedSpace";

    @Inject
    private Provider<CtrlRscToggleDiskApiCallHandler> rscToggleDiskApiCallHandlerProvider;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private CtrlRscCrtApiCallHandler rscCrtApiCallHandler;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer mockSatellite;

    @Mock
    protected Peer mockSatellite2;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final NodeName testNodeName;
    private final NodeName testNode2Name;
    private final ResourceName testRscName;
    private final StorPoolName testStorPoolName;
    private final StorPoolName testDisklessStorPoolName;

    private Node testSatelliteNode;
    private Node testSatelliteNode2;
    private ResourceDefinition testRscDfn;
    private SatelliteState satelliteState;

    public RscToggleDiskApiTest() throws Exception
    {
        testNodeName = new NodeName(TEST_NODE_NAME);
        testNode2Name = new NodeName(TEST_NODE_2_NAME);
        testRscName = new ResourceName(TEST_RSC_NAME);
        testStorPoolName = new StorPoolName(TEST_SP_NAME);
        testDisklessStorPoolName = new StorPoolName(TEST_DISKLESS_SP_NAME);
    }

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(any()))
            .thenReturn(Mono.just(Collections.emptyMap()));

        satelliteState = new SatelliteState();
        stubSatellitePeer(mockSatellite, mockExtToolsMgr, satelliteState, true);
        stubSatellitePeer(mockSatellite2, mockExtToolsMgr, new SatelliteState(), true);
        stubAllExtToolsSupported(mockExtToolsMgr);

        testSatelliteNode = nodeFactory.create(
            testNodeName,
            Node.Type.SATELLITE,
            null
        );
        testSatelliteNode.setPeer(mockSatellite);
        nodesMap.put(testNodeName, testSatelliteNode);

        testSatelliteNode2 = nodeFactory.create(
            testNode2Name,
            Node.Type.SATELLITE,
            null
        );
        testSatelliteNode2.setPeer(mockSatellite2);
        nodesMap.put(testNode2Name, testSatelliteNode2);

        LayerPayload payload = new LayerPayload();
        payload.getDrbdRscDfn().sharedSecret = "NotTellingYou";
        payload.getDrbdRscDfn().transportType = TransportType.IP;
        testRscDfn = resourceDefinitionFactory.create(
            testRscName,
            null,
            null,
            Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE),
            payload,
            createDefaultResourceGroup()
        );
        rscDfnMap.put(testRscName, testRscDfn);

        volumeDefinitionFactory.create(
            testRscDfn,
            new VolumeNumber(0),
            1000,
            100 * 1024L,
            null
        );

        ctrlConf.setProp(
            InternalApiConsts.KEY_CLUSTER_LOCAL_ID,
            randomUUID().toString(),
            ApiConsts.NAMESPC_CLUSTER
        );

        leaveScope();
    }

    /*
     * not-found validation
     */

    @Test
    public void toggleDiskUnknownNode() throws Exception
    {
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_NODE)
                .setNodeName("UnknownNode")
        );
    }

    @Test
    public void toggleDiskUnknownRscDfn() throws Exception
    {
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void toggleDiskRscNotDeployedOnNode() throws Exception
    {
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_RSC)
        );
    }

    /*
     * noop validation
     */

    @Test
    public void toggleDiskAlreadyDiskful() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(TEST_NODE_NAME, 0L, TEST_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.INFO_NOOP)
        );
    }

    @Test
    public void toggleDiskAlreadyDiskless() throws Exception
    {
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKLESS, ApiConsts.INFO_NOOP)
        );
    }

    /*
     * diskful -> diskless validation
     */

    @Test
    public void toggleDisklessLastDiskfulRejected() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(TEST_NODE_NAME, 0L, TEST_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKLESS, ApiConsts.FAIL_INSUFFICIENT_REPLICA_COUNT)
        );

        Resource rsc = testSatelliteNode.getResource(testRscName);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_REMOVE_REQUESTED)).isFalse();
    }

    @Test
    public void toggleDisklessWithBackingStorPoolRejected() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode2, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(TEST_NODE_NAME, 0L, TEST_SP_NAME);
        createRscOnNode(TEST_NODE_2_NAME, 0L, TEST_SP_NAME);

        // toggling to diskless while explicitly specifying a storage pool with backing disk is rejected
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKLESS, ApiConsts.FAIL_INVLD_STOR_POOL_NAME)
                .setNodeName(TEST_NODE_2_NAME)
                .setStorPoolName(TEST_SP_NAME)
        );

        Resource rsc = testSatelliteNode2.getResource(testRscName);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_REMOVE_REQUESTED)).isFalse();
    }

    @Test
    public void toggleDiskOfCbtSessionRejected() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);
        // the diskless replica of a CBT session must not become a further diskful one
        markCbtSessionRscDfn(testRscDfn, TEST_NODE_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_IN_USE)
                .setStorPoolName(TEST_SP_NAME)
        );

        Resource rsc = testSatelliteNode.getResource(testRscName);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_ADD_REQUESTED)).isFalse();
    }

    /*
     * diskless -> diskful validation
     */

    @Test
    public void toggleDiskfulUnknownStorPool() throws Exception
    {
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_DFLT_STOR_POOL)
                .setStorPoolName("UnknownStorPool")
        );
    }

    @Test
    public void toggleDiskfulMigrateFromUnknownNode() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_NODE)
                .setStorPoolName(TEST_SP_NAME)
                .setMigrateFrom("UnknownNode")
        );
    }

    @Test
    public void toggleDiskfulMigrateFromNodeWithoutResource() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        // the migration source node exists but does not have the resource deployed
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_NOT_FOUND_RSC)
                .setStorPoolName(TEST_SP_NAME)
                .setMigrateFrom(TEST_NODE_2_NAME)
        );
    }

    @Test
    public void toggleDiskfulIntoUsedSharedStorPoolWhileInUseRejected() throws Exception
    {
        createDisklessRscNextToUsedSharedStorPool();
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setInUse, true);

        evaluateToggleIntoUsedSharedStorPoolRejected();
    }

    @Test
    public void toggleDiskfulIntoUsedSharedStorPoolWhileOpenRejected() throws Exception
    {
        createDisklessRscNextToUsedSharedStorPool();
        // Secondary, but the device is held open, for example by a read-only opener
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setInUse, false);
        satelliteState.setOnResource(testRscName, SatelliteResourceState::setOpen, true);

        evaluateToggleIntoUsedSharedStorPoolRejected();
    }

    @Test
    public void toggleDiskfulIntoUsedSharedStorPoolCommitsInactive() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createDisklessRscNextToUsedSharedStorPool();
        Resource rsc = testSatelliteNode.getResource(testRscName);

        // stop after the toggle's own transaction, as a controller that dies right after its commit would
        rscToggleDiskApiCallHandlerProvider.get().resourceToggleDisk(
            TEST_NODE_NAME,
            TEST_RSC_NAME,
            TEST_SP_NAME,
            null,
            null,
            ToggleOp.INTO_DRBD_DISKFUL,
            null
        )
            .contextWrite(contextWrite())
            .take(1)
            .blockLast();

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_ADD_REQUESTED)).isTrue();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void toggleDisklessFromUsedSharedStorPoolGetsOwnNodeId() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createDisklessRscNextToUsedSharedStorPool();
        Resource rsc = testSatelliteNode.getResource(testRscName);
        Resource sharedPeer = testSatelliteNode2.getResource(testRscName);
        toggleDisk(ToggleOp.INTO_DRBD_DISKFUL, TEST_SP_NAME);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(getDrbdNodeId(rsc)).isEqualTo(getDrbdNodeId(sharedPeer));

        ApiCallRc rc = toggleDisk(ToggleOp.INTO_DRBD_DISKLESS, TEST_DISKLESS_SP_NAME);

        assertThat(rc.hasErrors()).as(rc.toString()).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
        // the INACTIVE copy held the shared peer's node-id, an active diskless peer needs its own
        assertThat(getDrbdNodeId(rsc)).isNotEqualTo(getDrbdNodeId(sharedPeer));
    }

    @Test
    public void createInactiveOnTieBreakerIntoUsedSharedStorPool() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createDisklessRscNextToUsedSharedStorPool(
            Resource.Flags.DRBD_DISKLESS.flagValue | Resource.Flags.TIE_BREAKER.flagValue
        );
        Resource rsc = testSatelliteNode.getResource(testRscName);
        List<Integer> inactiveLayerIds = recordInactiveRscLayerIdsPerUpdate(rsc);

        // "resource create --inactive" on the tiebreaker toggles it into a copy of the shared data
        ApiCallRc rc = createRscOnNodeViaApi(TEST_NODE_NAME, Resource.Flags.INACTIVE.flagValue, TEST_SP_NAME);

        assertThat(rc.hasErrors()).as(rc.toString()).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.TIE_BREAKER)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVATING)).isFalse();
        assertThat(rsc.getProps().getProp(ApiConsts.KEY_STOR_POOL_NAME)).isEqualTo(TEST_SP_NAME);
        // a deactivation sent before the toggle recreated the layer data would carry the replaced layer data ID,
        // which the satellite reports back after the controller forgot it
        assertThat(inactiveLayerIds).isNotEmpty().containsOnly(rsc.getLayerData().getRscLayerId());
    }

    @Test
    public void createOnTieBreakerIntoUsedSharedStorPoolDeactivates() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createDisklessRscNextToUsedSharedStorPool(
            Resource.Flags.DRBD_DISKLESS.flagValue | Resource.Flags.TIE_BREAKER.flagValue
        );
        Resource rsc = testSatelliteNode.getResource(testRscName);

        // without --inactive as well: the toggle into an occupied shared storage pool deactivates the new copy
        ApiCallRc rc = createRscOnNodeViaApi(TEST_NODE_NAME, 0L, TEST_SP_NAME);

        assertThat(rc.hasErrors()).as(rc.toString()).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void createInactiveOnTieBreakerIntoLocalStorPool() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode2, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_2_NAME, 0L, TEST_SP_NAME);
        createRscOnNode(
            TEST_NODE_NAME,
            Resource.Flags.DRBD_DISKLESS.flagValue | Resource.Flags.TIE_BREAKER.flagValue,
            TEST_DISKLESS_SP_NAME
        );
        Resource rsc = testSatelliteNode.getResource(testRscName);
        List<Integer> inactiveLayerIds = recordInactiveRscLayerIdsPerUpdate(rsc);

        // the toggle itself only deactivates for an occupied shared storage pool, --inactive must still apply
        ApiCallRc rc = createRscOnNodeViaApi(TEST_NODE_NAME, Resource.Flags.INACTIVE.flagValue, TEST_SP_NAME);

        assertThat(rc.hasErrors()).as(rc.toString()).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.TIE_BREAKER)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(inactiveLayerIds).isNotEmpty().containsOnly(rsc.getLayerData().getRscLayerId());
    }

    @Test
    public void createInactiveOnTieBreakerNeverSendsActiveDisk() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode2, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_2_NAME, 0L, TEST_SP_NAME);
        createRscOnNode(
            TEST_NODE_NAME,
            Resource.Flags.DRBD_DISKLESS.flagValue | Resource.Flags.TIE_BREAKER.flagValue,
            TEST_DISKLESS_SP_NAME
        );
        Resource rsc = testSatelliteNode.getResource(testRscName);
        AtomicInteger activeDiskUpdates = new AtomicInteger();
        Mockito.when(mockSatellite.apiCall(Mockito.anyString(), Mockito.any())).thenAnswer(
            ignored ->
            {
                StateFlags<Resource.Flags> flags = rsc.getStateFlags();
                boolean diskRequested = flags.isSomeSet(
                    Resource.Flags.DISK_ADD_REQUESTED,
                    Resource.Flags.DISK_ADDING
                ) || flags.isUnset(Resource.Flags.DRBD_DISKLESS);
                if (diskRequested && flags.isUnset(Resource.Flags.INACTIVE))
                {
                    activeDiskUpdates.incrementAndGet();
                }
                return Flux.empty();
            }
        );

        ApiCallRc rc = createRscOnNodeViaApi(TEST_NODE_NAME, Resource.Flags.INACTIVE.flagValue, TEST_SP_NAME);

        assertThat(rc.hasErrors()).as(rc.toString()).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        // the satellite must never get the new disk while the resource is still active
        assertThat(activeDiskUpdates.get()).isZero();
    }

    /*
     * state machine start (up to the mocked satellite)
     */

    @Test
    public void toggleDiskfulOfflineSatellite() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        setSatelliteOnline(mockSatellite, false);

        evaluateTest(
            new ToggleDiskCall(
                ToggleOp.INTO_DRBD_DISKFUL,
                // addition of disk registered
                ApiConsts.MODIFIED,
                // satellite is offline, operation stays pending
                ApiConsts.WARN_NOT_CONNECTED
            )
                .setStorPoolName(TEST_SP_NAME)
        );

        // the operation is only requested; it is continued when the satellite reconnects
        Resource rsc = testSatelliteNode.getResource(testRscName);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_ADD_REQUESTED)).isTrue();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
    }

    @Test
    public void toggleDiskfulOnlineSatellite() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);

        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_NAME, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);

        evaluateTest(
            new ToggleDiskCall(
                ToggleOp.INTO_DRBD_DISKFUL,
                // addition of disk registered
                ApiConsts.MODIFIED,
                // "Added disk on ..."
                ApiConsts.MODIFIED,
                // updated resync-after entries
                ApiConsts.MASK_INFO
            )
                .setStorPoolName(TEST_SP_NAME)
        );

        Resource rsc = testSatelliteNode.getResource(testRscName);
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_ADD_REQUESTED)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
    }

    /*
     * helpers
     */

    private StorPool createStorPool(Node node, StorPoolName storPoolName, DeviceProviderKind kind) throws Exception
    {
        return createStorPool(node, storPoolName, kind, null);
    }

    private StorPool createStorPool(
        Node node,
        StorPoolName storPoolName,
        DeviceProviderKind kind,
        @Nullable SharedStorPoolName sharedSpaceName
    )
        throws Exception
    {
        enterScope();

        StorPoolDefinition storPoolDfn = storPoolDfnMap.get(storPoolName);
        if (storPoolDfn == null)
        {
            storPoolDfn = storPoolDefinitionFactory.create(storPoolName);
            storPoolDfnMap.put(storPoolName, storPoolDfn);
        }
        FreeSpaceMgr freeSpaceMgr = sharedSpaceName == null ?
            getFreeSpaceMgr(storPoolDfn, node) :
            freeSpaceMgrFactory.getInstance(sharedSpaceName);
        StorPool storPool = storPoolFactory.create(
            node,
            storPoolDfn,
            kind,
            freeSpaceMgr,
            false
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        leaveScope();

        return storPool;
    }

    private void createRscOnNode(String nodeNameStr, long flags, String storPoolNameStr) throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolNameStr);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeNameStr,
            TEST_RSC_NAME,
            flags,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            Collections.emptyList(),
            null,
            null
        );

        leaveScope();
    }

    private void createDisklessRscNextToUsedSharedStorPool() throws Exception
    {
        createDisklessRscNextToUsedSharedStorPool(Resource.Flags.DRBD_DISKLESS.flagValue);
    }

    private void createDisklessRscNextToUsedSharedStorPool(long disklessRscFlags) throws Exception
    {
        SharedStorPoolName sharedSpaceName = new SharedStorPoolName(TEST_SHARED_SPACE_NAME);
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM, sharedSpaceName);
        createStorPool(testSatelliteNode2, testStorPoolName, DeviceProviderKind.LVM, sharedSpaceName);
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(TEST_NODE_2_NAME, 0L, TEST_SP_NAME);
        createRscOnNode(TEST_NODE_NAME, disklessRscFlags, TEST_DISKLESS_SP_NAME);
    }

    private ApiCallRc toggleDisk(ToggleOp toggleOp, String storPoolNameStr)
    {
        ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
        rscToggleDiskApiCallHandlerProvider.get().resourceToggleDisk(
            TEST_NODE_NAME,
            TEST_RSC_NAME,
            storPoolNameStr,
            null,
            null,
            toggleOp,
            null
        )
            .contextWrite(contextWrite())
            .toStream()
            .forEach(apiCallRc::addEntries);
        return apiCallRc;
    }

    private ApiCallRc createRscOnNodeViaApi(String nodeNameStr, long flags, String storPoolNameStr)
    {
        ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
        rscCrtApiCallHandler.createResource(
            Collections.singletonList(
                new ResourceWithPayloadPojo(
                    new RscPojo(
                        TEST_RSC_NAME,
                        nodeNameStr,
                        flags,
                        Collections.singletonMap(ApiConsts.KEY_STOR_POOL_NAME, storPoolNameStr)
                    ),
                    Collections.emptyList(),
                    null,
                    null,
                    null,
                    null
                )
            ),
            Resource.DiskfulBy.USER,
            false,
            Collections.emptyList(),
            false
        )
            .contextWrite(contextWrite())
            .toStream()
            .forEach(apiCallRc::addEntries);
        return apiCallRc;
    }

    /**
     * Restubs the mocked satellite of {@value #TEST_NODE_NAME} to record, at the time of each satellite update, the
     * layer data ID of the given resource while it is inactive.
     */
    private List<Integer> recordInactiveRscLayerIdsPerUpdate(Resource rsc)
    {
        List<Integer> inactiveLayerIds = Collections.synchronizedList(new ArrayList<>());
        Mockito.when(mockSatellite.apiCall(Mockito.anyString(), Mockito.any())).thenAnswer(
            ignored ->
            {
                if (rsc.getStateFlags().isSet(Resource.Flags.INACTIVE))
                {
                    inactiveLayerIds.add(rsc.getLayerData().getRscLayerId());
                }
                return Flux.empty();
            }
        );
        return inactiveLayerIds;
    }

    private void evaluateToggleIntoUsedSharedStorPoolRejected() throws Exception
    {
        Resource rsc = testSatelliteNode.getResource(testRscName);
        int nodeIdBefore = getDrbdNodeId(rsc);

        // the shared data is already used on the other node, so the in-use diskless resource would have to
        // be deactivated to become a copy of it
        evaluateTest(
            new ToggleDiskCall(ToggleOp.INTO_DRBD_DISKFUL, ApiConsts.FAIL_IN_USE)
                .setStorPoolName(TEST_SP_NAME)
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DISK_ADD_REQUESTED)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
        assertThat(rsc.getProps().getProp(ApiConsts.KEY_STOR_POOL_NAME)).isEqualTo(TEST_DISKLESS_SP_NAME);
        assertThat(getDrbdNodeId(rsc)).isEqualTo(nodeIdBefore);
    }

    private int getDrbdNodeId(Resource rsc)
    {
        return ((DrbdRscData<?>) rsc.getLayerData()).getNodeId().value;
    }

    private class ToggleDiskCall extends AbsApiCallTester
    {
        private final ToggleOp toggleOp;
        private String nodeName;
        private String rscName;
        private String storPoolName;
        private String migrateFrom;

        ToggleDiskCall(ToggleOp toggleOpRef, long... expectedRcs)
        {
            super(
                ApiConsts.MASK_RSC,
                ApiConsts.MASK_MOD,
                expectedRcs
            );
            toggleOp = toggleOpRef;
            nodeName = TEST_NODE_NAME;
            rscName = TEST_RSC_NAME;
            storPoolName = null;
            migrateFrom = null;
        }

        ToggleDiskCall setNodeName(String nodeNameRef)
        {
            nodeName = nodeNameRef;
            return this;
        }

        ToggleDiskCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }

        ToggleDiskCall setStorPoolName(String storPoolNameRef)
        {
            storPoolName = storPoolNameRef;
            return this;
        }

        ToggleDiskCall setMigrateFrom(String migrateFromRef)
        {
            migrateFrom = migrateFromRef;
            return this;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
            rscToggleDiskApiCallHandlerProvider.get().resourceToggleDisk(
                nodeName,
                rscName,
                storPoolName,
                migrateFrom,
                null,
                toggleOp,
                null
            )
                .contextWrite(contextWrite())
                .toStream()
                .forEach(apiCallRc::addEntries);
            return apiCallRc;
        }
    }
}
