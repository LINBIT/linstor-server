package com.linbit.linstor.api;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.utils.AbsApiCallTester;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscMakeAvailableApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.identifier.SnapshotName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.FreeSpaceMgr;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceConnection;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotControllerFactory;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.SnapshotDefinitionControllerFactory;
import com.linbit.linstor.core.objects.SnapshotVolumeDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.event.EventStreamClosedException;
import com.linbit.linstor.event.EventWaiter;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.layer.LayerPayload.DrbdRscDfnPayload;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.netcom.PeerNotConnectedException;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscDfnObject.TransportType;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;
import com.linbit.linstor.utils.layer.LayerRscUtils;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.scheduler.VirtualTimeScheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings("checkstyle:magicnumber")
public class RscMakeAvailableApiTest extends ApiTestBase
{
    private static final String PROP_KEY_TWO_PRIMARIES = "allow-two-primaries";
    private static final String PROP_KEY_PROTOCOL = "protocol";
    private static final String SHARED_RSC_NAME = "SharedRsc";
    private static final String SHARED_SP_NAME = "SharedPool";
    private static final String SHARED_SPACE_NAME = "SharedSpace";
    private static final String SITE_SP_NAME = "SitePool";
    private static final String SITE_A_SPACE_NAME = "SiteA";
    private static final String SITE_B_SPACE_NAME = "SiteB";
    private static final ResourceState NOT_CONNECTED_STATE = new ResourceState(
        false,
        Collections.emptyMap(),
        false,
        false,
        null,
        null
    );

    @Inject
    private Provider<CtrlRscMakeAvailableApiCallHandler> rscMakeAvailableApiCallHandlerProvider;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private ResourceStateEvent resourceStateEvent;
    @Inject
    private SnapshotDefinitionControllerFactory snapshotDefinitionFactory;
    @Inject
    private SnapshotControllerFactory snapshotFactory;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    // no mocked satellite reports a resource state, so the waits for a ready resource would only end at their
    // timeout; an empty stream lets them complete at once
    @Bind
    @Mock
    protected EventWaiter eventWaiter;

    @Mock
    protected Peer mockSatellite;

    @Mock
    protected Peer mockSatellite2;

    @Mock
    protected Peer mockSatellite3;

    @Mock
    protected Peer mockSatellite4;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final NodeName testNodeName;
    private final NodeName testNode2Name;
    private final NodeName testNode3Name;
    private final NodeName testNode4Name;
    private final ResourceName testRscName;
    private final StorPoolName testStorPoolName;
    private final StorPoolName testDisklessStorPoolName;

    private Node testSatelliteNode;
    private ResourceDefinition testRscDfn;
    private SatelliteState satelliteState;
    private SatelliteState satelliteState2;
    private SatelliteState satelliteState3;

    public RscMakeAvailableApiTest() throws Exception
    {
        testNodeName = new NodeName("TestSatellite");
        testNode2Name = new NodeName("TestSatellite2");
        testNode3Name = new NodeName("TestSatellite3");
        testNode4Name = new NodeName("TestSatellite4");
        testRscName = new ResourceName("TestRsc");
        testStorPoolName = new StorPoolName("TestStorPool");
        testDisklessStorPoolName = new StorPoolName("TestDisklessPool");
    }

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(any()))
            .thenReturn(Mono.just(Collections.emptyMap()));
        Mockito.when(eventWaiter.waitForStream(any(), any())).thenReturn(Flux.empty());

        satelliteState = new SatelliteState();
        satelliteState2 = new SatelliteState();
        satelliteState3 = new SatelliteState();
        stubSatellitePeer(mockSatellite, mockExtToolsMgr, satelliteState, true);
        stubSatellitePeer(mockSatellite2, mockExtToolsMgr, satelliteState2, true);
        stubSatellitePeer(mockSatellite3, mockExtToolsMgr, satelliteState3, true);
        stubSatellitePeer(mockSatellite4, mockExtToolsMgr, new SatelliteState(), true);
        stubAllExtToolsSupported(mockExtToolsMgr);

        testSatelliteNode = nodeFactory.create(
            testNodeName,
            Node.Type.SATELLITE,
            null
        );
        testSatelliteNode.setPeer(mockSatellite);
        nodesMap.put(testNodeName, testSatelliteNode);

        LayerPayload payload = new LayerPayload();
        DrbdRscDfnPayload drbdRscDfn = payload.getDrbdRscDfn();
        drbdRscDfn.sharedSecret = "NotTellingYou";
        drbdRscDfn.transportType = TransportType.IP;
        testRscDfn = resourceDefinitionFactory.create(
            testRscName,
            null,
            null,
            Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE),
            payload,
            createDefaultResourceGroup()
        );
        rscDfnMap.put(testRscName, testRscDfn);

        ctrlConf.setProp(
            InternalApiConsts.KEY_CLUSTER_LOCAL_ID,
            randomUUID().toString(),
            ApiConsts.NAMESPC_CLUSTER
        );

        commitAndCleanUp(true);
    }

    @After
    @Override
    public void tearDown() throws Exception
    {
        commitAndCleanUp(false);
    }

    @Test
    public void makeAvailableUnknownRscDfn() throws Exception
    {
        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void makeAvailableUnknownNode() throws Exception
    {
        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_FOUND_NODE)
                .setNodeName("UnknownNode")
        );
    }

    @Test
    public void makeAvailableAlreadyDeployed() throws Exception
    {
        addStorPool();
        createResourceOnNode();

        evaluateTest(
            new MakeAvailableCall(
                // "Resource already deployed as requested"
                ApiConsts.MASK_SUCCESS
            )
        );

        assertThat(testSatelliteNode.getResource(testRscName)).isNotNull();
        assertThat(testRscDfn.getResourceCount()).isEqualTo(1);
    }

    @Test
    public void makeAvailableLayerStackMismatch() throws Exception
    {
        addStorPool();
        createResourceOnNode();

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_INVLD_LAYER_STACK)
                .setLayerStack("storage")
        );
    }

    @Test
    public void makeAvailableNoStorPoolFound() throws Exception
    {
        // no storage pool exists on the target node, so the autoplacer cannot place the resource
        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_FOUND_STOR_POOL)
        );

        assertThat(testRscDfn.getResourceCount()).isEqualTo(0);
    }

    @Test
    public void makeAvailableDeployNewResource() throws Exception
    {
        Mockito.when(mockPeer.isOnline()).thenReturn(true);
        addStorPool();

        evaluateTest(
            new MakeAvailableCall(
                // StorPoolName property set on the new resource
                ApiConsts.CREATED,
                // Registered
                ApiConsts.CREATED,
                // Deployed
                ApiConsts.MODIFIED,
                // No volumes => WARN_NOT_FOUND response
                ApiConsts.WARN_NOT_FOUND,
                // updated resync-after entries
                ApiConsts.MASK_INFO
            )
        );

        assertThat(testSatelliteNode.getResource(testRscName)).isNotNull();
        assertThat(testRscDfn.getResourceCount()).isEqualTo(1);
    }

    @Test
    public void makeAvailableRevertsDeleteFlags() throws Exception
    {
        addStorPool();
        createResourceOnNode();

        enterScope();
        Resource rsc = testSatelliteNode.getResource(testRscName);
        rsc.getStateFlags().enableFlags(Resource.Flags.DELETE);
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall(
                // "Resource already deployed as requested"
                ApiConsts.MASK_SUCCESS
            )
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.DELETE)).isFalse();
    }

    /*
     * shared storage pool tests: STORAGE-only layer stack, a single diskful copy in a shared storage
     * pool (mirrors the CloudStack setup)
     */

    @Test
    public void makeAvailableActivatesInactiveSharedStorPoolRsc() throws Exception
    {
        // resource deactivated - make-available on the same node has to reactivate it
        Resource rsc = createInactiveSharedStorPoolRsc();

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void makeAvailableDualPrimaryActivatesInactiveSharedStorPoolRsc() throws Exception
    {
        // the resource is not in use (active) anywhere, so there is no live migration to prepare and
        // the resource is simply made available, i.e. reactivated - clients that cannot tell a
        // live-migration attach from a plain attach always set auto_manage_dual_primary
        Resource rsc = createInactiveSharedStorPoolRsc();

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void makeAvailableCreatesSharedStorPoolRscWhenNoActiveCopy() throws Exception
    {
        // the single copy on the first node is INACTIVE - make-available on the second node has to
        // create the resource there reusing the shared data, ending with a usable (active) resource
        Resource rsc = createInactiveSharedStorPoolRsc();

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void makeAvailableDualPrimaryCreatesSharedStorPoolRscWhenNoActiveCopy() throws Exception
    {
        // same as above but with auto_manage_dual_primary: nothing is in use, so this is a plain
        // attach on the second node
        Resource rsc = createInactiveSharedStorPoolRsc();

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void makeAvailableSharedStorPoolRscIgnoresFreeSpace() throws Exception
    {
        // the shared LV already exists, so creating another leg for it does not allocate any new
        // space: a full shared storage pool must not fail the free-space check
        Resource rsc = createInactiveSharedStorPoolRsc();

        enterScope();
        nodesMap.get(testNode2Name)
            .getStorPool(new StorPoolName(SHARED_SP_NAME))
            .getFreeSpaceTracker()
            .setCapacityInfo(0, 10_000_000);
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void makeAvailableRefusesSharedRscCreationWhenSnapshotMissingOnNode() throws Exception
    {
        // moving the active copy of a shared resource to a node that does not hold its snapshots is
        // allowed: the snapshot data lives once on the shared pool, so the new copy receives the
        // per-node snapshot objects and can manage the snapshots' shared backing data
        Resource rsc = createInactiveSharedStorPoolRsc();
        SnapshotDefinition snapDfn = createSnapshotOnNode(rsc, "snap1");

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNotNull();
    }

    @Test
    public void makeAvailableDualPrimarySharedRscCreationWithSnapshotObjects() throws Exception
    {
        // same as above: nothing is in use, so auto_manage_dual_primary degrades to a plain attach;
        // the new copy receives the snapshot objects as well
        Resource rsc = createInactiveSharedStorPoolRsc();
        SnapshotDefinition snapDfn = createSnapshotOnNode(rsc, "snap1");

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNotNull();
    }

    @Test
    public void makeAvailableActivationSelfHealsSnapshotObjects() throws Exception
    {
        // both copies exist and are INACTIVE, but only the first node holds the snapshot objects
        // (legacy state): reactivating on the second node creates the missing objects there
        Resource rsc = createInactiveSharedStorPoolRsc();
        Resource rsc2 = createSharedStorPoolRscOnNode(testNode2Name, true);
        SnapshotDefinition snapDfn = createSnapshotOnNode(rsc, "snap1");

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        assertThat(rsc2.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNotNull();
    }

    @Test
    public void makeAvailableActivatesInactiveSharedStorPoolRscWithSnapshotsOnSameNode() throws Exception
    {
        // reactivating on the node that holds the snapshots stays allowed
        Resource rsc = createInactiveSharedStorPoolRsc();
        createSnapshotOnNode(rsc, "snap1");

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME),
            false
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void createResourceDbCreatesSnapshotObjectsForSharedRsc() throws Exception
    {
        // the plain resource-create path also propagates the snapshot objects to the new copy of the
        // shared storage pool: the snapshot data lives once on the shared pool, so every copy holds it
        Resource rsc = createInactiveSharedStorPoolRsc();
        SnapshotDefinition snapDfn = createSnapshotOnNode(rsc, "snap1");

        enterScope();
        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, SHARED_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            testNode2Name.displayValue,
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
        commitAndCleanUp(true);

        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNotNull();
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNotNull();
    }

    @Test
    public void createResourceDbDoesNotPropagateForeignSnapshots() throws Exception
    {
        // mixed setup: the existing copy and its snapshot live on a standalone (non-shared) storage
        // pool of the first node. A new copy on a shared pool of the second node has no access to
        // that snapshot's data, so it must not receive the snapshot objects
        Node node2 = createSecondNode();
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
        createStorPool(
            node2,
            new StorPoolName(SHARED_SP_NAME),
            DeviceProviderKind.LVM,
            new SharedStorPoolName(SHARED_SPACE_NAME)
        );

        enterScope();
        ResourceDefinition rscDfn = resourceDefinitionTestFactory.builder(SHARED_RSC_NAME)
            .setLayerStack(new ArrayList<>(Collections.singletonList(DeviceLayerKind.STORAGE)))
            .build();
        rscDfnMap.put(rscDfn.getName(), rscDfn);
        volumeDefinitionTestFactory.builder(SHARED_RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();
        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, testStorPoolName.displayValue);
        ctrlRscCrtApiHelper.createResourceDb(
            testNodeName.displayValue,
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
        commitAndCleanUp(true);

        Resource standaloneRsc = testSatelliteNode.getResource(new ResourceName(SHARED_RSC_NAME));
        SnapshotDefinition snapDfn = createSnapshotOnNode(standaloneRsc, "snap1");

        enterScope();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, SHARED_SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            testNode2Name.displayValue,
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
        commitAndCleanUp(true);

        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNotNull();
        // the snapshot's data is not on the shared space, so no objects were propagated
        assertThat(snapDfn.getSnapshot(testNode2Name)).isNull();
    }

    @Test
    public void makeAvailableDualPrimarySharedRefusedWhileResizing() throws Exception
    {
        // counterpart of the resize guard (a resize is refused while the resource is active on two
        // nodes): the dual-active window must also not open while a volume is still being resized
        Resource rsc = createInactiveSharedStorPoolRsc();

        enterScope();
        rsc.getStateFlags().disableFlags(Resource.Flags.INACTIVE);
        rscDfnMap.get(new ResourceName(SHARED_RSC_NAME))
            .getVolumeDfn(new VolumeNumber(0))
            .getFlags()
            .enableFlags(VolumeDefinition.Flags.RESIZE);
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_IN_USE)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );

        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNull();
    }

    @Test
    public void makeAvailableDualPrimarySharedRefusedWithSnapshots() throws Exception
    {
        // opening the dual-active window is refused while the migration source still has snapshots
        Resource rsc = createInactiveSharedStorPoolRsc();
        createSnapshotOnNode(rsc, "snap1");

        enterScope();
        rsc.getStateFlags().disableFlags(Resource.Flags.INACTIVE);
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_EXISTS_SNAPSHOT)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );

        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNull();
    }

    @Test
    public void makeAvailableDualPrimarySharedRefusedWithSnapshotsOnOtherNodeOnly() throws Exception
    {
        // the snapshot data lives once on the shared pool, so the dual-active window stays refused
        // even if the migration source is missing the per-node snapshot objects (legacy state, see
        // makeAvailableActivationSelfHealsSnapshotObjects)
        Resource rsc = createInactiveSharedStorPoolRsc();
        Resource rsc2 = createSharedStorPoolRscOnNode(testNode2Name, false);
        createSnapshotOnNode(rsc, "snap1");

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_EXISTS_SNAPSHOT)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNodeName.displayValue)
                .setAutoManageDualPrimary(true)
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(rsc2.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    /*
     * shared storage pool with external locking (e.g. lvmlockd) tests
     */

    @Test
    public void makeAvailableExternalLockingDeactivatesActiveCopy() throws Exception
    {
        // without auto_manage_dual_primary an externally locked shared pool behaves like any other
        // shared pool: the active copy is deactivated before the new leg takes over the shared data
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, true, false);

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        // no live migration: the new leg locks the LV exclusively
        assertThat(getSharedTargetMarker()).isNull();
    }

    @Test
    public void makeAvailableSharedRefusedWhileActiveNodeOffline() throws Exception
    {
        // the node with the active copy is offline, so the controller cannot confirm that the shared
        // data is released there: it might still be in use (linstor-server#1431)
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, false, false);
        Resource rsc2 = createSharedStorPoolRscOnNode(testNode2Name, true);
        setSatelliteOnline(mockSatellite, false);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_CONNECTED)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc2.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void makeAvailableSharedNewCopyRefusedWhileActiveNodeOffline() throws Exception
    {
        // same with a copy that has to be created first: the active copy stays active and no new copy
        // of the shared data is created
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, false, false);
        setSatelliteOnline(mockSatellite, false);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_CONNECTED)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNull();
    }

    @Test
    public void makeAvailableSharedEvictedNodeIsTakenOver() throws Exception
    {
        // an evicted node was declared dead, so the other node may take over the shared data
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, false, false);
        Resource rsc2 = createSharedStorPoolRscOnNode(testNode2Name, true);
        setSatelliteOnline(mockSatellite, false);
        enterScope();
        testSatelliteNode.markEvicted();
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue),
            false
        );

        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(rsc2.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void makeAvailableDualPrimaryExternalLockingDualActive() throws Exception
    {
        // live migration on an externally locked shared pool: the migration source stays active and
        // the new leg is created INACTIVE first - giving the source satellite the chance to downgrade
        // its LV locks to shared locks - and activated afterwards, ending with both legs active
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, true, false);

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME));
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        // the dual-active window is not managed via DRBD net options
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
        // but the source has to share its LV locks with the new leg
        assertThat(getSharedTargetMarker()).isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryExternalLockingActivatesInactiveCopy() throws Exception
    {
        // like above, but the target already has an INACTIVE copy: it is marked as migration target (so the
        // source downgrades to shared LV locks) before it is activated
        Resource rsc = createSharedStorPoolRsc(DeviceProviderKind.LVM, true, false);
        Resource rsc2 = createSharedStorPoolRscOnNode(testNode2Name, true);

        evaluateTest(
            new MakeAvailableCall()
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(rsc2.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(getSharedTargetMarker()).isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryExternalLockingUnsupportedProvider() throws Exception
    {
        // a dual-active window on an externally locked pool requires the backing volumes to support
        // shared locks, which ZFS volumes do not
        createSharedStorPoolRsc(DeviceProviderKind.ZFS, true, false);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_INVLD_PROVIDER)
                .setRscName(SHARED_RSC_NAME)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );

        assertThat(nodesMap.get(testNode2Name).getResource(new ResourceName(SHARED_RSC_NAME))).isNull();
    }

    /*
     * auto_manage_dual_primary (live migration) tests
     */

    @Test
    public void makeAvailableDualPrimaryWithoutDrbd() throws Exception
    {
        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_INVLD_LAYER_STACK)
                .setLayerStack("storage")
                .setAutoManageDualPrimary(true)
        );
    }

    @Test
    public void makeAvailableDualPrimaryNoSourcePlainAttach() throws Exception
    {
        // the resource is not in use anywhere, so there is no live migration to prepare and the
        // resource is simply made available: clients that cannot tell a live-migration attach from
        // a plain attach (e.g. Proxmox) always set the option
        Mockito.when(mockPeer.isOnline()).thenReturn(true);
        addStorPool();

        evaluateTest(
            new MakeAvailableCall(
                // StorPoolName property set on the new resource
                ApiConsts.CREATED,
                // Registered
                ApiConsts.CREATED,
                // Deployed
                ApiConsts.MODIFIED,
                // No volumes => WARN_NOT_FOUND response
                ApiConsts.WARN_NOT_FOUND,
                // updated resync-after entries
                ApiConsts.MASK_INFO,
                // not in use on another node, no dual-primary preparation needed
                ApiConsts.MASK_INFO
            )
                .setAutoManageDualPrimary(true)
        );

        assertThat(testSatelliteNode.getResource(testRscName)).isNotNull();
        assertThat(testRscDfn.getResourceCount()).isEqualTo(1);
        // nothing was armed for dual-primary
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
        assertThat(testRscDfn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isNull();
    }

    @Test
    public void makeAvailableDualPrimaryTargetAlreadyInUse() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall(
                // "Resource already deployed as requested"
                ApiConsts.MASK_SUCCESS,
                // already in use on the target node, no dual-primary preparation needed
                ApiConsts.MASK_INFO
            )
                .setAutoManageDualPrimary(true)
        );

        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimarySetsConnProps() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);

        // the workload runs on the first node, the resource is migrated to the second one
        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        ResourceConnection rscConn = getRscConn(testSatelliteNode, node2);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        // the effective protocol already was C, nothing to override
        assertThat(rscConn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS)).isNull();

        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNodeName.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_PROTOCOL_SET_ON)).isNull();

        // an identical second call is an idempotent re-apply
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
    }

    @Test
    public void makeAvailableDualPrimaryAcrossSharedStorPoolsSetsConnProps() throws Exception
    {
        // each node holds the only active copy in its own shared storage pool (one shared space per
        // site), so the migration between them is a regular DRBD dual-primary handoff
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, false);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        ResourceConnection rscConn = getRscConn(testSatelliteNode, node2);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNodeName.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryActivatesInactiveRscInOtherSharedStorPool() throws Exception
    {
        // the INACTIVE copy of the second node is the only copy in its shared storage pool: it is
        // reactivated and prepared as a regular DRBD peer of the migration source
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, true);

        setInUse(satelliteState, Boolean.TRUE);

        triggerResourceReady(testNode2Name);
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(node2.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        ResourceConnection rscConn = getRscConn(testSatelliteNode, node2);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNodeName.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryActivatesInactiveRscWithMigrationOptions() throws Exception
    {
        // a migration source that switches the protocol during the handshake with the activated target drops that
        // connection as StandAlone, so the target must never be activated without the migration options
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, true);
        Resource tgtRsc = node2.getResource(testRscName);
        AtomicInteger activeUpdatesWithoutOptions = new AtomicInteger();
        Mockito.when(mockSatellite2.apiCall(Mockito.anyString(), Mockito.any())).thenAnswer(
            ignored ->
            {
                if (tgtRsc.getStateFlags().isUnset(Resource.Flags.INACTIVE) &&
                    getTwoPrimaries(getRscConn(testSatelliteNode, node2)) == null)
                {
                    activeUpdatesWithoutOptions.incrementAndGet();
                }
                return Flux.empty();
            }
        );

        setInUse(satelliteState, Boolean.TRUE);

        triggerResourceReady(testNode2Name);
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(tgtRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(activeUpdatesWithoutOptions.get()).isZero();
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryReapplyKeepsPropsWhenActivationFails() throws Exception
    {
        // the target deactivated after an earlier make-available may already have been promoted
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, true);
        setInUse(satelliteState, Boolean.TRUE);
        assertThat(makeAvailable(testNode2Name, Flux.empty(), true))
            .noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        enterScope();
        node2.getResource(testRscName).getStateFlags().enableFlags(Resource.Flags.INACTIVE);
        commitAndCleanUp(true);
        Mockito.when(mockSatellite2.apiCall(Mockito.anyString(), any())).thenReturn(
            Flux.error(new ApiRcException(ApiCallRcImpl.simpleEntry(ApiConsts.FAIL_UNKNOWN_ERROR, "test")))
        );

        List<ApiCallRc> responses = makeAvailable(testNode2Name, Flux.empty(), true);

        assertThat(responses).anySatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isEqualTo("yes");
    }

    @Test
    public void makeAvailableDualPrimaryCreatesRscReusingInactiveSharedData() throws Exception
    {
        // the third node shares the storage pool of the second node, whose copy is INACTIVE: the new
        // copy reuses that shared data, is created active and prepared as a regular DRBD peer of the
        // migration source
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, true);
        Node node3 = createSiteNode3(SITE_B_SPACE_NAME);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = node3.getResource(testRscName);
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(node2.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        ResourceConnection rscConn = getRscConn(testSatelliteNode, node3);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNodeName.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryReplacesInactiveRscNextToActiveSource() throws Exception
    {
        // the INACTIVE copy of the second node shares the data the migration source has active, which DRBD
        // cannot use on two nodes at once: it is replaced by a DRBD diskless peer of the source
        Node node2 = createSiteRscs(SITE_A_SPACE_NAME, true);
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = node2.getResource(testRscName);
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isFalse();
        ResourceConnection rscConn = getRscConn(testSatelliteNode, node2);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimarySharedRefusedWhileActiveNodeOffline() throws Exception
    {
        // the node with the active copy is offline: a DRBD diskless peer could only connect to that node, and
        // replacing the INACTIVE copy would keep the second node from taking the shared data over later
        Node node2 = createSiteRscs(SITE_A_SPACE_NAME, true);
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        setSatelliteOnline(mockSatellite, false);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_NOT_CONNECTED)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );

        Resource node2Rsc = node2.getResource(testRscName);
        assertThat(node2Rsc).isNotNull();
        assertThat(node2Rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(node2Rsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isFalse();
    }

    @Test
    public void makeAvailableDualPrimaryCreatesDisklessNextToOpenActiveCopy() throws Exception
    {
        // nothing is Primary, but the first node has its device open, so its shared data cannot be taken over:
        // the third node becomes a DRBD diskless peer without a migration to prepare
        createSiteRscs(SITE_B_SPACE_NAME, false);
        Node node3 = createSiteNode3(SITE_A_SPACE_NAME);

        satelliteState.setOnResource(testRscName, SatelliteResourceState::setOpen, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = node3.getResource(testRscName);
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isFalse();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryCreatesDisklessNextToActiveSourceInSameSpace() throws Exception
    {
        // the third node shares the storage pool of the migration source, which has the shared data
        // active: the target becomes a DRBD diskless peer of the source
        createSiteRscs(SITE_B_SPACE_NAME, false);
        Node node3 = createSiteNode3(SITE_A_SPACE_NAME);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertDisklessMigrationTarget(node3);
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isFalse();
    }

    @Test
    public void makeAvailableDualPrimaryCreatesDisklessNextToIdleActiveCopy() throws Exception
    {
        // the third node shares the storage pool of the second node, which has the shared data active
        // without using it: the target becomes a DRBD diskless peer of the source on the first node
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, false);
        Node node3 = createSiteNode3(SITE_B_SPACE_NAME);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertDisklessMigrationTarget(node3);
        assertThat(node2.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void makeAvailableDualPrimaryNotInUseCreatesSharedRscLikePlainAttach() throws Exception
    {
        // nothing uses the resource, so there is no migration: the third node takes the shared data over
        // from the first node as with a plain make-available
        createSiteRscs(SITE_B_SPACE_NAME, false);
        Node node3 = createSiteNode3(SITE_A_SPACE_NAME);

        setInUse(satelliteState, Boolean.FALSE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        Resource newRsc = node3.getResource(testRscName);
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isFalse();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isTrue();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryNotInUseActivatesInactiveRscLikePlainAttach() throws Exception
    {
        // nothing uses the resource, so there is no migration: the INACTIVE copy of the second node takes
        // the shared data over from the first node as with a plain make-available
        Node node2 = createSiteRscs(SITE_A_SPACE_NAME, true);

        setInUse(satelliteState, Boolean.FALSE);

        triggerResourceReady(testNode2Name);
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(node2.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(testSatelliteNode.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE))
            .isTrue();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryDiskfulNextToActiveSourceInSameSpaceRefused() throws Exception
    {
        // a diskful target could only reuse the shared data the source has active, which DRBD cannot do
        createSiteRscs(SITE_B_SPACE_NAME, false);
        Node node3 = createSiteNode3(SITE_A_SPACE_NAME);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_INVLD_LAYER_STACK)
                .setNodeName(testNode3Name.displayValue)
                .setDiskful(true)
                .setAutoManageDualPrimary(true)
        );

        assertThat(node3.getResource(testRscName)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryEnforcesProtocolC() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);

        enterScope();
        testRscDfn.getProps().setProp(PROP_KEY_PROTOCOL, "A", ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        commitAndCleanUp(true);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        ResourceConnection rscConn = getRscConn(testSatelliteNode, node2);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("C");
        // the user-set protocol of the rsc-dfn must not be touched
        assertThat(testRscDfn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("A");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS))
            .isEqualTo(
                testNodeName.displayValue + "/" + testNode2Name.displayValue + ":" +
                    InternalApiConsts.LIVE_MIGRATE_PROTOCOL_UNSET
            );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_PROTOCOL_SET_ON)).isNull();
    }

    @Test
    public void makeAvailableDualPrimarySavesConnProtocolOnReapply() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);

        // set protocol A on the connection, like drbd-proxy enable does
        enterScope();
        ResourceConnection protocolAConn = resourceConnectionFactory.create(
            testSatelliteNode.getResource(testRscName),
            node2.getResource(testRscName),
            null
        );
        protocolAConn.getProps().setProp(PROP_KEY_PROTOCOL, "A", ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        commitAndCleanUp(true);

        setInUse(satelliteState, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        String expectedMarker = testNodeName.displayValue + "/" + testNode2Name.displayValue + ":A";
        assertThat(protocolAConn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("C");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isEqualTo(expectedMarker);

        // a re-apply finds the protocol already overridden to C, but the recorded entry with the
        // original protocol A must survive so unmake-available can still restore it
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isEqualTo(expectedMarker);
    }

    @Test
    public void makeAvailableDualPrimaryBothDisklessUsesDiskfulConns() throws Exception
    {
        // between two diskless resources no DRBD connection section is generated, so the props go on
        // each migrating node's connections to the diskful peers, never on the rsc-dfn (which would
        // reach connections between non-migrating nodes, e.g. DRBD Proxy with protocol A)
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createDisklessRscOnNode(node2);
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createDisklessRscOnNode(node3);

        // protocol A on the rsc-dfn and, like drbd-proxy enable does, explicitly on the source's
        // connection to the diskful node
        enterScope();
        testRscDfn.getProps().setProp(PROP_KEY_PROTOCOL, "A", ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        ResourceConnection srcConn = resourceConnectionFactory.create(
            node2.getResource(testRscName),
            testSatelliteNode.getResource(testRscName),
            null
        );
        srcConn.getProps().setProp(PROP_KEY_PROTOCOL, "A", ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        commitAndCleanUp(true);

        setInUse(satelliteState2, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(srcConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(srcConn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("C");
        ResourceConnection tgtConn = getRscConn(node3, testSatelliteNode);
        assertThat(tgtConn).isNotNull();
        assertThat(tgtConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(tgtConn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("C");
        // the rsc-dfn and its user-set protocol must not be touched
        assertThat(testRscDfn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isNull();
        assertThat(testRscDfn.getProps().getProp(PROP_KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("A");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS))
            .isEqualTo(
                testNode2Name.displayValue + "/" + testNodeName.displayValue + ":A " +
                    testNode3Name.displayValue + "/" + testNodeName.displayValue + ":" +
                    InternalApiConsts.LIVE_MIGRATE_PROTOCOL_UNSET
            );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNode2Name.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryReapplyKeepsConnsOfFormerDiskfulPeer() throws Exception
    {
        // diskful nodes 1 and 4, the migration runs from diskless node 2 to diskless node 3
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createDisklessRscOnNode(node2);
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createDisklessRscOnNode(node3);
        Node node4 = createNode(testNode4Name, mockSatellite4);
        createStorPool(node4, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(testNode4Name, 0L, testStorPoolName);

        enterScope();
        testRscDfn.getProps().setProp(PROP_KEY_PROTOCOL, "A", ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        commitAndCleanUp(true);

        setInUse(satelliteState2, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        String node1Str = testNodeName.displayValue;
        String node4Str = testNode4Name.displayValue;
        String unset = ":" + InternalApiConsts.LIVE_MIGRATE_PROTOCOL_UNSET;
        String expectedMarker = testNode2Name.displayValue + "/" + node1Str + unset + " " +
            testNode3Name.displayValue + "/" + node1Str + unset + " " +
            testNode2Name.displayValue + "/" + node4Str + unset + " " +
            testNode3Name.displayValue + "/" + node4Str + unset;
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isEqualTo(expectedMarker);

        // node 4 loses its disk during the migration window: a re-apply must keep its recorded
        // connections, their props still need the revert by unmake-available
        enterScope();
        node4.getResource(testRscName).getStateFlags().enableFlags(Resource.Flags.DRBD_DISKLESS);
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode3Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isEqualTo(expectedMarker);
        ResourceConnection node4Conn = getRscConn(node3, node4);
        assertThat(node4Conn).isNotNull();
        assertThat(node4Conn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
    }

    @Test
    public void makeAvailableDualPrimaryBothDisklessWithoutDiskfulPeer() throws Exception
    {
        // with no diskful peer there is no connection to carry the props and nothing to prepare, so no
        // props and no markers may be written at all
        createStorPool(testSatelliteNode, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNodeName, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);

        setInUse(satelliteState, Boolean.TRUE);

        // nothing is prepared, so there is no connection to wait for
        List<ApiCallRc> responses = makeAvailable(testNode2Name, Flux.never(), true);

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        Mockito.verify(eventWaiter, Mockito.never()).waitForStream(any(), any());
        assertThat(testRscDfn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryConflictingMigration() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);
        setInUse(satelliteState, Boolean.TRUE);

        // another migration (different target) is already prepared
        enterScope();
        testRscDfn.getProps().setProp(
            InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE,
            testNodeName.displayValue,
            InternalApiConsts.NAMESPC_LIVE_MIGRATE
        );
        testRscDfn.getProps().setProp(
            InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE,
            "SomeOtherTarget",
            InternalApiConsts.NAMESPC_LIVE_MIGRATE
        );
        commitAndCleanUp(true);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_EXISTS_LIVE_MIGRATE)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );
    }

    @Test
    public void makeAvailableDualPrimaryConflictingMigrationPreparedWhileCreatingTarget() throws Exception
    {
        // a concurrent call for another target prepares its migration after this call found the source
        addStorPool();
        createResourceOnNode();
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createStorPool(node3, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        setInUse(satelliteState, Boolean.TRUE);
        Mockito.doReturn(
            Mono.defer(
                () ->
                {
                    try
                    {
                        enterScope();
                        testRscDfn.getProps().setProp(
                            InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE,
                            testNodeName.displayValue,
                            InternalApiConsts.NAMESPC_LIVE_MIGRATE
                        );
                        testRscDfn.getProps().setProp(
                            InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE,
                            testNode2Name.displayValue,
                            InternalApiConsts.NAMESPC_LIVE_MIGRATE
                        );
                        commitAndCleanUp(true);
                    }
                    catch (Exception exc)
                    {
                        throw new RuntimeException(exc);
                    }
                    return Mono.just(Collections.emptyMap());
                }
            )
        ).when(freeCapacityFetcher).fetchThinFreeCapacities(any());

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedExcept(null))).concatWith(Flux.never()),
            true
        );

        assertThat(responses).anySatisfy(
            rc -> assertThat(rc).anySatisfy(
                entry -> assertThat(entry.getReturnCode())
                    .isEqualTo(ApiConsts.FAIL_EXISTS_LIVE_MIGRATE | ApiConsts.MASK_RSC | ApiConsts.MASK_CRT)
            )
        );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node3))).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryMultipleInUse() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);

        // without live-migrate markers an in-use on two nodes leaves the migration source undecidable
        setInUse(satelliteState, Boolean.TRUE);
        setInUse(satelliteState2, Boolean.TRUE);

        evaluateTest(
            new MakeAvailableCall(ApiConsts.FAIL_EXISTS_LIVE_MIGRATE)
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true)
        );
    }

    @Test
    public void makeAvailableDualPrimaryIgnoresPeerBeingDeleted() throws Exception
    {
        // a diskful peer that is being deleted never connects again, so expecting it would fail a target that is
        // connected to all its remaining peers
        Node node2 = createLiveMigrationTargetWithDiskfulPeer();
        enterScope();
        node2.getResource(testRscName).getStateFlags().enableFlags(Resource.Flags.DELETE);
        commitAndCleanUp(true);
        setPeersConnected(satelliteState, peersConnectedExcept(null));

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedExcept(node2))).concatWith(Flux.never()),
            true
        );

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
    }

    @Test
    public void makeAvailableDualPrimaryIgnoresPeerNotConnectedToSource() throws Exception
    {
        // the source already runs without the second copy, so the migration cannot change anything for it
        Node node2 = createLiveMigrationTargetWithDiskfulPeer();
        setPeersConnected(satelliteState, peersConnectedExcept(node2));

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedExcept(node2))).concatWith(Flux.never()),
            true
        );

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryWaitsForPeerConnectedToSource() throws Exception
    {
        // the source demoting would outdate the second copy while the target cannot reach it
        Node node2 = createLiveMigrationTargetWithDiskfulPeer();
        setPeersConnected(satelliteState, peersConnectedExcept(null));

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedExcept(node2))).concatWith(Flux.never()),
            true
        );

        assertNotConnected(responses);
    }

    @Test
    public void makeAvailableDualPrimaryWaitsForPeerWithOfflineSatellite() throws Exception
    {
        // the source and the target report their own connections to a peer, whether its satellite is online or not
        Node node2 = createLiveMigrationTargetWithDiskfulPeer();
        setPeersConnected(satelliteState, peersConnectedExcept(null));
        Map<VolumeNumber, Map<Integer, Boolean>> tgtPeersConnected = peersConnectedExcept(node2);
        setSatelliteOnline(mockSatellite2, false);

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(tgtPeersConnected)).concatWith(Flux.never()),
            true
        );

        assertNotConnected(responses);
    }

    @Test
    public void makeAvailableDualPrimaryExistingTargetConnectsToPeerWithOfflineSatellite() throws Exception
    {
        // the offline peer may have configured the existing target before its satellite went offline
        createLiveMigrationTargetWithDiskfulPeer();
        setPeersConnected(satelliteState, peersConnectedExcept(null));
        Map<VolumeNumber, Map<Integer, Boolean>> tgtPeersConnected = peersConnectedExcept(null);
        setSatelliteOnline(mockSatellite2, false);

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(tgtPeersConnected)).concatWith(Flux.never()),
            true
        );

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
    }

    @Test
    public void makeAvailableDualPrimaryWaitsForDisklessMigrationSource() throws Exception
    {
        // DRBD refuses to promote the target while it is not connected to the migration source, diskless or not
        createLiveMigrationFromDisklessNode(true);

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedWithSource(false))).concatWith(Flux.never()),
            true
        );

        assertNotConnected(responses);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryConnectedToDisklessMigrationSource() throws Exception
    {
        createLiveMigrationFromDisklessNode(true);

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedWithSource(true))).concatWith(Flux.never()),
            true
        );

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryNewTargetConnectsBeforeMigrationOptions() throws Exception
    {
        // a migration source that switches the protocol during the handshake with the new target drops that connection
        // as StandAlone, and the wait of the resource creation skips the migration source when the resource is diskless
        // there
        createLiveMigrationFromDisklessNode(false);
        AtomicInteger updatesWithOptions = new AtomicInteger();
        Mockito.when(mockSatellite.apiCall(Mockito.anyString(), Mockito.any())).thenAnswer(
            ignored ->
            {
                if (getTwoPrimaries(getRscConn(testSatelliteNode, nodesMap.get(testNode3Name))) != null)
                {
                    updatesWithOptions.incrementAndGet();
                }
                return Flux.empty();
            }
        );

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedWithSource(false))).concatWith(Flux.never()),
            true,
            true
        );

        assertNotConnected(responses);
        assertThat(updatesWithOptions.get()).isZero();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryNewTargetConnectedToDisklessMigrationSource() throws Exception
    {
        createLiveMigrationFromDisklessNode(false);

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedWithSource(true))).concatWith(Flux.never()),
            true,
            true
        );

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        Node node3 = nodesMap.get(testNode3Name);
        assertThat(node3.getResource(testRscName).isDrbdDiskless()).isFalse();
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node3))).isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    @Test
    public void makeAvailableDualPrimaryNewTargetRefusedWhilePeerSatelliteOffline() throws Exception
    {
        // the offline peer cannot configure a new target, so waiting for the connection could never succeed
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(testNode2Name, 0L, testStorPoolName);
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createStorPool(node3, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        setInUse(satelliteState, Boolean.TRUE);
        setPeersConnected(satelliteState, peersConnectedExcept(null));
        setSatelliteOnline(mockSatellite2, false);

        List<ApiCallRc> responses = makeAvailable(testNode3Name, Flux.never(), true);

        assertNotConnected(responses);
        assertThat(responses).anySatisfy(
            rc -> assertThat(rc).anySatisfy(
                entry -> assertThat(entry.getCorrection()).contains(testNode2Name.displayValue)
            )
        );
        Mockito.verify(eventWaiter, Mockito.never()).waitForStream(any(), any());
        assertThat(node3.getResource(testRscName)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryWaitsForAllPeersIfSourceConnectionsUnknown() throws Exception
    {
        Node node2 = createLiveMigrationTargetWithDiskfulPeer();

        List<ApiCallRc> responses = makeAvailable(
            testNode3Name,
            Flux.just(readyState(peersConnectedExcept(node2))).concatWith(Flux.never()),
            true
        );

        assertNotConnected(responses);
    }

    @Test
    public void makeAvailableDualPrimaryFailedActivationPreparesNothing() throws Exception
    {
        // a target that could not be made available must not leave two Primaries allowed
        Node node2 = createSiteRscs(SITE_B_SPACE_NAME, true);
        setInUse(satelliteState, Boolean.TRUE);
        Mockito.when(mockSatellite2.apiCall(Mockito.anyString(), any())).thenReturn(
            Flux.error(new ApiRcException(ApiCallRcImpl.simpleEntry(ApiConsts.FAIL_UNKNOWN_ERROR, "test")))
        );

        List<ApiCallRc> responses = makeAvailable(testNode2Name, Flux.empty(), true);

        assertThat(responses).anySatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryKeepsPropsOfOtherMigrationWhenNotConnected() throws Exception
    {
        // while this call waits, its preparation is reverted and a migration to another node prepared
        Node node2 = createLiveMigrationTarget();
        Flux<ResourceState> otherMigrationPrepared = Flux.defer(
            () ->
            {
                try
                {
                    enterScope();
                    testRscDfn.getProps().setProp(
                        InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE,
                        testNode3Name.displayValue,
                        InternalApiConsts.NAMESPC_LIVE_MIGRATE
                    );
                    commitAndCleanUp(true);
                }
                catch (Exception exc)
                {
                    throw new RuntimeException(exc);
                }
                return Flux.never();
            }
        );

        List<ApiCallRc> responses = makeAvailable(
            testNode2Name,
            Flux.just(NOT_CONNECTED_STATE).concatWith(otherMigrationPrepared),
            true
        );

        assertNotConnected(responses);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isEqualTo("yes");
    }

    @Test
    public void makeAvailableDualPrimaryFailsWhenNotConnected() throws Exception
    {
        Node node2 = createLiveMigrationTarget();

        List<ApiCallRc> responses = makeAvailableNeverConnected(true);

        assertNotConnected(responses);
        // a failed call must not leave two Primaries allowed
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_CONNS)).isNull();
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryReapplyKeepsPropsWhenNotConnected() throws Exception
    {
        // the target of an already prepared migration may be Primary, so a failed re-apply must not revert
        Node node2 = createLiveMigrationTarget();
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );

        List<ApiCallRc> responses = makeAvailableNeverConnected(true);

        assertNotConnected(responses);
        assertThat(responses).anySatisfy(
            rc -> assertThat(rc).anySatisfy(
                entry -> assertThat(entry.getCorrection()).contains(
                    "unmake-available " + testNode2Name.displayValue + " " + testRscName.displayValue
                )
            )
        );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
        assertThat(getTwoPrimaries(getRscConn(testSatelliteNode, node2))).isEqualTo("yes");
    }

    @Test
    public void makeAvailableDualPrimaryFailsWhenSatelliteDisconnects() throws Exception
    {
        createLiveMigrationTarget();

        List<ApiCallRc> responses = makeAvailable(
            testNode2Name,
            Flux.just(NOT_CONNECTED_STATE).concatWith(Flux.error(new PeerNotConnectedException())),
            true
        );

        assertNotConnected(responses);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDualPrimaryFailsWhenStateStreamCloses() throws Exception
    {
        createLiveMigrationTarget();

        List<ApiCallRc> responses = makeAvailable(
            testNode2Name,
            Flux.just(NOT_CONNECTED_STATE).concatWith(Flux.error(new EventStreamClosedException())),
            true
        );

        assertNotConnected(responses);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE)).isNull();
    }

    @Test
    public void makeAvailableDoesNotWaitForConnections() throws Exception
    {
        // a plain attach keeps working while a diskful peer's connection is down, for example while the link
        // between two sites is down
        createLiveMigrationTarget();

        List<ApiCallRc> responses = makeAvailableNeverConnected(false);

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
    }

    @Test
    public void makeAvailableDualPrimaryNoSourceDoesNotWaitForConnections() throws Exception
    {
        // clients like Proxmox set auto_manage_dual_primary on every attach, also when no migration is prepared
        createLiveMigrationTarget();
        setInUse(satelliteState, Boolean.FALSE);

        List<ApiCallRc> responses = makeAvailableNeverConnected(true);

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
    }

    @Test
    public void makeAvailableDualPrimaryStaleMarkerDoesNotWaitForConnections() throws Exception
    {
        // the source of a prepared migration stopped using the resource without unmake-available, which leaves
        // the markers behind while there is no migration to wait for
        createLiveMigrationTarget();
        evaluateTest(
            new MakeAvailableCall()
                .setNodeName(testNode2Name.displayValue)
                .setAutoManageDualPrimary(true),
            false
        );
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode2Name.displayValue);
        setInUse(satelliteState, Boolean.FALSE);

        List<ApiCallRc> responses = makeAvailableNeverConnected(true);

        assertThat(responses).isNotEmpty().noneSatisfy(rc -> assertThat(rc.hasErrors()).isTrue());
    }

    /*
     * helpers
     */

    /**
     * Creates a diskful resource in use on the first node and a diskless one on the second node, the target of
     * the live migrations in the callers.
     *
     * @return the second node
     */
    private Node createLiveMigrationTarget() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(testNode2Name, Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);
        setInUse(satelliteState, Boolean.TRUE);
        return node2;
    }

    /**
     * Creates a diskful resource in use on the first node, a diskful one on the second node and a diskless one
     * on the third node, the target of the live migrations in the callers.
     *
     * @return the second node
     */
    private Node createLiveMigrationTargetWithDiskfulPeer() throws Exception
    {
        addStorPool();
        createResourceOnNode();
        Node node2 = createSecondNode();
        createStorPool(node2, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(testNode2Name, 0L, testStorPoolName);
        createDisklessRscOnNode(createNode(testNode3Name, mockSatellite3));
        setInUse(satelliteState, Boolean.TRUE);
        return node2;
    }

    /**
     * A DRBD diskless resource on the first node, the migration source, a diskful peer on the second node, which the
     * first node is connected to, and a storage pool on the third node, with a diskful target there if it already
     * exists
     */
    private void createLiveMigrationFromDisklessNode(boolean tgtExistsRef) throws Exception
    {
        Node node2 = createSecondNode();
        createStorPool(node2, testStorPoolName, DeviceProviderKind.LVM);
        createRscOnNode(testNode2Name, 0L, testStorPoolName);
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createStorPool(node3, testStorPoolName, DeviceProviderKind.LVM);
        if (tgtExistsRef)
        {
            createRscOnNode(testNode3Name, 0L, testStorPoolName);
        }
        createDisklessRscOnNode(testSatelliteNode);
        setInUse(satelliteState, Boolean.TRUE);
        setPeersConnected(satelliteState, peersConnectedExcept(null));
    }

    /**
     * @return the connection states a resource reports for its only volume: connected to every diskful resource,
     *     and to the resource on the first node as given
     */
    private Map<VolumeNumber, Map<Integer, Boolean>> peersConnectedWithSource(boolean srcConnected) throws Exception
    {
        Map<Integer, Boolean> peersConnected = new TreeMap<>(peersConnectedExcept(null).get(new VolumeNumber(0)));
        enterScope();
        DrbdRscData<Resource> srcDrbdData = (DrbdRscData<Resource>) LayerRscUtils.getRscDataByLayer(
            testSatelliteNode.getResource(testRscName).getLayerData(),
            DeviceLayerKind.DRBD
        ).iterator().next();
        peersConnected.put(srcDrbdData.getNodeId().value, srcConnected);
        commitAndCleanUp(true);
        return Collections.singletonMap(new VolumeNumber(0), peersConnected);
    }

    /**
     * @return the connection states a resource reports for its only volume: connected to every diskful resource
     *     except the one on the given node
     */
    private Map<VolumeNumber, Map<Integer, Boolean>> peersConnectedExcept(@Nullable Node notConnectedNode)
        throws Exception
    {
        Map<Integer, Boolean> peersConnected = new TreeMap<>();
        enterScope();
        CtrlRscCrtApiHelper.getOnlineNodeIds(testRscDfn)
            .forEach((rsc, nodeId) -> peersConnected.put(nodeId, !rsc.getNode().equals(notConnectedNode)));
        commitAndCleanUp(true);
        return Collections.singletonMap(new VolumeNumber(0), peersConnected);
    }

    private void setPeersConnected(
        SatelliteState stltStateRef,
        Map<VolumeNumber, Map<Integer, Boolean>> peersConnected
    )
    {
        stltStateRef.setOnResource(testRscName, SatelliteResourceState::setPeersConnected, peersConnected);
    }

    private static ResourceState readyState(Map<VolumeNumber, Map<Integer, Boolean>> peersConnected)
    {
        return new ResourceState(true, peersConnected, false, false, null, null);
    }

    private static void assertNotConnected(List<ApiCallRc> responses)
    {
        assertThat(responses).anySatisfy(
            rc -> assertThat(rc).anySatisfy(
                entry -> assertThat(entry.getReturnCode())
                    .isEqualTo(ApiConsts.FAIL_NOT_CONNECTED | ApiConsts.MASK_RSC | ApiConsts.MASK_CRT)
            )
        );
    }

    private static @Nullable String getTwoPrimaries(@Nullable ResourceConnection rscConn) throws Exception
    {
        return rscConn == null ?
            null :
            rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
    }

    /**
     * Makes the resource available on the second node while its state never becomes ready, and lets the virtual
     * time pass every timeout of the call.
     */
    private List<ApiCallRc> makeAvailableNeverConnected(boolean autoManageDualPrimary)
    {
        return makeAvailable(
            testNode2Name,
            Flux.just(NOT_CONNECTED_STATE).concatWith(Flux.never()),
            autoManageDualPrimary
        );
    }

    /**
     * Makes the resource available on the given node, whose satellite reports the given resource states, and lets
     * the virtual time pass every timeout of the call.
     */
    private List<ApiCallRc> makeAvailable(
        NodeName nodeName,
        Flux<ResourceState> rscStates,
        boolean autoManageDualPrimary
    )
    {
        return makeAvailable(nodeName, rscStates, false, autoManageDualPrimary);
    }

    private List<ApiCallRc> makeAvailable(
        NodeName nodeName,
        Flux<ResourceState> rscStates,
        boolean diskful,
        boolean autoManageDualPrimary
    )
    {
        Mockito.doReturn(rscStates).when(eventWaiter).waitForStream(any(), any());

        List<ApiCallRc> responses = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean();
        VirtualTimeScheduler scheduler = VirtualTimeScheduler.getOrSet();
        try
        {
            rscMakeAvailableApiCallHandlerProvider.get().makeResourceAvailable(
                nodeName.displayValue,
                testRscName.displayValue,
                new ArrayList<>(),
                diskful,
                null,
                false,
                Collections.emptyList(),
                autoManageDualPrimary
            )
                .contextWrite(contextWrite())
                .subscribe(responses::add, errors::add, () -> completed.set(true));
            scheduler.advanceTimeBy(Duration.ofMinutes(5));
        }
        finally
        {
            VirtualTimeScheduler.reset();
        }
        assertThat(errors).isEmpty();
        assertThat(completed).isTrue();
        return responses;
    }

    /**
     * Creates a second node, a shared storage pool on both nodes, a STORAGE-only rscDfn
     * {@link #SHARED_RSC_NAME} with one volume definition and a single diskful resource on the first
     * node, flagged INACTIVE.
     */
    private Resource createInactiveSharedStorPoolRsc() throws Exception
    {
        return createSharedStorPoolRsc(DeviceProviderKind.LVM, false, true);
    }

    /**
     * Creates a second node, a shared storage pool of the given kind on both nodes, a STORAGE-only
     * rscDfn {@link #SHARED_RSC_NAME} with one volume definition and a single diskful resource on the
     * first node.
     */
    private Resource createSharedStorPoolRsc(
        DeviceProviderKind kind,
        boolean externalLocking,
        boolean inactive
    )
        throws Exception
    {
        StorPoolName sharedSpName = new StorPoolName(SHARED_SP_NAME);
        SharedStorPoolName sharedSpaceName = new SharedStorPoolName(SHARED_SPACE_NAME);

        Node node2 = createSecondNode();
        createStorPool(testSatelliteNode, sharedSpName, kind, sharedSpaceName, externalLocking);
        createStorPool(node2, sharedSpName, kind, sharedSpaceName, externalLocking);

        enterScope();
        ResourceDefinition sharedRscDfn = resourceDefinitionTestFactory.builder(SHARED_RSC_NAME)
            .setLayerStack(new ArrayList<>(Collections.singletonList(DeviceLayerKind.STORAGE)))
            .build();
        rscDfnMap.put(sharedRscDfn.getName(), sharedRscDfn);
        volumeDefinitionTestFactory.builder(SHARED_RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();
        commitAndCleanUp(true);

        return createSharedStorPoolRscOnNode(testNodeName, inactive);
    }

    /**
     * Creates the {@link #SHARED_RSC_NAME} resource on the given node, optionally flagging it
     * INACTIVE. The rsc-dfn and the shared storage pools have to exist already (see
     * {@link #createSharedStorPoolRsc(DeviceProviderKind, boolean, boolean)}).
     */
    private Resource createSharedStorPoolRscOnNode(NodeName nodeName, boolean inactive) throws Exception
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
        commitAndCleanUp(true);

        Resource rsc = nodesMap.get(nodeName).getResource(new ResourceName(SHARED_RSC_NAME));
        if (inactive)
        {
            enterScope();
            rsc.getStateFlags().enableFlags(Resource.Flags.INACTIVE);
            commitAndCleanUp(true);
        }

        return rsc;
    }

    /**
     * Creates a snapshot definition with a single snapshot (including its snapshot volume, so the
     * snapshot records the storage pools its data lives on) on the given resource's node.
     */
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
        commitAndCleanUp(true);

        return snapDfn;
    }

    /**
     * Creates a volume definition for the DRBD rsc-dfn {@link #testRscDfn} and a second node. Each of the
     * two nodes gets the storage pool {@link #SITE_SP_NAME} and a diskful resource in it. The pool of the
     * first node is in the shared space {@link #SITE_A_SPACE_NAME}, the pool of the second node in the
     * given one, and the resource of the second node is optionally flagged INACTIVE.
     */
    private Node createSiteRscs(String node2SharedSpaceRef, boolean node2InactiveRef) throws Exception
    {
        enterScope();
        volumeDefinitionFactory.create(testRscDfn, new VolumeNumber(0), 1000, 100 * 1024L, null);
        commitAndCleanUp(true);
        StorPoolName sitePoolName = new StorPoolName(SITE_SP_NAME);
        createStorPool(
            testSatelliteNode,
            sitePoolName,
            DeviceProviderKind.LVM,
            new SharedStorPoolName(SITE_A_SPACE_NAME)
        );
        createRscOnNode(testNodeName, 0L, sitePoolName);
        Node node2 = createSecondNode();
        createStorPool(node2, sitePoolName, DeviceProviderKind.LVM, new SharedStorPoolName(node2SharedSpaceRef));
        createRscOnNode(testNode2Name, 0L, sitePoolName);

        if (node2InactiveRef)
        {
            enterScope();
            node2.getResource(testRscName).getStateFlags().enableFlags(Resource.Flags.INACTIVE);
            commitAndCleanUp(true);
        }
        return node2;
    }

    /**
     * Creates a third node without a resource, with the storage pool {@link #SITE_SP_NAME} in the given
     * shared space and a diskless storage pool.
     */
    private Node createSiteNode3(String sharedSpaceRef) throws Exception
    {
        Node node3 = createNode(testNode3Name, mockSatellite3);
        createStorPool(
            node3,
            new StorPoolName(SITE_SP_NAME),
            DeviceProviderKind.LVM,
            new SharedStorPoolName(sharedSpaceRef)
        );
        createStorPool(node3, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        return node3;
    }

    private void assertDisklessMigrationTarget(Node node3) throws Exception
    {
        Resource newRsc = node3.getResource(testRscName);
        assertThat(newRsc).isNotNull();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
        assertThat(newRsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        ResourceConnection rscConn = getRscConn(testSatelliteNode, node3);
        assertThat(rscConn).isNotNull();
        assertThat(rscConn.getProps().getProp(PROP_KEY_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS))
            .isEqualTo("yes");
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE))
            .isEqualTo(testNodeName.displayValue);
        assertThat(getLiveMigrateMarker(InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE))
            .isEqualTo(testNode3Name.displayValue);
    }

    private void addStorPool() throws Exception
    {
        createStorPool(testSatelliteNode, testStorPoolName, DeviceProviderKind.LVM);
    }

    private StorPool createStorPool(Node node, StorPoolName storPoolName, DeviceProviderKind kind) throws Exception
    {
        return createStorPool(node, storPoolName, kind, new SharedStorPoolName(node.getName(), storPoolName), false);
    }

    private StorPool createStorPool(
        Node node,
        StorPoolName storPoolName,
        DeviceProviderKind kind,
        SharedStorPoolName sharedStorPoolName
    )
        throws Exception
    {
        return createStorPool(node, storPoolName, kind, sharedStorPoolName, false);
    }

    private StorPool createStorPool(
        Node node,
        StorPoolName storPoolName,
        DeviceProviderKind kind,
        SharedStorPoolName sharedStorPoolName,
        boolean externalLocking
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
        FreeSpaceMgr fsm = freeSpaceMgrFactory.getInstance(sharedStorPoolName);
        StorPool storPool = storPoolFactory.create(
            node,
            storPoolDfn,
            kind,
            fsm,
            externalLocking
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        commitAndCleanUp(true);

        return storPool;
    }

    private void createResourceOnNode() throws Exception
    {
        createRscOnNode(testNodeName, 0L, testStorPoolName);
    }

    private void createRscOnNode(NodeName nodeName, long flags, StorPoolName storPoolName) throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolName.displayValue);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeName.displayValue,
            testRscName.displayValue,
            flags,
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

        commitAndCleanUp(true);
    }

    private Node createSecondNode() throws Exception
    {
        return createNode(testNode2Name, mockSatellite2);
    }

    private Node createNode(NodeName nodeName, Peer peer) throws Exception
    {
        enterScope();

        Node node = nodeFactory.create(
            nodeName,
            Node.Type.SATELLITE,
            null
        );
        node.setPeer(peer);
        nodesMap.put(nodeName, node);

        commitAndCleanUp(true);

        return node;
    }

    private void createDisklessRscOnNode(Node node) throws Exception
    {
        createStorPool(node, testDisklessStorPoolName, DeviceProviderKind.DISKLESS);
        createRscOnNode(node.getName(), Resource.Flags.DRBD_DISKLESS.flagValue, testDisklessStorPoolName);
    }

    private void setInUse(SatelliteState stltStateRef, @Nullable Boolean inUse)
    {
        stltStateRef.setOnResource(testRscName, SatelliteResourceState::setInUse, inUse);
    }

    private @Nullable String getSharedTargetMarker() throws Exception
    {
        return rscDfnMap.get(new ResourceName(SHARED_RSC_NAME)).getProps().getProp(
            InternalApiConsts.KEY_LIVE_MIGRATE_SHARED_TARGET_NODE,
            InternalApiConsts.NAMESPC_LIVE_MIGRATE
        );
    }

    /**
     * Reports the resource on the given node as connected to all peers. The event stream replays its last value,
     * so the ready wait after an activation completes right away instead of running into its timeout.
     */
    private void triggerResourceReady(NodeName nodeName) throws Exception
    {
        Map<Integer, Boolean> allPeersConnected = new TreeMap<>();
        for (int nodeId = 0; nodeId < 8; nodeId++)
        {
            allPeersConnected.put(nodeId, true);
        }
        resourceStateEvent.get().triggerEvent(
            ObjectIdentifier.resource(nodeName, testRscName),
            new ResourceState(
                true,
                Collections.singletonMap(new VolumeNumber(0), allPeersConnected),
                false,
                true,
                null,
                null
            )
        );
    }

    private @Nullable String getLiveMigrateMarker(String key) throws Exception
    {
        return testRscDfn.getProps().getProp(key, InternalApiConsts.NAMESPC_LIVE_MIGRATE);
    }

    private @Nullable ResourceConnection getRscConn(Node nodeA, Node nodeB)
    {
        Resource rscA = nodeA.getResource(testRscName);
        Resource rscB = nodeB.getResource(testRscName);
        ResourceConnection rscConn = null;
        if (rscA != null && rscB != null)
        {
            rscConn = rscA.getAbsResourceConnection(rscB);
        }
        return rscConn;
    }

    private class MakeAvailableCall extends AbsApiCallTester
    {
        private String nodeName;
        private String rscName;
        private List<String> layerStack;
        private boolean diskful;
        private boolean autoManageDualPrimary;

        MakeAvailableCall(long... expectedRcs)
        {
            super(
                ApiConsts.MASK_RSC,
                ApiConsts.MASK_CRT,
                expectedRcs
            );
            nodeName = testNodeName.displayValue;
            rscName = testRscName.displayValue;
            layerStack = new ArrayList<>();
            diskful = false;
            autoManageDualPrimary = false;
        }

        MakeAvailableCall setNodeName(String nodeNameRef)
        {
            nodeName = nodeNameRef;
            return this;
        }

        MakeAvailableCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }

        MakeAvailableCall setLayerStack(String... layers)
        {
            layerStack = Arrays.asList(layers);
            return this;
        }

        MakeAvailableCall setDiskful(boolean diskfulRef)
        {
            diskful = diskfulRef;
            return this;
        }

        MakeAvailableCall setAutoManageDualPrimary(boolean autoManageDualPrimaryRef)
        {
            autoManageDualPrimary = autoManageDualPrimaryRef;
            return this;
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
            rscMakeAvailableApiCallHandlerProvider.get().makeResourceAvailable(
                nodeName,
                rscName,
                layerStack,
                diskful,
                null,
                false,
                Collections.emptyList(),
                autoManageDualPrimary
            )
                .contextWrite(contextWrite())
                .toStream()
                .forEach(apiCallRc::addEntries);
            return apiCallRc;
        }
    }
}
