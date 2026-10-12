package com.linbit.linstor.api;

import com.linbit.linstor.api.utils.AbsApiCallTester;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscActivateApiCallHandler;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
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
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.event.common.ResourceStateEvent;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscDfnData;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;
import jakarta.inject.Provider;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import reactor.core.publisher.Flux;
import reactor.test.scheduler.VirtualTimeScheduler;

import static org.assertj.core.api.Assertions.assertThat;

@SuppressWarnings("checkstyle:magicnumber")
public class RscActivateApiTest extends ApiTestBase
{
    private static final String TEST_NODE_A = "TestNodeA";
    private static final String TEST_NODE_B = "TestNodeB";
    private static final String TEST_NODE_C = "TestNodeC";
    private static final String TEST_NODE_D = "TestNodeD";
    private static final String TEST_NODE_E = "TestNodeE";
    private static final String TEST_RSC_NAME = "TestRsc";
    private static final String TEST_SP_NAME = "TestStorPool";
    private static final String TEST_SHARED_SP_NAME = "TestSharedStorPool";

    @Inject
    private Provider<CtrlRscActivateApiCallHandler> rscActivateApiCallHandlerProvider;
    @Inject
    private ResourceStateEvent resourceStateEvent;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer mockSatelliteA;

    @Mock
    protected Peer mockSatelliteB;

    @Mock
    protected Peer mockSatelliteC;

    @Mock
    protected Peer mockSatelliteD;

    @Mock
    protected Peer mockSatelliteE;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final NodeName testNodeAName;
    private final NodeName testNodeBName;
    private final ResourceName testRscName;
    private final StorPoolName testStorPoolName;
    private final StorPoolName testSharedStorPoolName;

    private Node testNodeA;
    private Node testNodeB;
    private SatelliteState satelliteStateA;

    public RscActivateApiTest() throws Exception
    {
        testNodeAName = new NodeName(TEST_NODE_A);
        testNodeBName = new NodeName(TEST_NODE_B);
        testRscName = new ResourceName(TEST_RSC_NAME);
        testStorPoolName = new StorPoolName(TEST_SP_NAME);
        testSharedStorPoolName = new StorPoolName(TEST_SHARED_SP_NAME);
    }

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        stubAllExtToolsSupported(mockExtToolsMgr);

        satelliteStateA = new SatelliteState();

        stubSatellitePeer(mockSatelliteA, mockExtToolsMgr, satelliteStateA, true);
        stubSatellitePeer(mockSatelliteB, mockExtToolsMgr, new SatelliteState(), true);

        testNodeA = createSatelliteNode(testNodeAName, mockSatelliteA);
        testNodeB = createSatelliteNode(testNodeBName, mockSatelliteB);

        // the shared storage pool has to be created while still in the setup scope; a later
        // storPoolDfnMap.put would cascade a fresh transaction manager onto the map values, and the
        // default diskless storage pool definition of the test harness holds a stale transaction
        // manager after setup (it is registered twice via equal instances, so it is never cleared)
        createStorPoolOnNode(testNodeA, testSharedStorPoolName, new SharedStorPoolName(TEST_SHARED_SP_NAME));
        createStorPoolOnNode(testNodeB, testSharedStorPoolName, new SharedStorPoolName(TEST_SHARED_SP_NAME));

        ResourceDefinition rscDfn = resourceDefinitionTestFactory.builder(TEST_RSC_NAME)
            .setLayerStack(new ArrayList<>(Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE)))
            .build();
        rscDfnMap.put(rscDfn.getName(), rscDfn);
        volumeDefinitionTestFactory.builder(TEST_RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();

        leaveScope();
    }

    private List<ApiCallRc.RcEntry> activateAndCollect(Duration advanceTime) throws Exception
    {
        List<ApiCallRc.RcEntry> entries = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);
        rscActivateApiCallHandlerProvider.get()
            .activateRsc(TEST_NODE_A, TEST_RSC_NAME)
            .contextWrite(contextWrite())
            .subscribe(
                apiCallRc -> apiCallRc.forEach(entries::add),
                error::set,
                completed::countDown
            );
        ((VirtualTimeScheduler) scheduler).advanceTimeBy(advanceTime);

        assertThat(completed.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        return entries;
    }

    private Node createSatelliteNode(NodeName nodeName, Peer peer) throws Exception
    {
        Node node = nodeFactory.create(nodeName, Node.Type.SATELLITE, null);
        node.setPeer(peer);
        nodesMap.put(nodeName, node);

        createStorPoolOnNode(node, testStorPoolName, new SharedStorPoolName(nodeName, testStorPoolName));

        return node;
    }

    private StorPool createStorPoolOnNode(
        Node node,
        StorPoolName storPoolName,
        SharedStorPoolName sharedStorPoolName
    )
        throws Exception
    {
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
            DeviceProviderKind.LVM,
            fsm,
            false
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        return storPool;
    }

    private void createResourceOnNode(String nodeName, String storPoolName) throws Exception
    {
        createResourceOnNode(nodeName, storPoolName, Collections.emptyList());
    }

    private void createResourceOnNode(String nodeName, String storPoolName, List<String> layerStack)
        throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolName);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeName,
            TEST_RSC_NAME,
            0L,
            rscProps,
            Collections.emptyList(),
            null,
            null,
            null,
            null,
            layerStack,
            Resource.DiskfulBy.USER,
            false
        );

        leaveScope();
    }

    @SuppressWarnings("unchecked")
    private int getDrbdNodeId(Node node)
    {
        return ((DrbdRscData<Resource>) node.getResource(testRscName).getLayerData()).getNodeId().value;
    }

    private List<Flux<ApiCallRc>> createResourceOnNodeWithAutoFlux(String nodeName, String storPoolName)
        throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolName);
        List<Flux<ApiCallRc>> autoFlux = ctrlRscCrtApiHelper.createResourceDb(
            nodeName,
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
        ).objA;

        leaveScope();
        return autoFlux;
    }

    private Resource getRscOnNodeA() throws Exception
    {
        return testNodeA.getResource(testRscName);
    }

    private void setRscFlags(Resource rsc, Resource.Flags... flags) throws Exception
    {
        enterScope();
        rsc.getStateFlags().enableFlags(flags);
        leaveScope();
    }

    private void unsetRscFlags(Resource rsc, Resource.Flags... flags) throws Exception
    {
        enterScope();
        rsc.getStateFlags().disableFlags(flags);
        leaveScope();
    }

    @Test
    public void deactivateSuccess() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new DeactivateRscCall(
                // "Resource deactivated on ..."
                ApiConsts.MODIFIED,
                // "Finished deactivation of resource on ..."
                ApiConsts.MODIFIED
            )
        );

        Resource rsc = getRscOnNodeA();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVATING)).isFalse();
    }

    @Test
    public void deactivateAlreadyInactive() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new DeactivateRscCall(
                ApiConsts.MODIFIED,
                ApiConsts.MODIFIED
            )
        );

        evaluateTest(
            new DeactivateRscCall(ApiConsts.INFO_NOOP)
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void activateAlreadyActive() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new ActivateRscCall(ApiConsts.INFO_NOOP)
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void deactivateInUse() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        satelliteStateA.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.TRUE);

        evaluateTest(
            new DeactivateRscCall(ApiConsts.FAIL_IN_USE)
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void deactivateOpenWhileSecondary() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        // DRBD device opened (e.g. read-only) without being Primary
        satelliteStateA.setOnResource(testRscName, SatelliteResourceState::setInUse, Boolean.FALSE);
        satelliteStateA.setOnResource(testRscName, SatelliteResourceState::setOpen, Boolean.TRUE);

        CapturingDeactivateRscCall call = new CapturingDeactivateRscCall(ApiConsts.FAIL_IN_USE);
        evaluateTest(call);

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(call.rc.get(0).getCorrection()).contains("node '" + TEST_NODE_A + "'");
    }

    @Test
    public void deactivateNvmeTargetWithInitiator() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME, Arrays.asList("NVME", "STORAGE"));
        createResourceOnNode(TEST_NODE_B, TEST_SP_NAME, Arrays.asList("NVME", "STORAGE"));
        setRscFlags(testNodeB.getResource(testRscName), Resource.Flags.NVME_INITIATOR);

        CapturingDeactivateRscCall call = new CapturingDeactivateRscCall(ApiConsts.FAIL_IN_USE);
        evaluateTest(call);

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        // the blocker is the initiator on the other node, not something on the target node
        assertThat(call.rc.get(0).getCause()).contains("node '" + TEST_NODE_B + "'").contains("initiator");
        assertThat(call.rc.get(0).getCorrection()).contains("node '" + TEST_NODE_B + "'");
    }

    @Test
    public void activateAfterDeactivate() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new DeactivateRscCall(
                ApiConsts.MODIFIED,
                ApiConsts.MODIFIED
            )
        );

        evaluateTest(
            new ActivateRscCall(
                // "Reactivating resource on ..."
                ApiConsts.MODIFIED,
                // "Resource activated on ..."
                ApiConsts.MODIFIED
            )
        );

        Resource rsc = getRscOnNodeA();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(rsc.getStateFlags().isSet(Resource.Flags.REACTIVATE)).isFalse();
    }

    @Test
    public void activateWaitsForResourceReady() throws Exception
    {
        // as after creating a resource, an activated resource is only usable once DRBD has connected to its
        // peers again: until then it has no quorum and refuses to become Primary
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SP_NAME);
        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE);

        List<ApiCallRc.RcEntry> entries = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> error = new AtomicReference<>();
        CountDownLatch completed = new CountDownLatch(1);
        rscActivateApiCallHandlerProvider.get()
            .activateRsc(TEST_NODE_A, TEST_RSC_NAME)
            .contextWrite(contextWrite())
            .subscribe(
                apiCallRc -> apiCallRc.forEach(entries::add),
                error::set,
                completed::countDown
            );

        assertThat(completed.await(1, TimeUnit.SECONDS))
            .as("activation must not complete before the resource is ready")
            .isFalse();
        assertThat(error.get()).isNull();

        // covering all possible peer node ids keeps the test independent of the node id allocation order
        Map<Integer, Boolean> allPeersConnected = new TreeMap<>();
        for (int nodeId = 0; nodeId < 8; nodeId++)
        {
            allPeersConnected.put(nodeId, true);
        }
        resourceStateEvent.get().triggerEvent(
            ObjectIdentifier.resource(testNodeAName, testRscName),
            new ResourceState(
                true,
                Collections.singletonMap(new VolumeNumber(0), allPeersConnected),
                false,
                true,
                null,
                null
            )
        );

        assertThat(completed.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        assertThat(entries)
            .extracting(entry -> entry.getMessage())
            .contains("Resource '" + TEST_RSC_NAME + "' on '" + TEST_NODE_A + "' ready");
        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void activateForDeletionDoesNotWaitForResourceReady() throws Exception
    {
        // the delete paths activate a resource only so its storage can be removed, its DRBD peers may be
        // going away as well, so there is nothing to wait for
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SP_NAME);
        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE);

        CountDownLatch completed = new CountDownLatch(1);
        rscActivateApiCallHandlerProvider.get()
            .activateRsc(TEST_NODE_A, TEST_RSC_NAME, false)
            .contextWrite(contextWrite())
            .subscribe(ignored -> { }, ignored -> { }, completed::countDown);

        assertThat(completed.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void activateInactivePermanently() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE, Resource.Flags.INACTIVE_PERMANENTLY);

        evaluateTest(
            new ActivateRscCall(ApiConsts.FAIL_INVLD_LAYER_STACK)
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void createRscNextToSharedCopiesGetsUnusedNodeId() throws Exception
    {
        // the copies on node A and node B use the same shared data and therefore one DRBD node id. With that
        // shared node id between the ids of other resources, every further resource still needs an unused one
        stubSatellitePeer(mockSatelliteC, mockExtToolsMgr, new SatelliteState(), true);
        stubSatellitePeer(mockSatelliteD, mockExtToolsMgr, new SatelliteState(), true);
        stubSatellitePeer(mockSatelliteE, mockExtToolsMgr, new SatelliteState(), true);
        enterScope();
        Node testNodeC = createSatelliteNode(new NodeName(TEST_NODE_C), mockSatelliteC);
        Node testNodeD = createSatelliteNode(new NodeName(TEST_NODE_D), mockSatelliteD);
        Node testNodeE = createSatelliteNode(new NodeName(TEST_NODE_E), mockSatelliteE);
        leaveScope();

        createResourceOnNode(TEST_NODE_C, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SHARED_SP_NAME);
        setRscFlags(testNodeB.getResource(testRscName), Resource.Flags.INACTIVE);
        createResourceOnNode(TEST_NODE_D, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_E, TEST_SP_NAME);

        int nodeIdA = getDrbdNodeId(testNodeA);
        assertThat(getDrbdNodeId(testNodeB)).isEqualTo(nodeIdA);
        List<Integer> otherNodeIds = Arrays.asList(
            nodeIdA,
            getDrbdNodeId(testNodeC),
            getDrbdNodeId(testNodeD),
            getDrbdNodeId(testNodeE)
        );
        assertThat(otherNodeIds).doesNotHaveDuplicates();
        assertThat(getDrbdNodeId(testNodeE)).isEqualTo(3);
    }

    @Test
    public void createRscNextToSharedCopiesCountsOnePeerSlot() throws Exception
    {
        // node C plus the copies on node A and node B, which share one node id, are two peers for node D
        stubSatellitePeer(mockSatelliteC, mockExtToolsMgr, new SatelliteState(), true);
        stubSatellitePeer(mockSatelliteD, mockExtToolsMgr, new SatelliteState(), true);
        enterScope();
        createSatelliteNode(new NodeName(TEST_NODE_C), mockSatelliteC);
        Node testNodeD = createSatelliteNode(new NodeName(TEST_NODE_D), mockSatelliteD);
        leaveScope();

        createResourceOnNode(TEST_NODE_C, TEST_SP_NAME);
        enterScope();
        DrbdRscDfnData<Resource> drbdRscDfnData = rscDfnMap.get(testRscName)
            .getLayerData(DeviceLayerKind.DRBD, RscLayerSuffixes.SUFFIX_DATA);
        drbdRscDfnData.setPeerSlots((short) 2);
        leaveScope();
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SHARED_SP_NAME);
        setRscFlags(testNodeB.getResource(testRscName), Resource.Flags.INACTIVE);
        createResourceOnNode(TEST_NODE_D, TEST_SP_NAME);

        assertThat(testNodeD.getResource(testRscName)).isNotNull();
    }

    @Test
    public void activateBlockedBySharedStorPool() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SHARED_SP_NAME);

        // ensure the resource on node A is inactive while the one on node B is active
        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE);
        unsetRscFlags(testNodeB.getResource(testRscName), Resource.Flags.INACTIVE);

        evaluateTest(
            new ActivateRscCall(ApiConsts.FAIL_ONLY_ONE_ACT_RSC_PER_SHARED_STOR_POOL_ALLOWED)
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void deactivateSharedRefusedWhileNodeOffline() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        setSatelliteOnline(mockSatelliteA, false);

        evaluateTest(new DeactivateRscCall(ApiConsts.FAIL_NOT_CONNECTED));

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void deactivateSharedOnEvictedNode() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        setSatelliteOnline(mockSatelliteA, false);
        enterScope();
        testNodeA.markEvicted();
        leaveScope();

        evaluateTest(new DeactivateRscCall(), false);

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void deactivateNotSharedWhileNodeOffline() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);
        setSatelliteOnline(mockSatelliteA, false);

        evaluateTest(
            new DeactivateRscCall(
                ApiConsts.WARN_NOT_CONNECTED,
                ApiConsts.MODIFIED,
                ApiConsts.WARN_NOT_CONNECTED,
                ApiConsts.MODIFIED
            )
        );

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void newSharedCopyOnOfflineNodeIsDeactivated() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        setSatelliteOnline(mockSatelliteB, false);

        List<Flux<ApiCallRc>> autoFlux = createResourceOnNodeWithAutoFlux(TEST_NODE_B, TEST_SHARED_SP_NAME);
        Flux.concat(autoFlux).contextWrite(contextWrite()).blockLast();

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
        assertThat(testNodeB.getResource(testRscName).getStateFlags().isSet(Resource.Flags.INACTIVE)).isTrue();
    }

    @Test
    public void activateWhileNodeOfflineDoesNotWaitForResourceReady() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SP_NAME);
        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE);
        setSatelliteOnline(mockSatelliteA, false);

        List<ApiCallRc.RcEntry> entries = activateAndCollect(Duration.ZERO);

        assertThat(entries).noneMatch(ApiCallRc.RcEntry::isError);
        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void activateWithoutStateStreamOnlyWarns() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);
        createResourceOnNode(TEST_NODE_B, TEST_SP_NAME);
        setRscFlags(getRscOnNodeA(), Resource.Flags.INACTIVE);

        // past the 5 s the event waiter gives the state stream to appear, before the 15 s ready timeout
        List<ApiCallRc.RcEntry> entries = activateAndCollect(Duration.ofSeconds(6));

        assertThat(entries).noneMatch(ApiCallRc.RcEntry::isError);
        assertThat(entries)
            .extracting(entry -> entry.getMessage())
            .anyMatch(message -> message.startsWith("Resource did not become ready on node '" + TEST_NODE_A + "'"));
    }

    @Test
    public void deactivateSharedWithoutPeerFailsNotConnected() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SHARED_SP_NAME);
        testNodeA.setPeer(null);

        evaluateTest(new DeactivateRscCall(ApiConsts.FAIL_NOT_CONNECTED));

        assertThat(getRscOnNodeA().getStateFlags().isSet(Resource.Flags.INACTIVE)).isFalse();
    }

    @Test
    public void activateUnknownRsc() throws Exception
    {
        evaluateTest(
            new ActivateRscCall(ApiConsts.FAIL_NOT_FOUND_RSC_DFN)
                .setRscName("UnknownRsc")
        );
    }

    @Test
    public void activateUnknownNode() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new ActivateRscCall(ApiConsts.FAIL_NOT_FOUND_NODE)
                .setNodeName("UnknownNode")
        );
    }

    @Test
    public void deactivateRscNotOnNode() throws Exception
    {
        createResourceOnNode(TEST_NODE_A, TEST_SP_NAME);

        evaluateTest(
            new DeactivateRscCall(ApiConsts.FAIL_NOT_FOUND_RSC)
                .setNodeName(TEST_NODE_B)
        );
    }

    private abstract class AbsActivateRscCall extends AbsApiCallTester
    {
        protected String nodeName;
        protected String rscName;

        AbsActivateRscCall(long... expectedRcs)
        {
            super(
                ApiConsts.MASK_RSC,
                ApiConsts.MASK_MOD,
                expectedRcs
            );
            nodeName = TEST_NODE_A;
            rscName = TEST_RSC_NAME;
        }

        AbsActivateRscCall setNodeName(String nodeNameRef)
        {
            nodeName = nodeNameRef;
            return this;
        }

        AbsActivateRscCall setRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }

        protected ApiCallRc collect(Flux<ApiCallRc> flux)
        {
            ApiCallRcImpl apiCallRc = new ApiCallRcImpl();
            flux
                .contextWrite(contextWrite())
                .toStream()
                .forEach(apiCallRc::addEntries);
            return apiCallRc;
        }
    }

    private class ActivateRscCall extends AbsActivateRscCall
    {
        ActivateRscCall(long... expectedRcs)
        {
            super(expectedRcs);
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            return collect(rscActivateApiCallHandlerProvider.get().activateRsc(nodeName, rscName));
        }
    }

    private class CapturingDeactivateRscCall extends DeactivateRscCall
    {
        private ApiCallRc rc;

        CapturingDeactivateRscCall(long... expectedRcs)
        {
            super(expectedRcs);
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            rc = super.executeApiCall();
            return rc;
        }
    }

    private class DeactivateRscCall extends AbsActivateRscCall
    {
        DeactivateRscCall(long... expectedRcs)
        {
            super(expectedRcs);
        }

        @Override
        public ApiCallRc executeApiCall()
        {
            return collect(rscActivateApiCallHandlerProvider.get().deactivateRsc(nodeName, rscName));
        }
    }
}
