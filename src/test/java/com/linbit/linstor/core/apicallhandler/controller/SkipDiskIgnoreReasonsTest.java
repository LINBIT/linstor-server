package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.internal.CtrlFullSyncApiCallHandler;
import com.linbit.linstor.core.identifier.NetInterfaceName;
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
import com.linbit.linstor.core.types.LsIpAddress;
import com.linbit.linstor.event.EventIdentifier;
import com.linbit.linstor.event.ObjectIdentifier;
import com.linbit.linstor.event.handler.StateSequenceDetector;
import com.linbit.linstor.layer.LayerIgnoreReason;
import com.linbit.linstor.layer.resource.CtrlRscLayerDataFactory;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.satellitestate.SatelliteVolumeState;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings("checkstyle:magicnumber")
public class SkipDiskIgnoreReasonsTest extends ApiTestBase
{
    private static final String NODE_NAME = "TestNode";
    private static final String RSC_NAME = "TestRsc";
    private static final String SP_NAME = "TestPool";

    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private CtrlRscLayerDataFactory ctrlRscLayerDataFactory;
    @Inject
    private StateSequenceDetector stateSequenceDetector;
    @Inject
    private CtrlFullSyncApiCallHandler ctrlFullSyncApiCallHandler;
    @Inject
    private CtrlRscApiCallHandler ctrlRscApiCallHandler;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer mockSatellite;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final SatelliteState stltState = new SatelliteState();
    private Node node;
    private Resource rsc;

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        Mockito.when(minorNrPoolMock.autoAllocate()).thenReturn(2000);
        stubAllExtToolsSupported(mockExtToolsMgr);
        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(any()))
            .thenReturn(Mono.just(Collections.emptyMap()));
        stubSatellitePeer(mockSatellite, mockExtToolsMgr, stltState, true);
        Mockito.when(mockSatellite.getSerializerLock()).thenReturn(new ReentrantReadWriteLock());

        NodeName nodeName = new NodeName(NODE_NAME);
        node = nodeFactory.create(nodeName, Node.Type.SATELLITE, null);
        node.setPeer(mockSatellite);
        nodesMap.put(nodeName, node);
        netInterfaceFactory.create(
            node,
            new NetInterfaceName("eth0"),
            new LsIpAddress("10.0.0.1"),
            null,
            null
        );

        StorPoolName storPoolName = new StorPoolName(SP_NAME);
        StorPoolDefinition storPoolDfn = storPoolDefinitionFactory.create(storPoolName);
        storPoolDfnMap.put(storPoolName, storPoolDfn);
        FreeSpaceMgr fsm = freeSpaceMgrFactory.getInstance(new SharedStorPoolName(nodeName, storPoolName));
        StorPool storPool = storPoolFactory.create(node, storPoolDfn, DeviceProviderKind.LVM, fsm, false);
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        ResourceDefinition rscDfn = resourceDefinitionTestFactory.builder(RSC_NAME)
            .setLayerStack(Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE))
            .build();
        rscDfnMap.put(rscDfn.getName(), rscDfn);
        volumeDefinitionTestFactory.builder(RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, SP_NAME);
        ctrlRscCrtApiHelper.createResourceDb(
            NODE_NAME,
            RSC_NAME,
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
        rsc = node.getResource(new ResourceName(RSC_NAME));

        commitAndCleanUp(true);
    }

    @Test
    public void recalculateVolatileRscDataReportsAdditionsAndRemovals() throws Exception
    {
        enterScope();
        AbsRscLayerObject<Resource> storageChild = rsc.getLayerData().getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        assertThat(storageChild.getIgnoreReasons()).isEmpty();

        rsc.getProps().setProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.VAL_TRUE, ApiConsts.NAMESPC_DRBD_OPTIONS);
        assertThat(ctrlRscLayerDataFactory.recalculateVolatileRscData(rsc)).isTrue();
        assertThat(storageChild.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);

        assertThat(ctrlRscLayerDataFactory.recalculateVolatileRscData(rsc)).isFalse();

        rsc.getProps().removeProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.NAMESPC_DRBD_OPTIONS);
        assertThat(ctrlRscLayerDataFactory.recalculateVolatileRscData(rsc)).isTrue();
        assertThat(storageChild.getIgnoreReasons()).isEmpty();

        commitAndCleanUp(true);
    }

    @Test
    public void stateSequenceDetectorRollbackRestoresIgnoreReasons() throws Exception
    {
        enterScope();
        AbsRscLayerObject<Resource> storageChild = rsc.getLayerData().getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        SatelliteVolumeState vlmState = new SatelliteVolumeState();
        vlmState.setDiskState("Failed");
        EventIdentifier eventId = new EventIdentifier(
            "VlmDiskState",
            new ObjectIdentifier(node.getName(), rsc.getResourceDefinition().getName(), new VolumeNumber(0), null, null)
        );

        stateSequenceDetector.processAndSetDiskState(eventId, vlmState, "Diskless");
        assertThat(rsc.getProps().getProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.NAMESPC_DRBD_OPTIONS))
            .isEqualTo(ApiConsts.VAL_TRUE);
        assertThat(storageChild.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);

        transMgrProvider.get().rollback();
        commitAndCleanUp(true);

        assertThat(rsc.getProps().getProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.NAMESPC_DRBD_OPTIONS)).isNull();
        assertThat(storageChild.getIgnoreReasons()).isEmpty();
    }

    @Test
    public void fullSyncRecalculatesAndClearsStaleSkipDiskIgnoreReason() throws Exception
    {
        enterScope();
        AbsRscLayerObject<Resource> storageChild = rsc.getLayerData().getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        storageChild.addIgnoreReasons(LayerIgnoreReason.DRBD_SKIP_DISK);
        commitAndCleanUp(true);

        assertThat(storageChild.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);

        ctrlFullSyncApiCallHandler.sendFullSync(node, 1L)
            .contextWrite(contextWrite())
            .collectList()
            .block();

        assertThat(storageChild.getIgnoreReasons()).isEmpty();
        Mockito.verify(mockSatellite).sendMessage(any(byte[].class));
    }

    @Test
    public void deletingDrbdOptionsNamespaceClearsSkipDiskIgnoreReason() throws Exception
    {
        enterScope();
        rsc.getProps().setProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.VAL_TRUE, ApiConsts.NAMESPC_DRBD_OPTIONS);
        ctrlRscLayerDataFactory.recalculateVolatileRscData(rsc);
        commitAndCleanUp(true);

        AbsRscLayerObject<Resource> storageChild = rsc.getLayerData().getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        assertThat(storageChild.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);

        ctrlRscApiCallHandler.modify(
            null,
            NODE_NAME,
            RSC_NAME,
            Collections.emptyMap(),
            Collections.emptySet(),
            Collections.singleton(ApiConsts.NAMESPC_DRBD_OPTIONS),
            null,
            null
        ).contextWrite(contextWrite()).collectList().block();

        assertThat(rsc.getProps().getProp(ApiConsts.KEY_DRBD_SKIP_DISK, ApiConsts.NAMESPC_DRBD_OPTIONS)).isNull();
        assertThat(storageChild.getIgnoreReasons()).isEmpty();
    }
}
