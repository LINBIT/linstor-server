package com.linbit.linstor.api;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscDfnObject.TransportType;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.tasks.AutoDiskfulTask;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

import static java.util.UUID.randomUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * A diskless Primary queued for auto-diskful can be deleted before its timer fires, for example when a VM
 * migrates away. The queue must not keep a reference that breaks every later lookup.
 */
public class AutoDiskfulTaskApiTest extends ApiTestBase
{
    private static final String NODE_A = "TestSatelliteA";
    private static final String NODE_B = "TestSatelliteB";
    private static final String RSC = "TestRsc";
    private static final String DISKLESS_SP = "TestDisklessPool";

    @Inject
    private AutoDiskfulTask autoDiskfulTask;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer peerA;
    @Mock
    protected Peer peerB;
    @Mock
    protected ExtToolsManager extToolsMgr;

    private final SatelliteState stateA = new SatelliteState();
    private final SatelliteState stateB = new SatelliteState();

    private Node nodeA;
    private Node nodeB;
    private ResourceDefinition rscDfn;

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();
        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(Mockito.any()))
            .thenReturn(Mono.just(Collections.emptyMap()));
        stubSatellitePeer(peerA, extToolsMgr, stateA, true);
        stubSatellitePeer(peerB, extToolsMgr, stateB, true);
        stubAllExtToolsSupported(extToolsMgr);

        nodeA = createNode(NODE_A, peerA);
        nodeB = createNode(NODE_B, peerB);

        LayerPayload payload = new LayerPayload();
        payload.getDrbdRscDfn().sharedSecret = "NotTellingYou";
        payload.getDrbdRscDfn().transportType = TransportType.IP;
        rscDfn = resourceDefinitionFactory.create(
            new ResourceName(RSC),
            null,
            null,
            Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE),
            payload,
            createDefaultResourceGroup()
        );
        rscDfnMap.put(rscDfn.getName(), rscDfn);
        volumeDefinitionFactory.create(rscDfn, new VolumeNumber(0), 1000, 100 * 1024L, null);

        ctrlConf.setProp(InternalApiConsts.KEY_CLUSTER_LOCAL_ID, randomUUID().toString(), ApiConsts.NAMESPC_CLUSTER);

        StorPoolDefinition spDfn = storPoolDefinitionFactory.create(new StorPoolName(DISKLESS_SP));
        storPoolDfnMap.put(spDfn.getName(), spDfn);
        for (Node node : Arrays.asList(nodeA, nodeB))
        {
            storPoolFactory.create(node, spDfn, DeviceProviderKind.DISKLESS, getFreeSpaceMgr(spDfn, node), false);
        }

        leaveScope();
    }

    @Test
    public void deletedQueuedResourceDoesNotStopTheTask() throws Exception
    {
        Resource rscA = createDisklessPrimary(NODE_A, stateA, "0");
        Resource rscB = createDisklessPrimary(NODE_B, stateB, "60");

        autoDiskfulTask.update(rscA);

        enterScope();
        rscA.delete();
        leaveScope();
        assertThat(rscA.isDeleted()).isTrue();

        // queuing another diskless Primary compares it against the deleted one
        assertThatCode(() -> autoDiskfulTask.update(rscB)).doesNotThrowAnyException();
        // rscA is due: the task must drop it, not fail on it
        assertThatCode(() -> autoDiskfulTask.run(System.currentTimeMillis())).doesNotThrowAnyException();
        // and keep running for the resources still queued
        assertThatCode(() -> autoDiskfulTask.run(System.currentTimeMillis())).doesNotThrowAnyException();
        assertThat(rscB.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS)).isTrue();
    }

    private Node createNode(String name, Peer peer) throws Exception
    {
        Node node = nodeFactory.create(new NodeName(name), Node.Type.SATELLITE, null);
        node.setPeer(peer);
        nodesMap.put(node.getName(), node);
        return node;
    }

    private Resource createDisklessPrimary(String nodeName, SatelliteState state, String autoDiskfulMinutes)
        throws Exception
    {
        enterScope();
        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, DISKLESS_SP);
        rscProps.put(ApiConsts.NAMESPC_DRBD_OPTIONS + "/" + ApiConsts.KEY_DRBD_AUTO_DISKFUL, autoDiskfulMinutes);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeName,
            RSC,
            Resource.Flags.DRBD_DISKLESS.flagValue,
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
        Resource rsc = rscDfn.getResource(new NodeName(nodeName));
        leaveScope();
        state.setOnResource(rscDfn.getName(), SatelliteResourceState::setInUse, true);
        return rsc;
    }
}
