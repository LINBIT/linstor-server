package com.linbit.linstor.core.apicallhandler.controller.helpers;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscDeleteApiHelper;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscDfnObject.TransportType;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

import static java.util.UUID.randomUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

/**
 * Tests when {@link CtrlDrbdNodeIdHelper} keeps the node-id of a deleted DRBD resource away from new resources, and
 * when it releases the node-id again.
 * <p>Three diskful DRBD resources on the nodes A, B and C get the node-ids 0, 1 and 2.</p>
 */
@SuppressWarnings("checkstyle:magicnumber")
public class CtrlDrbdNodeIdHelperTest extends ApiTestBase
{
    private static final String RSC_NAME = "TestRsc";
    private static final String SP_NAME = "TestStorPool";
    private static final String DISKLESS_SP_NAME = "TestDisklessPool";
    private static final String[] NODE_NAMES = {"NodeA", "NodeB", "NodeC"};

    private static final int NODE_ID_C = 2;
    private static final int UNUSED_NODE_ID = 7;

    @Inject
    private CtrlDrbdNodeIdHelper nodeIdHelper;
    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private CtrlRscDeleteApiHelper rscDeleteHelper;

    @Mock
    private ExtToolsManager mockExtToolsMgr;

    private final Map<String, Node> nodes = new TreeMap<>();
    private ResourceDefinition rscDfn;

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        Mockito.when(freeCapacityFetcher.fetchThinFreeCapacities(any()))
            .thenReturn(Mono.just(Collections.emptyMap()));
        stubAllExtToolsSupported(mockExtToolsMgr);

        StorPoolName storPoolName = new StorPoolName(SP_NAME);
        StorPoolDefinition storPoolDfn = storPoolDefinitionFactory.create(storPoolName);
        storPoolDfnMap.put(storPoolName, storPoolDfn);
        StorPoolName disklessStorPoolName = new StorPoolName(DISKLESS_SP_NAME);
        StorPoolDefinition disklessStorPoolDfn = storPoolDefinitionFactory.create(disklessStorPoolName);
        storPoolDfnMap.put(disklessStorPoolName, disklessStorPoolDfn);

        for (String nodeNameStr : NODE_NAMES)
        {
            NodeName nodeName = new NodeName(nodeNameStr);
            Node node = nodeFactory.create(nodeName, Node.Type.SATELLITE, null);
            Peer satellite = Mockito.mock(Peer.class);
            stubSatellitePeer(satellite, mockExtToolsMgr, new SatelliteState(), true);
            node.setPeer(satellite);
            nodesMap.put(nodeName, node);
            nodes.put(nodeNameStr, node);

            storPoolFactory.create(
                node,
                storPoolDfn,
                DeviceProviderKind.LVM,
                getFreeSpaceMgr(storPoolDfn, node),
                false
            ).getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);
            storPoolFactory.create(
                node,
                disklessStorPoolDfn,
                DeviceProviderKind.DISKLESS,
                getFreeSpaceMgr(disklessStorPoolDfn, node),
                false
            );
        }

        LayerPayload payload = new LayerPayload();
        payload.getDrbdRscDfn().sharedSecret = "NotTellingYou";
        payload.getDrbdRscDfn().transportType = TransportType.IP;
        ResourceName rscName = new ResourceName(RSC_NAME);
        rscDfn = resourceDefinitionFactory.create(
            rscName,
            null,
            null,
            Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE),
            payload,
            createDefaultResourceGroup()
        );
        rscDfnMap.put(rscName, rscDfn);
        volumeDefinitionFactory.create(rscDfn, new VolumeNumber(0), 1000, 100 * 1024L, null);

        ctrlConf.setProp(InternalApiConsts.KEY_CLUSTER_LOCAL_ID, randomUUID().toString(), ApiConsts.NAMESPC_CLUSTER);

        leaveScope();

        for (String nodeNameStr : NODE_NAMES)
        {
            createRsc(nodeNameStr, 0L, SP_NAME);
        }
        assertThat(nodeId("NodeC")).isEqualTo(NODE_ID_C);
    }

    @Test
    public void nodeIdIsBlockedUntilAllDiskfulPeersReportItAsFree() throws Exception
    {
        markDeleted("NodeC");

        assertThat(nodeIdsToForget()).containsExactly(NODE_ID_C);
        assertPreferredNodeIdRefused(NODE_ID_C);
        assertThat(selectNodeId(null)).isNotEqualTo(NODE_ID_C);

        report("NodeA", List.of(), List.of());
        assertThat(nodeIdsToForget()).containsExactly(NODE_ID_C);

        report("NodeB", List.of(), List.of());
        assertThat(nodeIdsToForget()).isEmpty();
    }

    /**
     * B can have handed the peer slot back to A before B forgot it.
     */
    @Test
    public void forgottenReportDiscardsEarlierFreeReports() throws Exception
    {
        markDeleted("NodeC");
        report("NodeA", List.of(), List.of());

        report("NodeB", List.of(NODE_ID_C), List.of());
        // the remaining satellites are asked to check again, the one that deletes its resource is not
        for (String nodeNameStr : List.of("NodeA", "NodeB"))
        {
            Mockito.verify(nodes.get(nodeNameStr).getPeer())
                .apiCall(Mockito.eq(InternalApiConsts.API_CHANGED_RSC), any());
        }
        Mockito.verify(nodes.get("NodeC").getPeer(), Mockito.never()).apiCall(Mockito.anyString(), any());

        report("NodeB", List.of(), List.of());
        assertThat(nodeIdsToForget()).containsExactly(NODE_ID_C);

        report("NodeA", List.of(), List.of());
        assertThat(nodeIdsToForget()).isEmpty();
    }

    @Test
    public void occupiedReportKeepsNodeIdBlockedWithoutNewCheck() throws Exception
    {
        markDeleted("NodeC");
        report("NodeA", List.of(), List.of());
        Mockito.clearInvocations(nodes.get("NodeA").getPeer());

        report("NodeB", List.of(), List.of(NODE_ID_C));

        assertThat(nodeIdsToForget()).containsExactly(NODE_ID_C);
        Mockito.verify(nodes.get("NodeA").getPeer(), Mockito.never()).apiCall(Mockito.anyString(), any());
    }

    @Test
    public void undeleteReleasesNodeId() throws Exception
    {
        markDeleted("NodeC");

        enterScope();
        rscDeleteHelper.unmarkDeletedWithVolumes(rsc("NodeC"));
        leaveScope();

        assertThat(nodeIdsToForget()).isEmpty();
        assertThat(selectNodeId(NODE_ID_C)).isEqualTo(NODE_ID_C);
    }

    @Test
    public void deletedPeerIsNoLongerWaitedFor() throws Exception
    {
        markDeleted("NodeC");
        report("NodeA", List.of(), List.of());
        markDeleted("NodeB");
        assertThat(nodeIdsToForget()).containsExactly(nodeId("NodeB"), NODE_ID_C);

        enterScope();
        rscDeleteHelper.cleanupAndDelete(rsc("NodeB"));
        leaveScope();

        // A reported the node-id of C as free, but not yet the node-id of B
        assertThat(nodeIdsToForget()).containsExactly(1);
    }

    @Test
    public void nodeIdOfLastDiskfulResourceIsNotBlocked() throws Exception
    {
        enterScope();
        rscDeleteHelper.cleanupAndDelete(rsc("NodeA"));
        rscDeleteHelper.cleanupAndDelete(rsc("NodeB"));
        leaveScope();

        markDeleted("NodeC");

        assertThat(nodeIdsToForget()).isEmpty();
    }

    @Test
    public void disklessPeerIsNotWaitedFor() throws Exception
    {
        enterScope();
        rscDeleteHelper.cleanupAndDelete(rsc("NodeB"));
        leaveScope();
        createRsc("NodeB", Resource.Flags.DRBD_DISKLESS.flagValue, DISKLESS_SP_NAME);

        markDeleted("NodeC");
        report("NodeA", List.of(), List.of());

        assertThat(nodeIdsToForget()).isEmpty();
    }

    @Test
    public void nodeLostBlocksNodeId() throws Exception
    {
        enterScope();
        rscDeleteHelper.cleanupAndDeleteUnmarked(rsc("NodeC"));
        leaveScope();

        assertThat(nodeIdsToForget()).containsExactly(NODE_ID_C);
        assertThat(selectNodeId(null)).isNotEqualTo(NODE_ID_C);
    }

    /**
     * A stale peer slot that the controller does not know about, for example from before an upgrade.
     */
    @Test
    public void reportedUnknownNodeIdGetsBlocked() throws Exception
    {
        report("NodeA", List.of(UNUSED_NODE_ID), List.of());
        assertThat(nodeIdsToForget()).containsExactly(UNUSED_NODE_ID);

        for (String nodeNameStr : NODE_NAMES)
        {
            report(nodeNameStr, List.of(), List.of());
        }
        assertThat(nodeIdsToForget()).isEmpty();
    }

    @Test
    public void reportedNodeIdInUseIsNotBlocked() throws Exception
    {
        report("NodeA", List.of(), List.of(NODE_ID_C));

        assertThat(nodeIdsToForget()).isEmpty();
    }

    /**
     * Copies in a shared storage pool use the node-id of their sibling.
     */
    @Test
    public void preferredNodeIdInUseIsAccepted() throws Exception
    {
        assertThat(selectNodeId(NODE_ID_C)).isEqualTo(NODE_ID_C);
    }

    @Test
    public void reportForUnknownResourceDefinitionIsIgnored() throws Exception
    {
        Mockito.when(mockPeer.getNode()).thenReturn(nodes.get("NodeA"));

        nodeIdHelper.forgetPeersResult("UnknownRsc", List.of(1), List.of())
            .contextWrite(contextWrite())
            .blockLast();
    }

    private void createRsc(String nodeNameStr, long flags, String storPoolNameStr) throws Exception
    {
        enterScope();
        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolNameStr);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeNameStr,
            RSC_NAME,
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

    private void markDeleted(String nodeNameStr) throws Exception
    {
        enterScope();
        rscDeleteHelper.markDeletedWithVolumes(rsc(nodeNameStr));
        leaveScope();
    }

    private void report(String nodeNameStr, List<Integer> forgottenRef, List<Integer> occupiedRef)
    {
        Mockito.when(mockPeer.getNode()).thenReturn(nodes.get(nodeNameStr));
        nodeIdHelper.forgetPeersResult(RSC_NAME, forgottenRef, occupiedRef)
            .contextWrite(contextWrite())
            .blockLast();
    }

    private int selectNodeId(Integer preferredNodeIdRef) throws Exception
    {
        enterScope();
        NodeId ret = nodeIdHelper.getNodeId(preferredNodeIdRef, rscDfn, drbdRscData("NodeA").getRscDfnLayerObject());
        leaveScope();
        return ret.value;
    }

    private void assertPreferredNodeIdRefused(int nodeIdRef) throws Exception
    {
        enterScope();
        assertThatThrownBy(() -> nodeIdHelper.getNodeId(nodeIdRef, rscDfn, drbdRscData("NodeA").getRscDfnLayerObject()))
            .isInstanceOf(ApiRcException.class)
            .hasMessageContaining("node-id " + nodeIdRef)
            .hasMessageContaining(RSC_NAME);
        leaveScope();
    }

    private List<Integer> nodeIdsToForget() throws Exception
    {
        enterScope();
        Props nodeIdsNs = rscDfn.getProps().getNamespace(InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET);
        List<Integer> ret = nodeIdsNs == null ?
            List.of() :
            nodeIdsNs.keySet()
                .stream()
                .map(key -> Integer.parseInt(key.substring(key.lastIndexOf(Props.PATH_SEPARATOR) + 1)))
                .sorted()
                .toList();
        leaveScope();
        return ret;
    }

    private int nodeId(String nodeNameStr) throws Exception
    {
        return drbdRscData(nodeNameStr).getNodeId().value;
    }

    private Resource rsc(String nodeNameStr) throws Exception
    {
        return nodes.get(nodeNameStr).getResource(rscDfn.getName());
    }

    @SuppressWarnings("unchecked")
    private DrbdRscData<Resource> drbdRscData(String nodeNameStr) throws Exception
    {
        return (DrbdRscData<Resource>) rsc(nodeNameStr).getLayerData();
    }
}
