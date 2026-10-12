package com.linbit.linstor.api;

import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.objects.FreeSpaceMgr;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscDfnData;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import jakarta.inject.Inject;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import com.google.inject.testing.fieldbinder.Bind;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;

import static org.assertj.core.api.Assertions.assertThat;

public class PeerSlotDiskfulCountTest extends ApiTestBase
{
    private static final String TEST_RSC_NAME = "TestRsc";
    private static final String TEST_SP_NAME = "TestStorPool";
    private static final String TEST_DISKLESS_SP_NAME = "TestDisklessPool";
    private static final String[] NODE_NAMES = {"NodeA", "NodeB", "NodeC", "NodeD", "NodeE"};

    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer mockSatellite;

    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private ResourceDefinition rscDfn;

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        stubAllExtToolsSupported(mockExtToolsMgr);
        stubSatellitePeer(mockSatellite, mockExtToolsMgr, new SatelliteState(), true);

        for (String nodeNameStr : NODE_NAMES)
        {
            NodeName nodeName = new NodeName(nodeNameStr);
            Node node = nodeFactory.create(nodeName, Node.Type.SATELLITE, null);
            node.setPeer(mockSatellite);
            nodesMap.put(nodeName, node);

            createStorPoolOnNode(node, TEST_SP_NAME, DeviceProviderKind.LVM);
            createStorPoolOnNode(node, TEST_DISKLESS_SP_NAME, DeviceProviderKind.DISKLESS);
        }

        rscDfn = resourceDefinitionTestFactory.builder(TEST_RSC_NAME)
            .setLayerStack(new ArrayList<>(Arrays.asList(DeviceLayerKind.DRBD, DeviceLayerKind.STORAGE)))
            .build();
        rscDfnMap.put(rscDfn.getName(), rscDfn);
        volumeDefinitionTestFactory.builder(TEST_RSC_NAME, 0)
            .setSize(100 * 1024L)
            .build();

        leaveScope();
    }

    private void createStorPoolOnNode(Node node, String storPoolNameStr, DeviceProviderKind kind) throws Exception
    {
        StorPoolName storPoolName = new StorPoolName(storPoolNameStr);
        StorPoolDefinition storPoolDfn = storPoolDfnMap.get(storPoolName);
        if (storPoolDfn == null)
        {
            storPoolDfn = storPoolDefinitionFactory.create(storPoolName);
            storPoolDfnMap.put(storPoolName, storPoolDfn);
        }
        FreeSpaceMgr fsm = freeSpaceMgrFactory.getInstance(new SharedStorPoolName(node.getName(), storPoolName));
        StorPool storPool = storPoolFactory.create(node, storPoolDfn, kind, fsm, false);
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);
    }

    private void createDiskful(String nodeName) throws Exception
    {
        createRsc(nodeName, 0L, TEST_SP_NAME);
    }

    private void createDiskless(String nodeName) throws Exception
    {
        createRsc(nodeName, Resource.Flags.DRBD_DISKLESS.flagValue, TEST_DISKLESS_SP_NAME);
    }

    private void createRsc(String nodeName, long flags, String storPoolName) throws Exception
    {
        enterScope();

        Map<String, String> rscProps = new TreeMap<>();
        rscProps.put(ApiConsts.KEY_STOR_POOL_NAME, storPoolName);
        ctrlRscCrtApiHelper.createResourceDb(
            nodeName,
            TEST_RSC_NAME,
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

        leaveScope();
    }

    // the first resource creates the DrbdRscDfnData with the default peer slot count, so lower it afterwards
    private void setRscDfnPeerSlots(short peerSlots) throws Exception
    {
        enterScope();
        DrbdRscDfnData<Resource> drbdRscDfnData = rscDfn.getLayerData(
            DeviceLayerKind.DRBD,
            RscLayerSuffixes.SUFFIX_DATA
        );
        drbdRscDfnData.setPeerSlots(peerSlots);
        leaveScope();
    }

    /*
     * One diskful peer with the default peer slots and three diskless peers with 2 peer slots each. A second
     * diskful resource gives every existing resource exactly one diskful peer, which 2 peer slots cover.
     */
    @Test
    public void secondDiskfulWithThreeDisklessPeersIsAccepted() throws Exception
    {
        createDiskful("NodeA");
        setRscDfnPeerSlots((short) 2);
        createDiskless("NodeB");
        createDiskless("NodeC");
        createDiskless("NodeD");

        createDiskful("NodeE");

        assertThat(nodesMap.get(new NodeName("NodeE")).getResource(new ResourceName(TEST_RSC_NAME))).isNotNull();
    }
}
