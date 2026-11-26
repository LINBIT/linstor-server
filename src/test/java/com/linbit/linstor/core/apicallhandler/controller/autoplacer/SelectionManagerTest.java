package com.linbit.linstor.core.apicallhandler.controller.autoplacer;

import com.linbit.linstor.api.interfaces.AutoSelectFilterApi;
import com.linbit.linstor.api.pojo.builder.AutoSelectFilterBuilder;
import com.linbit.linstor.core.LinStor;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.layer.storage.BlockSizeConsts;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.security.GenericDbBase;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

public class SelectionManagerTest extends GenericDbBase
{
    private static final String ZONE_KEY = "Aux/zone";
    private static final String RACK_KEY = "Aux/rack";
    private static final String UNIQUE_KEY = "Aux/uniqueId";
    private Autoplacer.StorPoolWithScore[] storPoolWithScores;
    private HashMap<String, Node> nodes;


    @Before
    public void setup() throws Exception
    {
        super.setUpAndEnterScope();
        nodes = new HashMap<>();

        StorPoolDefinition dfltDisklessPoolDef = storPoolDefinitionRepository
            .get(new StorPoolName(LinStor.DISKLESS_STOR_POOL_NAME));
        StorPoolDefinition diskfulPoolDef = storPoolDefinitionFactory
            .create(new StorPoolName("pool1"));

        ArrayList<Autoplacer.StorPoolWithScore> storPools = new ArrayList<>(24);
        // We create 12 nodes:
        // * 3 zones: a, b, c
        // * 2 racks: 1, 2
        // * 2 nodes per rack: 1, 2
        // node name will be: node-<zone><rack>-<nr>
        // i.e. node-b1-2 is a node in zone b, first rack, second node in rack
        for (String zone : Arrays.asList("a", "b", "c"))
        {
            for (int rack = 0; rack < 2; rack++)
            {
                for (int i = 0; i < 2; i++)
                {
                    String nodeName = String.format("node-%s%d-%d", zone, rack + 1, i + 1);
                    Node node = nodeFactory.create(
                        new NodeName(nodeName),
                        Node.Type.SATELLITE,
                        new Node.Flags[0]);
                    node.getProps().setProp(ZONE_KEY, zone);
                    node.getProps().setProp(RACK_KEY, Integer.toString(rack + 1));
                    node.getProps().setProp(UNIQUE_KEY, zone + "-" + (rack + 1) + "-" + (i + 1));

                    nodes.put(nodeName, node);

                    storPools.add(new Autoplacer.StorPoolWithScore(
                        storPoolFactory.create(
                            node,
                            dfltDisklessPoolDef,
                            DeviceProviderKind.DISKLESS,
                            getFreeSpaceMgr(dfltDisklessPoolDef, node),
                            false
                        ),
                        0
                    ));
                    storPools.add(new Autoplacer.StorPoolWithScore(
                        storPoolFactory.create(
                            node,
                            diskfulPoolDef,
                            DeviceProviderKind.LVM_THIN,
                            getFreeSpaceMgr(diskfulPoolDef, node),
                            false
                        ),
                        1.0
                    ));
                }
            }
        }

        storPoolWithScores = storPools.toArray(new Autoplacer.StorPoolWithScore[0]);
        Arrays.sort(storPoolWithScores);
    }

    @Test
    public void unconstrainedSelection() throws Exception
    {
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Collections.emptyList(),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(3, actual.size());
        // In this case (no constraints), the selection should just take the first 3 pools.
        Assert.assertTrue(actual.containsAll(Arrays.asList(
            storPoolWithScores[0],
            storPoolWithScores[1],
            storPoolWithScores[2])));
    }

    @Test
    public void constrainedSelection() throws Exception
    {
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            .setReplicasOnSameList(Collections.singletonList(RACK_KEY))
            .setReplicasOnDifferentList(Collections.singletonList(ZONE_KEY))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Collections.emptyList(),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(3, actual.size());

        String expectedKey = storPoolWithScores[0].storPool.getNode().getProps().getProp(RACK_KEY);
        Set<String> seenZones = new HashSet<>();

        for (Autoplacer.StorPoolWithScore pool : actual)
        {
            Assert.assertEquals(expectedKey, pool.storPool.getNode().getProps().getProp(RACK_KEY));
            Assert.assertTrue(seenZones.add(pool.storPool.getNode().getProps().getProp(ZONE_KEY)));
        }
    }

    @Test
    public void constrainedSelectionNoSolution() throws Exception
    {
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            // There are only 2 nodes in a zone/rack combination
            .setReplicasOnSameList(Arrays.asList(ZONE_KEY, RACK_KEY))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Collections.emptyList(),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(0, actual.size());
    }

    @Test
    public void partialDiffSelection() throws Exception
    {
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            .setReplicasOnDifferentList(Collections.singletonList(ZONE_KEY))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Arrays.asList(nodes.get("node-a1-1"), nodes.get("node-b1-2")),
            2,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(1, actual.size());
        for (Autoplacer.StorPoolWithScore selected : actual)
        {
            Assert.assertEquals("c", selected.storPool.getNode().getProps().getProp(ZONE_KEY));
        }
    }

    @Test
    public void partialSameSelection() throws Exception
    {
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            .setReplicasOnSameList(Collections.singletonList(ZONE_KEY))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Arrays.asList(nodes.get("node-c1-1"), nodes.get("node-c1-2")),
            2,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(1, actual.size());
        for (Autoplacer.StorPoolWithScore selected : actual)
        {
            Assert.assertEquals("c", selected.storPool.getNode().getProps().getProp(ZONE_KEY));
        }
    }

    @Test
    public void fixedProperties() throws Exception
    {
        // Normally this selection is done in the prefilter. But for TieBreaker selection, we
        // might want to filter it again here.
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setPlaceCount(3)
            .setReplicasOnSameList(Collections.singletonList(RACK_KEY + "=2"))
            .setReplicasOnDifferentList(Collections.singletonList(ZONE_KEY))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Collections.emptyList(),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );

        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(3, actual.size());

        Set<String> seenZones = new HashSet<>();

        for (Autoplacer.StorPoolWithScore pool : actual)
        {
            Assert.assertEquals("2", pool.storPool.getNode().getProps().getProp(RACK_KEY));
            Assert.assertTrue(seenZones.add(pool.storPool.getNode().getProps().getProp(ZONE_KEY)));
        }
    }

    @Test
    public void additionalPlacementWithXReplicasOnDifferentTest() throws Exception
    {
        /*
         * If we have all nodes in different datacenter (i.e. only one node per datacenter), something like
         * "--x-replicas-on-different dc 2" is expected to fail with a placecount >= 2.
         * However, we had a bug where you have such a RG with "--x-replicas-on-different dc 2", spawn a resource
         * with "--place-count 1" (which is fine), and afterwards increase the --place-count of the RG back to 2.
         * Increasing the --place-count can be fine to get persisted, but it certainly should not automatically
         * spawn a second resource which violates the --x-replicas-on-different constraint
         */
        AutoSelectFilterApi selectFilter = new AutoSelectFilterBuilder()
            .setAdditionalPlaceCount(1)
            .setXReplicasOnDifferentMap(Map.of(UNIQUE_KEY, 2))
            .build();

        SelectionManager selectionManager = new SelectionManager(
            errorReporter,
            selectFilter,
            Collections.singletonList(nodes.get("node-a1-1")),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );
        Set<Autoplacer.StorPoolWithScore> actual = selectionManager.findSelection();
        Assert.assertEquals(0, actual.size());
    }

    @Test
    public void notSelectingIsOnlyLoggedIfEnabled() throws Exception
    {
        ErrorReporter mockedErrorReporter = Mockito.mock(ErrorReporter.class);
        Node deployedNode = nodes.get("node-a1-1");

        SelectionManager selectionManager = new SelectionManager(
            mockedErrorReporter,
            new AutoSelectFilterBuilder().setAdditionalPlaceCount(1).build(),
            Collections.singletonList(deployedNode),
            0,
            0,
            Collections.emptyList(),
            Collections.emptyMap(),
            storPoolWithScores,
            false,
            true,
            BlockSizeConsts.DFLT_PHY_IO_SIZE
        );
        // a storage pool of a node that already has the resource is never allowed
        StorPool notAllowedStorPool = deployedNode.getStorPool(new StorPoolName("pool1"));

        Assert.assertFalse(selectionManager.isAllowed(notAllowedStorPool));
        Assert.assertEquals(1, countLogTrace(mockedErrorReporter));

        selectionManager.setLogNotSelecting(false);
        Assert.assertFalse(selectionManager.isAllowed(notAllowedStorPool));
        Assert.assertEquals("nothing must be logged once it is turned off", 1, countLogTrace(mockedErrorReporter));
    }

    private static long countLogTrace(ErrorReporter mockedErrorReporter)
    {
        return Mockito.mockingDetails(mockedErrorReporter)
            .getInvocations()
            .stream()
            .filter(invocation -> invocation.getMethod().getName().equals("logTrace"))
            .count();
    }
}
