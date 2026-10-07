package com.linbit.linstor.api;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.ApiTestBase;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscCrtApiHelper;
import com.linbit.linstor.core.apicallhandler.controller.CtrlRscDfnApiCallHelper;
import com.linbit.linstor.core.apicallhandler.controller.FreeCapacityFetcher;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.StorPoolName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.StorPoolDefinition;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.satellitestate.SatelliteState;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscDfnObject.TransportType;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertNotNull;

/**
 * Tests the rs-discard-granularity placeholder that {@link CtrlRscCrtApiHelper} sets on the volume definition of a
 * new day0 DRBD volume, and how the auto-managed recompute in {@link CtrlRscDfnApiCallHelper#updateDrbdProps} treats
 * that placeholder.
 */
@SuppressWarnings("checkstyle:magicnumber")
public class RscCrtRsDiscGranApiTest extends ApiTestBase
{
    private static final String NODE_1 = "TestSatellite1";
    private static final String NODE_2 = "TestSatellite2";
    private static final String TEST_RSC_NAME = "TestRsc";
    private static final String THIN_SP = "ThinPool";
    private static final String THICK_SP = "ThickPool";
    private static final String DISKLESS_SP = "DisklessPool";

    private static final String PLACEHOLDER = Long.toString(CtrlRscDfnApiCallHelper.DRBD_RS_DISC_GRAN_MIN);
    private static final long REPORTED_NO_DISCARD = 0;
    private static final long REPORTED_64K = 64 * 1024;

    @Inject
    private CtrlRscCrtApiHelper ctrlRscCrtApiHelper;
    @Inject
    private CtrlRscDfnApiCallHelper ctrlRscDfnApiCallHelper;

    @Bind
    @Mock
    protected FreeCapacityFetcher freeCapacityFetcher;

    @Mock
    protected Peer mockSatellite1;
    @Mock
    protected Peer mockSatellite2;
    @Mock
    protected ExtToolsManager mockExtToolsMgr;

    private final ResourceName testRscName;

    private Node node1;
    private Node node2;
    private ResourceDefinition testRscDfn;
    private VolumeDefinition vlmDfn0;

    public RscCrtRsDiscGranApiTest() throws Exception
    {
        testRscName = new ResourceName(TEST_RSC_NAME);
    }

    @Before
    @Override
    public void setUp() throws Exception
    {
        super.setUp();

        stubSatellitePeer(mockSatellite1, mockExtToolsMgr, new SatelliteState(), true);
        stubSatellitePeer(mockSatellite2, mockExtToolsMgr, new SatelliteState(), true);
        stubAllExtToolsSupported(mockExtToolsMgr);

        node1 = createNode(NODE_1, mockSatellite1);
        node2 = createNode(NODE_2, mockSatellite2);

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

        vlmDfn0 = volumeDefinitionFactory.create(testRscDfn, new VolumeNumber(0), 1000, 100 * 1024L, null);

        ctrlConf.setProp(
            InternalApiConsts.KEY_CLUSTER_LOCAL_ID,
            randomUUID().toString(),
            ApiConsts.NAMESPC_CLUSTER
        );

        leaveScope();

        for (Node node : Arrays.asList(node1, node2))
        {
            createStorPool(node, THIN_SP, DeviceProviderKind.LVM_THIN);
            createStorPool(node, THICK_SP, DeviceProviderKind.LVM);
            createStorPool(node, DISKLESS_SP, DeviceProviderKind.DISKLESS);
        }
    }

    /*
     * placeholder at resource creation
     */

    @Test
    public void thinCreateSetsPlaceholder() throws Exception
    {
        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(PLACEHOLDER);
    }

    @Test
    public void thickLvmCreateDoesNotSetPlaceholder() throws Exception
    {
        createRsc(NODE_1, THICK_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void thickZfsCreateSetsPlaceholder() throws Exception
    {
        // skipInitSync also accepts thick ZFS, so the volume takes part in the day0 injection
        createStorPool(node1, "ZfsPool", DeviceProviderKind.ZFS);
        createRsc(NODE_1, "ZfsPool");

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(PLACEHOLDER);
    }

    @Test
    public void forceInitialSyncDoesNotSetPlaceholder() throws Exception
    {
        enterScope();
        testRscDfn.getProps().setProp(
            InternalApiConsts.KEY_FORCE_INITIAL_SYNC_PERMA,
            ApiConsts.VAL_TRUE,
            ApiConsts.NAMESPC_DRBD_OPTIONS
        );
        leaveScope();

        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void userSetValueOnRscDfnIsNotOverridden() throws Exception
    {
        enterScope();
        testRscDfn.getProps().setProp(CtrlRscDfnApiCallHelper.FULL_KEY_RS_DISC_GRAN, "65536");
        leaveScope();

        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
        assertThat(testRscDfn.getProps().getProp(CtrlRscDfnApiCallHelper.FULL_KEY_RS_DISC_GRAN)).isEqualTo("65536");
    }

    @Test
    public void autoManagingDisabledOnCtrlDoesNotSetPlaceholder() throws Exception
    {
        enterScope();
        ctrlConf.setProp(
            ApiConsts.KEY_DRBD_AUTO_RS_DISCARD_GRANULARITY,
            ApiConsts.VAL_FALSE,
            ApiConsts.NAMESPC_DRBD_OPTIONS
        );
        leaveScope();

        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void drbdInitializedVlmDfnDoesNotSetPlaceholder() throws Exception
    {
        enterScope();
        vlmDfn0.getFlags().enableFlags(VolumeDefinition.Flags.DRBD_INITIALIZED);
        leaveScope();

        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void disklessOnlyDoesNotSetPlaceholder() throws Exception
    {
        createDisklessRsc(NODE_1);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void thinCreateNextToDisklessSetsPlaceholder() throws Exception
    {
        createDisklessRsc(NODE_1);
        createRsc(NODE_2, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(PLACEHOLDER);
    }

    @Test
    public void placeholderIsDecidedPerVolumeDefinition() throws Exception
    {
        enterScope();
        VolumeDefinition vlmDfn1 = volumeDefinitionFactory.create(
            testRscDfn,
            new VolumeNumber(1),
            1001,
            100 * 1024L,
            null
        );
        vlmDfn1.getFlags().enableFlags(VolumeDefinition.Flags.DRBD_INITIALIZED);
        leaveScope();

        createRsc(NODE_1, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(PLACEHOLDER);
        assertThat(getRsDiscGran(vlmDfn1)).isNull();
    }

    @Test
    public void reportedDiscGranPreventsPlaceholderForNewReplica() throws Exception
    {
        createRsc(NODE_1, THIN_SP);
        reportDiscGran(node1, REPORTED_NO_DISCARD);
        recompute();
        assertThat(getRsDiscGran(vlmDfn0)).isNull();

        // node 2 has not reported yet, but node 1 has. A placeholder would undo the removal above
        createRsc(NODE_2, THIN_SP);

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    /*
     * recompute of the auto-managed property
     */

    @Test
    public void recomputeKeepsPlaceholderWithoutReports() throws Exception
    {
        createRsc(NODE_1, THIN_SP);
        createRsc(NODE_2, THIN_SP);

        boolean changed = recompute();

        assertThat(changed).isFalse();
        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(PLACEHOLDER);
    }

    @Test
    public void recomputeRemovesPlaceholderIfAnyPeerReportsNoDiscard() throws Exception
    {
        createRsc(NODE_1, THIN_SP);
        createRsc(NODE_2, THIN_SP);
        reportDiscGran(node1, REPORTED_64K);
        reportDiscGran(node2, REPORTED_NO_DISCARD);

        recompute();

        assertThat(getRsDiscGran(vlmDfn0)).isNull();
    }

    @Test
    public void recomputeReplacesPlaceholderWithReportedValue() throws Exception
    {
        createRsc(NODE_1, THIN_SP);
        createRsc(NODE_2, THIN_SP);
        reportDiscGran(node1, REPORTED_64K);
        // node 2 has not reported yet, the value of node 1 is used

        recompute();

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(Long.toString(REPORTED_64K));
    }

    @Test
    public void recomputeRaisesSmallReportedValueToMinimum() throws Exception
    {
        createRsc(NODE_1, THIN_SP);
        reportDiscGran(node1, 512);

        recompute();

        assertThat(getRsDiscGran(vlmDfn0)).isEqualTo(Long.toString(CtrlRscDfnApiCallHelper.DRBD_RS_DISC_GRAN_MIN));
    }

    /*
     * helpers
     */

    private Node createNode(String nodeNameStr, Peer peer) throws Exception
    {
        NodeName nodeName = new NodeName(nodeNameStr);
        Node node = nodeFactory.create(nodeName, Node.Type.SATELLITE, null);
        node.setPeer(peer);
        nodesMap.put(nodeName, node);
        return node;
    }

    private StorPool createStorPool(Node node, String storPoolNameStr, DeviceProviderKind kind) throws Exception
    {
        enterScope();

        StorPoolName storPoolName = new StorPoolName(storPoolNameStr);
        StorPoolDefinition storPoolDfn = storPoolDfnMap.get(storPoolName);
        if (storPoolDfn == null)
        {
            storPoolDfn = storPoolDefinitionFactory.create(storPoolName);
            storPoolDfnMap.put(storPoolName, storPoolDfn);
        }
        StorPool storPool = storPoolFactory.create(
            node,
            storPoolDfn,
            kind,
            getFreeSpaceMgr(storPoolDfn, node),
            false
        );
        storPool.getFreeSpaceTracker().setCapacityInfo(10_000_000, 10_000_000);

        leaveScope();

        return storPool;
    }

    private void createRsc(String nodeNameStr, String storPoolNameStr) throws Exception
    {
        createRsc(nodeNameStr, 0L, storPoolNameStr);
    }

    private void createDisklessRsc(String nodeNameStr) throws Exception
    {
        createRsc(nodeNameStr, Resource.Flags.DRBD_DISKLESS.flagValue, DISKLESS_SP);
    }

    private void createRsc(String nodeNameStr, long flags, String storPoolNameStr) throws Exception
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

    /**
     * Simulates the satellite of the given node reporting the discard granularity of its backing device for
     * volume 0.
     */
    private void reportDiscGran(Node node, long discGran) throws Exception
    {
        enterScope();

        Resource rsc = node.getResource(testRscName);
        assertNotNull(rsc);
        @Nullable AbsRscLayerObject<Resource> dataChild = rsc.getLayerData()
            .getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
        assertNotNull(dataChild);
        dataChild.getVlmProviderObject(vlmDfn0.getVolumeNumber())
            .setDiscGran(discGran);

        leaveScope();
    }

    private boolean recompute() throws Exception
    {
        enterScope();
        boolean changed = ctrlRscDfnApiCallHelper.updateDrbdProps(testRscDfn);
        leaveScope();
        return changed;
    }

    private @Nullable String getRsDiscGran(VolumeDefinition vlmDfn) throws Exception
    {
        return vlmDfn.getProps().getProp(CtrlRscDfnApiCallHelper.FULL_KEY_RS_DISC_GRAN);
    }
}
