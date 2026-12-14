package com.linbit.linstor.layer.drbd.helper;

import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer.CtrlStltSerializerBuilder;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.apicallhandler.StltExtToolsChecker;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdConnection;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateStore;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;
import com.linbit.linstor.layer.drbd.drbdstate.NoInitialStateException;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.layer.drbd.utils.MdSuperblockBuffer;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.propscon.ReadOnlyProps;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscDfnData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.testutils.RecordingErrorReporter;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests when {@link DrbdForgetUnknownPeers} runs "forget-peer" and when it keeps or clears
 * {@link DrbdRscData#isRunForgetPeers()}.
 *
 * The superblocks are plain temporary files. "drbdsetup status" is a mocked {@link ExtCmd}.
 */
public class DrbdForgetUnknownPeersTest
{
    private static final String RSC_NAME = "rsc";
    private static final String[] STATUS_CMD = {"drbdsetup", "status", RSC_NAME, "--json"};

    private static final int SUPERBLK_SIZE = 4096;
    // DRBD_MD_MAGIC_09
    private static final int DRBD_MAGIC_ID = 0x8374026D;
    // 7 * u64 + u32 flags in front of the magic
    private static final int MAGIC_OFFSET = 7 * Long.BYTES + Integer.BYTES;
    // 7 * u64 + 12 * u32 + 2 reserved u32 in front of the peer slots
    private static final int PEER_SLOTS_OFFSET = 7 * Long.BYTES + 14 * Integer.BYTES;
    // u64 bitmap_uuid, u64 bitmap_dagtag, u32 flags, s32 bitmap_index, 2 reserved u32
    private static final int PEER_SLOT_SIZE = 2 * Long.BYTES + 4 * Integer.BYTES;
    private static final int PEER_SLOT_FLAGS_OFFSET = 2 * Long.BYTES;

    // MDF_PEER_DEVICE_SEEN | MDF_NODE_EXISTS, with an allocated bitmap
    private static final int FLAGS_DISKFUL_PEER = 0x10010;
    // a former diskless peer leaves only MDF_NODE_EXISTS
    private static final int FLAGS_DISKLESS_PEER = 0x10000;

    private static final int LOCAL_NODE_ID = 0;
    private static final int KNOWN_PEER_NODE_ID = 1;
    private static final int STALE_NODE_ID = 5;
    private static final int STALE_DISKLESS_NODE_ID = 9;
    private static final int DELETING_PEER_NODE_ID = 3;

    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private final RecordingErrorReporter errorReporter = new RecordingErrorReporter("DrbdForgetUnknownPeersTest");
    private StltExtToolsChecker extToolsChecker;
    private DrbdStateStore drbdState;
    private DrbdAdm drbdAdm;
    private ExtCmd extCmd;
    private DrbdRscData<Resource> rscData;
    private DrbdRscDfnData<Resource> rscDfnData;
    private Map<VolumeNumber, DrbdVlmData<Resource>> vlmDataMap;
    private Map<ExtTools, ExtToolsInfo> extTools;
    private List<DrbdRscData<Resource>> rscDataList;
    private ControllerPeerConnector ctrlPeerCon;
    private CtrlStltSerializerBuilder resultBuilder;
    private Peer ctrlPeer;
    private Resource rsc;
    private Props rscDfnProps;

    private DrbdForgetUnknownPeers forgetUnknownPeers;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception
    {
        errorReporter.reset();
        extToolsChecker = Mockito.mock(StltExtToolsChecker.class);
        drbdState = Mockito.mock(DrbdStateStore.class);
        drbdAdm = Mockito.mock(DrbdAdm.class);
        extCmd = Mockito.mock(ExtCmd.class);
        ExtCmdFactory extCmdFactory = Mockito.mock(ExtCmdFactory.class);
        StltConfigAccessor stltCfgAccessor = Mockito.mock(StltConfigAccessor.class);
        rscData = Mockito.mock(DrbdRscData.class);
        rscDfnData = Mockito.mock(DrbdRscDfnData.class);
        vlmDataMap = new TreeMap<>();
        extTools = new HashMap<>();
        ctrlPeerCon = Mockito.mock(ControllerPeerConnector.class);
        CtrlStltSerializer ctrlStltSerializer = Mockito.mock(CtrlStltSerializer.class);
        resultBuilder = Mockito.mock(CtrlStltSerializerBuilder.class, Mockito.RETURNS_SELF);
        ctrlPeer = Mockito.mock(Peer.class);
        Mockito.when(ctrlPeerCon.getControllerPeer()).thenReturn(ctrlPeer);
        Mockito.when(ctrlStltSerializer.onewayBuilder(InternalApiConsts.API_NOTIFY_FORGET_PEERS_RESULT))
            .thenReturn(resultBuilder);

        rsc = mockRsc(false);
        ResourceDefinition rscDfn = Mockito.mock(ResourceDefinition.class);
        rscDfnProps = Mockito.mock(Props.class);
        Mockito.when(rsc.getResourceDefinition()).thenReturn(rscDfn);
        Mockito.when(rscDfn.getProps()).thenReturn(rscDfnProps);

        Mockito.when(extCmdFactory.create()).thenReturn(extCmd);
        Mockito.when(stltCfgAccessor.getReadonlyProps()).thenReturn(Mockito.mock(ReadOnlyProps.class));
        Mockito.when(extToolsChecker.getExternalTools(false)).thenReturn(extTools);

        Mockito.when(rscData.getSuffixedResourceName()).thenReturn(RSC_NAME);
        Mockito.when(rscData.isRunForgetPeers()).thenReturn(true);
        Mockito.when(rscData.getNodeId()).thenReturn(new NodeId(LOCAL_NODE_ID));
        Mockito.when(rscData.getVlmLayerObjects()).thenReturn(vlmDataMap);
        Mockito.when(rscData.getRscDfnLayerObject()).thenReturn(rscDfnData);
        Mockito.when(rscData.getAbsResource()).thenReturn(rsc);

        rscDataList = new ArrayList<>();
        rscDataList.add(rscData);
        addPeer(KNOWN_PEER_NODE_ID, false);
        Mockito.when(rscDfnData.getDrbdRscDataList()).thenReturn(rscDataList);

        drbdKmodVersion(new ExtToolsInfo.Version(9, 3, 5));

        forgetUnknownPeers = new DrbdForgetUnknownPeers(
            errorReporter,
            extToolsChecker,
            drbdState,
            drbdAdm,
            extCmdFactory,
            stltCfgAccessor,
            ctrlPeerCon,
            ctrlStltSerializer
        );
    }

    @Test
    public void forgetsOccupiedSlotsOfUnknownNodeIds() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verifyNoMoreInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
        // events2 already showed the volume as attached
        Mockito.verifyNoInteractions(extCmd);
        assertNoErrorReports();
    }

    @Test
    public void forgetsFormerDisklessPeer() throws Exception
    {
        byte[] superblock = superblock(KNOWN_PEER_NODE_ID);
        putPeerSlot(superblock, STALE_DISKLESS_NODE_ID, FLAGS_DISKLESS_PEER, MdSuperblockBuffer.NO_BITMAP_INDEX);
        addVolume(0, superblock);
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_DISKLESS_NODE_ID);
        Mockito.verifyNoMoreInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void forgetsNodeIdThatOnlyOneVolumeShowsAsOccupied() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID));
        addVolume(1, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE, DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verifyNoMoreInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void readsInternalMetadataFromTheEndOfTheDevice() throws Exception
    {
        File device = tempFolder.newFile();
        byte[] content = new byte[2 * SUPERBLK_SIZE];
        // the first 4k would name a different stale node-id, if they were read as superblock
        System.arraycopy(superblock(STALE_DISKLESS_NODE_ID), 0, content, 0, SUPERBLK_SIZE);
        System.arraycopy(superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID), 0, content, SUPERBLK_SIZE, SUPERBLK_SIZE);
        writeFile(device, content);
        addVolume(0, device.getPath(), false);
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verifyNoMoreInteractions(drbdAdm);
    }

    @Test
    public void onlyKnownNodeIdsOccupied() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verifyNoInteractions(extCmd);
        Mockito.verify(rscData).setRunForgetPeers(false);
        assertNoErrorReports();
    }

    @Test
    public void flagNotSet() throws Exception
    {
        Mockito.when(rscData.isRunForgetPeers()).thenReturn(false);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        // the superblock must not even be read
        Mockito.verify(rscData, Mockito.never()).getVlmLayerObjects();
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
    }

    @Test
    public void skipDiskKeepsFlagAndDoesNotReadTheMetadata() throws Exception
    {
        Mockito.when(rscData.isSkipDiskEnabled(Mockito.any())).thenReturn(true);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).getVlmLayerObjects();
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        assertNoErrorReports();
    }

    @Test
    public void disklessResourceClearsFlagWithoutReading() throws Exception
    {
        Mockito.when(rscData.isDiskless()).thenReturn(true);
        // a diskless resource has volumes, but no device
        addVolume(0, null, false);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
        assertNoErrorReports();
    }

    /**
     * Without the magic of DRBD 9 meta data, the "slots" are random bytes. They must not lead to a forget-peer.
     */
    @Test
    public void superblockWithoutDrbd9MagicKeepsFlag() throws Exception
    {
        byte[] superblock = superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID);
        ByteBuffer.wrap(superblock).putInt(MAGIC_OFFSET, 0);
        addVolume(0, superblock);
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        assertThat(errorReportCount()).isZero();
    }

    @Test
    public void unknownConnectionsAreThoseOfUnknownAndDeletingPeers() throws Exception
    {
        addPeer(DELETING_PEER_NODE_ID, true);
        events2Connections(KNOWN_PEER_NODE_ID, DELETING_PEER_NODE_ID, STALE_NODE_ID);

        assertThat(forgetUnknownPeers.getUnknownConnectedNodeIds(rscData))
            .containsExactlyInAnyOrder(DELETING_PEER_NODE_ID, STALE_NODE_ID);
        Mockito.verifyNoInteractions(drbdAdm);
    }

    @Test
    public void noUnknownConnectionsWithoutDrbdState() throws Exception
    {
        Mockito.when(drbdState.getDrbdResource(RSC_NAME)).thenThrow(new NoInitialStateException("test"));

        assertThat(forgetUnknownPeers.getUnknownConnectedNodeIds(rscData)).isEmpty();
    }

    @Test
    public void unreadableSuperblockKeepsFlag() throws Exception
    {
        addVolume(0, new File(tempFolder.getRoot(), "does-not-exist").getPath(), true);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        assertThat(errorReportCount()).isZero();
    }

    @Test
    public void unknownDevicePathOfDiskfulVolumeKeepsFlag() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        addVolume(1, null, false);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        assertThat(errorReportCount()).isZero();
    }

    @Test
    public void drbd9220SkipsForgetPeerAndClearsFlag() throws Exception
    {
        assertAffectedDrbdVersionSkipsForgetPeer(new ExtToolsInfo.Version(9, 2, 20));
    }

    @Test
    public void drbd934SkipsForgetPeerAndClearsFlag() throws Exception
    {
        assertAffectedDrbdVersionSkipsForgetPeer(new ExtToolsInfo.Version(9, 3, 4));
    }

    @Test
    public void neighborsOfAffectedDrbdVersionsRunForgetPeer() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);
        ExtToolsInfo.Version[] versions = {
            new ExtToolsInfo.Version(9, 2, 19),
            new ExtToolsInfo.Version(9, 2, 21),
            new ExtToolsInfo.Version(9, 3, 3),
            new ExtToolsInfo.Version(9, 3, 5)
        };

        for (ExtToolsInfo.Version version : versions)
        {
            drbdKmodVersion(version);
            forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);
        }

        Mockito.verify(drbdAdm, Mockito.times(versions.length)).forgetPeer(RSC_NAME, STALE_NODE_ID);
    }

    @Test
    public void unknownDrbdVersionSkipsForgetPeerAndClearsFlag() throws Exception
    {
        extTools.clear();
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void events2WithoutResourceFallsBackToDrbdsetupStatus() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        addVolume(1, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        // drbdState knows no resource yet
        drbdsetupStatus(statusJson(device(0, "UpToDate"), device(1, "Inconsistent")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verify(rscData).setRunForgetPeers(false);
        Mockito.verify(extCmd).exec(STATUS_CMD);
        assertNoErrorReports();
    }

    @Test
    public void events2NotAttachedFallsBackToDrbdsetupStatus() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.NEGOTIATING);
        drbdsetupStatus(statusJson(device(0, "Outdated")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void volumeNotAttachedKeepsFlagAndReportsOnce() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        addVolume(1, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "UpToDate"), device(1, "Negotiating")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        Mockito.verify(rscData).setFailedForgetPeerReportId(RecordingErrorReporter.getReportId(0));
        assertThat(errorReportCount()).isEqualTo(1);
        // drbdsetup is asked repeatedly before the helper gives up
        Mockito.verify(extCmd, Mockito.atLeast(2)).exec(STATUS_CMD);
    }

    @Test
    public void volumeMissingInDrbdsetupStatusIsNotAttached() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        addVolume(1, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "UpToDate")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
    }

    @Test
    public void emptyDeviceListIsNotAttached() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson());

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
    }

    @Test
    public void unknownDiskStateIsNotAttached() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "SomeFutureState")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
    }

    @Test
    public void resourceUnknownToDrbdsetupKeepsFlag() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        // output and exit code of "drbdsetup status <unknown resource> --json"
        drbdsetupStatus("[\n]\n", 10);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        // no retries on output that is not understood
        Mockito.verify(extCmd).exec(STATUS_CMD);
    }

    @Test
    public void alreadyReportedFailureProbesOnceAndDoesNotReportAgain() throws Exception
    {
        Mockito.when(rscData.wasFailedForgetPeerAlreadyReported()).thenReturn(true);
        Mockito.when(rscData.getFailedForgetPeerReportId()).thenReturn("EARLIER-REPORT");
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "Attaching")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(extCmd).exec(STATUS_CMD);
        Mockito.verify(rscData, Mockito.never()).setFailedForgetPeerReportId(Mockito.any());
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        assertNoErrorReports();
    }

    @Test
    public void attachedAfterEarlierFailureRunsForgetPeer() throws Exception
    {
        Mockito.when(rscData.wasFailedForgetPeerAlreadyReported()).thenReturn(true);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "UpToDate")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void failedForgetPeerIsReportedAndDoesNotStopTheOthers() throws Exception
    {
        byte[] superblock = superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID);
        putPeerSlot(superblock, STALE_DISKLESS_NODE_ID, FLAGS_DISKLESS_PEER, MdSuperblockBuffer.NO_BITMAP_INDEX);
        addVolume(0, superblock);
        events2DiskStates(DiskState.UP_TO_DATE);
        String[] forgetCmd = {"drbdsetup", "forget-peer", RSC_NAME, Integer.toString(STALE_NODE_ID)};
        Mockito.doThrow(new ExtCmdFailedException(forgetCmd, new OutputData(forgetCmd, new byte[0], new byte[0], 1)))
            .when(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_DISKLESS_NODE_ID);
        assertThat(errorReportCount()).isEqualTo(1);
        // by design there is no retry before the next FullSync
        Mockito.verify(rscData).setRunForgetPeers(false);
    }

    @Test
    public void reportsForgottenNodeIds() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        assertReported(Set.of(STALE_NODE_ID), Set.of());
    }

    @Test
    public void reportsNodeIdAsOccupiedIfForgetPeerFailed() throws Exception
    {
        byte[] superblock = superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID);
        putPeerSlot(superblock, STALE_DISKLESS_NODE_ID, FLAGS_DISKLESS_PEER, MdSuperblockBuffer.NO_BITMAP_INDEX);
        addVolume(0, superblock);
        events2DiskStates(DiskState.UP_TO_DATE);
        String[] forgetCmd = {"drbdsetup", "forget-peer", RSC_NAME, Integer.toString(STALE_NODE_ID)};
        Mockito.doThrow(new ExtCmdFailedException(forgetCmd, new OutputData(forgetCmd, new byte[0], new byte[0], 1)))
            .when(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        assertReported(Set.of(STALE_DISKLESS_NODE_ID), Set.of(STALE_NODE_ID));
    }

    @Test
    public void reportsNodeIdAsOccupiedIfVolumesAreNotAttached() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        drbdsetupStatus(statusJson(device(0, "Negotiating")));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        assertReported(Set.of(), Set.of(STALE_NODE_ID));
    }

    @Test
    public void nothingToForgetIsOnlyReportedIfTheControllerWaitsForIt() throws Exception
    {
        addVolume(0, superblock(KNOWN_PEER_NODE_ID));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);
        Mockito.verifyNoInteractions(ctrlPeer);

        Mockito.when(rscDfnProps.getNamespace(InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET))
            .thenReturn(Mockito.mock(Props.class));
        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);
        assertReported(Set.of(), Set.of());
    }

    @Test
    public void forgetsPeerThatIsBeingDeleted() throws Exception
    {
        addPeer(STALE_NODE_ID, true);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        assertReported(Set.of(STALE_NODE_ID), Set.of());
    }

    /**
     * Copies in a shared storage pool share one node-id.
     */
    @Test
    public void keepsNodeIdOfDeletedPeerThatAnotherPeerStillUses() throws Exception
    {
        addPeer(STALE_NODE_ID, true);
        addPeer(STALE_NODE_ID, false);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verifyNoInteractions(ctrlPeer);
    }

    @Test
    public void withoutControllerPeerNothingIsSent() throws Exception
    {
        Mockito.when(ctrlPeerCon.getControllerPeer()).thenReturn(null);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verify(drbdAdm).forgetPeer(RSC_NAME, STALE_NODE_ID);
        assertNoErrorReports();
    }

    @SuppressWarnings("unchecked")
    private void assertReported(Set<Integer> forgottenRef, Set<Integer> occupiedRef)
    {
        ArgumentCaptor<Collection<Integer>> forgottenCaptor = ArgumentCaptor.forClass(Collection.class);
        ArgumentCaptor<Collection<Integer>> occupiedCaptor = ArgumentCaptor.forClass(Collection.class);
        Mockito.verify(resultBuilder)
            .notifyForgetPeersResult(Mockito.eq(rsc), forgottenCaptor.capture(), occupiedCaptor.capture());
        assertThat(forgottenCaptor.getValue()).containsExactlyInAnyOrderElementsOf(forgottenRef);
        assertThat(occupiedCaptor.getValue()).containsExactlyInAnyOrderElementsOf(occupiedRef);
        Mockito.verify(ctrlPeer)
            .sendMessage(Mockito.any(), Mockito.eq(InternalApiConsts.API_NOTIFY_FORGET_PEERS_RESULT));
    }

    @SuppressWarnings("unchecked")
    private Resource mockRsc(boolean deletingRef)
    {
        Resource ret = Mockito.mock(Resource.class);
        StateFlags<Resource.Flags> flags = Mockito.mock(StateFlags.class);
        Mockito.when(ret.getStateFlags()).thenReturn(flags);
        Mockito.when(flags.isUnset(Resource.Flags.DELETE)).thenReturn(!deletingRef);
        return ret;
    }

    @SuppressWarnings("unchecked")
    private void addPeer(int nodeIdRef, boolean deletingRef) throws Exception
    {
        DrbdRscData<Resource> peerRscData = Mockito.mock(DrbdRscData.class);
        Mockito.when(peerRscData.getNodeId()).thenReturn(new NodeId(nodeIdRef));
        Resource peerRsc = mockRsc(deletingRef);
        Mockito.when(peerRscData.getAbsResource()).thenReturn(peerRsc);
        rscDataList.add(peerRscData);
    }

    private void assertAffectedDrbdVersionSkipsForgetPeer(ExtToolsInfo.Version versionRef) throws Exception
    {
        drbdKmodVersion(versionRef);
        addVolume(0, superblock(KNOWN_PEER_NODE_ID, STALE_NODE_ID));
        events2DiskStates(DiskState.UP_TO_DATE);

        forgetUnknownPeers.forgetUnknownPeersIfNeeded(rscData);

        Mockito.verifyNoInteractions(drbdAdm);
        Mockito.verify(rscData).setRunForgetPeers(false);
        assertReported(Set.of(), Set.of(STALE_NODE_ID));
        assertThat(errorReporter.getWarnings()).hasSize(1);
        assertThat(errorReporter.getWarnings().get(0)).contains("forget-peer");
        assertNoErrorReports();
    }

    private void drbdKmodVersion(ExtToolsInfo.Version versionRef)
    {
        ExtToolsInfo drbdKmod = Mockito.mock(ExtToolsInfo.class);
        Mockito.when(drbdKmod.getVersion()).thenReturn(versionRef);
        extTools.put(ExtTools.DRBD9_KERNEL, drbdKmod);
    }

    /**
     * Adds a volume with external metadata, so that the superblock starts at offset 0 of the file.
     */
    private void addVolume(int vlmNrRef, byte[] superblockRef) throws Exception
    {
        File device = tempFolder.newFile();
        writeFile(device, superblockRef);
        addVolume(vlmNrRef, device.getPath(), true);
    }

    /**
     * Deliberately not {@link java.nio.file.Files#write}: the test files are written by the thread that also runs
     * the O_DIRECT read of the superblock, and the tests should not depend on how the JDK caches its temporary
     * direct buffers per thread.
     */
    private static void writeFile(File fileRef, byte[] contentRef) throws IOException
    {
        try (FileOutputStream out = new FileOutputStream(fileRef))
        {
            out.write(contentRef);
        }
    }

    @SuppressWarnings("unchecked")
    private void addVolume(int vlmNrRef, String devicePathRef, boolean externalMdRef) throws Exception
    {
        DrbdVlmData<Resource> vlmData = Mockito.mock(DrbdVlmData.class);
        Mockito.when(vlmData.getDeviceWithMetadata()).thenReturn(devicePathRef);
        Mockito.when(vlmData.isUsingExternalMetaData()).thenReturn(externalMdRef);
        Mockito.when(vlmData.getIdentifier()).thenReturn(RSC_NAME + "/" + vlmNrRef);
        vlmDataMap.put(new VolumeNumber(vlmNrRef), vlmData);
    }

    /**
     * Lets the events2 tracker know the resource, with one volume per given disk state.
     */
    private void events2Connections(int... peerNodeIdsRef) throws Exception
    {
        DrbdResource drbdRsc = Mockito.mock(DrbdResource.class);
        Map<String, DrbdConnection> connections = new TreeMap<>();
        for (int peerNodeId : peerNodeIdsRef)
        {
            DrbdConnection drbdConnection = Mockito.mock(DrbdConnection.class);
            Mockito.when(drbdConnection.getPeerNodeId()).thenReturn(peerNodeId);
            connections.put("peer" + peerNodeId, drbdConnection);
        }
        Mockito.when(drbdRsc.getConnectionsMap()).thenReturn(connections);
        Mockito.when(drbdState.getDrbdResource(RSC_NAME)).thenReturn(drbdRsc);
    }

    private void events2DiskStates(DiskState... diskStatesRef) throws Exception
    {
        DrbdResource drbdRsc = Mockito.mock(DrbdResource.class);
        for (int vlmNr = 0; vlmNr < diskStatesRef.length; vlmNr++)
        {
            DrbdVolume drbdVlm = Mockito.mock(DrbdVolume.class);
            Mockito.when(drbdVlm.getDiskState()).thenReturn(diskStatesRef[vlmNr]);
            Mockito.when(drbdRsc.getVolume(new VolumeNumber(vlmNr))).thenReturn(drbdVlm);
        }
        Mockito.when(drbdState.getDrbdResource(RSC_NAME)).thenReturn(drbdRsc);
    }

    private void drbdsetupStatus(String stdoutRef) throws Exception
    {
        drbdsetupStatus(stdoutRef, 0);
    }

    private void drbdsetupStatus(String stdoutRef, int exitCodeRef) throws Exception
    {
        OutputData out = new OutputData(
            STATUS_CMD,
            stdoutRef.getBytes(StandardCharsets.UTF_8),
            new byte[0],
            exitCodeRef
        );
        Mockito.doReturn(out).when(extCmd).exec(STATUS_CMD);
    }

    /**
     * Same layout as the output of "drbdsetup status rsc --json" of drbd-utils 9.x, reduced to one connection.
     */
    private static String statusJson(String... devicesRef)
    {
        return """
            [
            {
              "name": "rsc",
              "node-id": 0,
              "role": "Secondary",
              "suspended": false,
              "suspended-user": false,
              "suspended-no-data": false,
              "suspended-fencing": false,
              "suspended-quorum": false,
              "force-io-failures": false,
              "write-ordering": "flush",
              "devices": [
            %s
              ],
              "connections": [
                {
                  "peer-node-id": 1,
                  "name": "peer",
                  "connection-state": "Connected",
                  "congested": false,
                  "peer-role": "Secondary",
                  "peer_devices": [
                    {
                      "volume": 0,
                      "replication-state": "Established",
                      "peer-disk-state": "UpToDate",
                      "peer-client": false,
                      "resync-suspended": "no",
                      "out-of-sync": 0
                    } ]
                } ]
            }
            ]
            """.formatted(String.join(",\n", devicesRef));
    }

    private static String device(int vlmNrRef, String diskStateRef)
    {
        return """
                {
                  "volume": %d,
                  "minor": %d,
                  "disk-state": "%s",
                  "client": false,
                  "open": false,
                  "quorum": true,
                  "size": 1048576,
                  "read": 0,
                  "written": 0,
                  "al-writes": 0,
                  "bm-writes": 0,
                  "upper-pending": 0,
                  "lower-pending": 0
                }""".formatted(vlmNrRef, 1000 + vlmNrRef, diskStateRef);
    }

    /**
     * Builds a v09 superblock where the given node-ids look like diskful peers. All other slots are unused.
     */
    private static byte[] superblock(int... occupiedNodeIdsRef)
    {
        byte[] ret = new byte[SUPERBLK_SIZE];
        ByteBuffer.wrap(ret).putInt(MAGIC_OFFSET, DRBD_MAGIC_ID);
        for (int nodeId = 0; nodeId < MdSuperblockBuffer.PEER_SLOT_COUNT; nodeId++)
        {
            putPeerSlot(ret, nodeId, 0, MdSuperblockBuffer.NO_BITMAP_INDEX);
        }
        int bitmapIdx = 0;
        for (int nodeId : occupiedNodeIdsRef)
        {
            putPeerSlot(ret, nodeId, FLAGS_DISKFUL_PEER, bitmapIdx);
            bitmapIdx++;
        }
        return ret;
    }

    private static void putPeerSlot(byte[] superblockRef, int nodeIdRef, int flagsRef, int bitmapIdxRef)
    {
        ByteBuffer buffer = ByteBuffer.wrap(superblockRef);
        buffer.position(PEER_SLOTS_OFFSET + nodeIdRef * PEER_SLOT_SIZE + PEER_SLOT_FLAGS_OFFSET);
        buffer.putInt(flagsRef);
        buffer.putInt(bitmapIdxRef);
    }

    private long errorReportCount()
    {
        return errorReporter.getReports().size();
    }

    private void assertNoErrorReports()
    {
        assertThat(errorReportCount()).isZero();
    }
}
