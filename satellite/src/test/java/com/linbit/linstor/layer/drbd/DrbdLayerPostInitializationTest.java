package com.linbit.linstor.layer.drbd;

import com.linbit.drbd.DrbdVersion;
import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.identifier.NodeName;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdEventPublisher;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateStore;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;
import com.linbit.linstor.layer.drbd.resfiles.DrbdResourceFileUtils;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.layer.drbd.utils.WindowsFirewall;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * The initial replica reports its volumes initialized only after the file system exists: once the controller sets
 * {@code DRBD_INITIALIZED}, post-initialization is never run again for the volume, so reporting it earlier leaves a
 * failed mkfs without a retry.
 */
@SuppressWarnings("unchecked")
public class DrbdLayerPostInitializationTest
{
    private static final String DEVICE = "/dev/drbd1000";

    private DrbdStateStore drbdState;
    private ControllerPeerConnector ctrlPeerConnector;
    private ExtCmd extCmd;
    private DrbdLayer drbdLayer;
    private DrbdRscData<Resource> drbdRscData;

    @Before
    public void setUp() throws Exception
    {
        drbdState = mock(DrbdStateStore.class);
        ctrlPeerConnector = mock(ControllerPeerConnector.class, RETURNS_DEEP_STUBS);
        extCmd = mock(ExtCmd.class);
        ExtCmdFactory extCmdFactory = mock(ExtCmdFactory.class);
        when(extCmdFactory.create()).thenReturn(extCmd);
        drbdLayer = new DrbdLayer(
            mock(DrbdAdm.class),
            mock(DrbdResourceFileUtils.class),
            drbdState,
            mock(DrbdEventPublisher.class),
            mock(ErrorReporter.class),
            mock(CtrlStltSerializer.class, RETURNS_DEEP_STUBS),
            ctrlPeerConnector,
            () -> null,
            extCmdFactory,
            mock(StltConfigAccessor.class),
            mock(DrbdVersion.class),
            mock(WindowsFirewall.class)
        );

        VolumeNumber vlmNr = new VolumeNumber(0);
        Props rscProps = mock(Props.class);
        when(rscProps.getProp(ApiConsts.KEY_FS_TYPE, ApiConsts.NAMESPC_FILESYSTEM)).thenReturn("ext4");
        Props emptyProps = mock(Props.class);
        ResourceGroup rscGrp = mock(ResourceGroup.class);
        when(rscGrp.getProps()).thenReturn(emptyProps);
        when(rscGrp.getVolumeGroupProps(vlmNr)).thenReturn(emptyProps);
        ResourceDefinition rscDfn = mock(ResourceDefinition.class);
        when(rscDfn.getProps()).thenReturn(emptyProps);
        when(rscDfn.getResourceGroup()).thenReturn(rscGrp);

        Props vlmDfnProps = mock(Props.class);
        when(vlmDfnProps.getProp(InternalApiConsts.KEY_LINSTOR_DRBD_INITIAL_UPTODATE_ON)).thenReturn("node0");
        VolumeDefinition vlmDfn = mock(VolumeDefinition.class);
        when(vlmDfn.getProps()).thenReturn(vlmDfnProps);
        when(vlmDfn.getVolumeNumber()).thenReturn(vlmNr);
        when(vlmDfn.getFlags()).thenReturn(mock(StateFlags.class));

        Volume vlm = mock(Volume.class);
        when(vlm.getFlags()).thenReturn(mock(StateFlags.class));
        when(vlm.getVolumeDefinition()).thenReturn(vlmDfn);
        when(vlm.getResourceDefinition()).thenReturn(rscDfn);

        drbdRscData = mock(DrbdRscData.class);
        DrbdVlmData<Resource> drbdVlmData = mock(DrbdVlmData.class);
        when(drbdVlmData.getVlmNr()).thenReturn(vlmNr);
        doReturn(vlm).when(drbdVlmData).getVolume();
        when(drbdVlmData.getRscLayerObject()).thenReturn(drbdRscData);
        when(drbdVlmData.checkFileSystem()).thenReturn(true);
        when(drbdVlmData.getDevicePath()).thenReturn(DEVICE);

        Resource rsc = mock(Resource.class);
        when(rsc.getProps()).thenReturn(rscProps);
        when(rsc.getResourceDefinition()).thenReturn(rscDfn);
        doReturn(drbdRscData).when(rsc).getLayerData();

        doReturn(Map.of(vlmNr, drbdVlmData)).when(drbdRscData).getVlmLayerObjects();
        doReturn(drbdVlmData).when(drbdRscData).getVlmProviderObject(vlmNr);
        when(drbdRscData.getAbsResource()).thenReturn(rsc);
        when(drbdRscData.getNodeName()).thenReturn(new NodeName("node0"));
        when(drbdRscData.getResourceName()).thenReturn(new ResourceName("rsc"));
        when(drbdRscData.getSuffixedResourceName()).thenReturn("rsc");
    }

    private void localDiskState(DiskState diskState) throws Exception
    {
        DrbdVolume drbdVlm = mock(DrbdVolume.class);
        when(drbdVlm.getDiskState()).thenReturn(diskState);
        DrbdResource drbdRsc = mock(DrbdResource.class);
        when(drbdRsc.getVolumesMap()).thenReturn(Map.of(new VolumeNumber(0), drbdVlm));
        when(drbdState.getDrbdResource("rsc")).thenReturn(drbdRsc);
    }

    private void blkidReports(String output) throws Exception
    {
        when(extCmd.exec("blkid", "-o", "export", DEVICE)).thenReturn(
            new OutputData(new String[] {"blkid"}, output.getBytes(StandardCharsets.UTF_8), new byte[0], 0)
        );
    }

    @Test
    public void deviceNotReadyLeavesVolumeUninitialized() throws Exception
    {
        // a diskful volume that is not attached yet
        localDiskState(DiskState.DISKLESS);

        assertThatThrownBy(() -> drbdLayer.runPostInitializationIfNeeded(drbdRscData))
            .isInstanceOf(StorageException.class);

        verifyNoInteractions(ctrlPeerConnector);
    }

    @Test
    public void failedMkfsLeavesVolumeUninitialized() throws Exception
    {
        localDiskState(DiskState.UP_TO_DATE);
        when(drbdRscData.isPrimary()).thenReturn(true);
        when(extCmd.exec("blkid", "-o", "export", DEVICE)).thenThrow(new IOException("blkid failed"));

        assertThatThrownBy(() -> drbdLayer.runPostInitializationIfNeeded(drbdRscData))
            .isInstanceOf(StorageException.class);

        verifyNoInteractions(ctrlPeerConnector);
    }

    @Test
    public void existingFileSystemReportsVolumeInitialized() throws Exception
    {
        localDiskState(DiskState.UP_TO_DATE);
        when(drbdRscData.isPrimary()).thenReturn(true);
        blkidReports("TYPE=ext4\n");

        drbdLayer.runPostInitializationIfNeeded(drbdRscData);

        verify(ctrlPeerConnector.getControllerPeer())
            .sendMessage(any(), eq(InternalApiConsts.API_NOTIFY_DRBD_SET_VLM_UP_TO_DATE));
    }
}
