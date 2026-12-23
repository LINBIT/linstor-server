package com.linbit.linstor.storage.utils;

import com.linbit.extproc.ExtCmd;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertThrows;

public class MkfsUtilsTest
{
    private static final String DEVICE = "/dev/drbd1000";

    private ExtCmdFactory extCmdFactory;
    private ExtCmd extCmd;
    private Resource rsc;
    private VlmProviderObject<Resource> vlmData;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception
    {
        extCmd = Mockito.mock(ExtCmd.class);
        extCmdFactory = Mockito.mock(ExtCmdFactory.class);
        Mockito.when(extCmdFactory.create()).thenReturn(extCmd);

        VolumeNumber vlmNr = new VolumeNumber(0);
        Props rscProps = Mockito.mock(Props.class);
        Mockito.when(rscProps.getProp(ApiConsts.KEY_FS_TYPE, ApiConsts.NAMESPC_FILESYSTEM))
            .thenReturn(ApiConsts.VAL_FS_TYPE_EXT4);
        Props emptyProps = Mockito.mock(Props.class);

        ResourceGroup rscGrp = Mockito.mock(ResourceGroup.class);
        Mockito.when(rscGrp.getProps()).thenReturn(emptyProps);
        Mockito.when(rscGrp.getVolumeGroupProps(vlmNr)).thenReturn(emptyProps);
        ResourceDefinition rscDfn = Mockito.mock(ResourceDefinition.class);
        Mockito.when(rscDfn.getProps()).thenReturn(emptyProps);
        Mockito.when(rscDfn.getResourceGroup()).thenReturn(rscGrp);
        VolumeDefinition vlmDfn = Mockito.mock(VolumeDefinition.class);
        Mockito.when(vlmDfn.getProps()).thenReturn(emptyProps);
        Mockito.when(vlmDfn.getVolumeNumber()).thenReturn(vlmNr);

        StateFlags<Volume.Flags> vlmFlags = Mockito.mock(StateFlags.class);
        Volume vlm = Mockito.mock(Volume.class);
        Mockito.when(vlm.getFlags()).thenReturn(vlmFlags);
        Mockito.when(vlm.getVolumeDefinition()).thenReturn(vlmDfn);
        Mockito.when(vlm.getResourceDefinition()).thenReturn(rscDfn);

        vlmData = Mockito.mock(VlmProviderObject.class);
        Mockito.when(vlmData.checkFileSystem()).thenReturn(true);
        Mockito.when(vlmData.getVolume()).thenReturn(vlm);
        Mockito.when(vlmData.getDevicePath()).thenReturn(DEVICE);

        Map<VolumeNumber, VlmProviderObject<Resource>> vlmMap = new TreeMap<>();
        vlmMap.put(vlmNr, vlmData);
        AbsRscLayerObject<Resource> rscData = Mockito.mock(AbsRscLayerObject.class);
        Mockito.doReturn(vlmMap).when(rscData).getVlmLayerObjects();
        Mockito.when(rscData.getVlmProviderObject(vlmNr)).thenReturn(vlmData);

        rsc = Mockito.mock(Resource.class);
        Mockito.when(rsc.getProps()).thenReturn(rscProps);
        Mockito.when(rsc.getLayerData()).thenReturn(rscData);
        Mockito.when(rsc.getResourceDefinition()).thenReturn(rscDfn);
    }

    @Test
    public void failedProbeKeepsVolumeMarked() throws Exception
    {
        Mockito.when(extCmd.exec("blkid", "-o", "export", DEVICE)).thenThrow(new IOException("blkid failed"));

        assertThrows(
            StorageException.class,
            () -> MkfsUtils.makeFileSystemOnMarked(Mockito.mock(ErrorReporter.class), extCmdFactory, rsc)
        );

        Mockito.verify(vlmData, Mockito.never()).disableCheckFileSystem();
    }

    @Test
    public void existingFileSystemUnmarksVolume() throws Exception
    {
        Mockito.when(extCmd.exec("blkid", "-o", "export", DEVICE)).thenReturn(
            new OutputData(
                new String[] {"blkid"},
                "TYPE=ext4\n".getBytes(StandardCharsets.UTF_8),
                new byte[0],
                0
            )
        );

        MkfsUtils.makeFileSystemOnMarked(Mockito.mock(ErrorReporter.class), extCmdFactory, rsc);

        Mockito.verify(vlmData).disableCheckFileSystem();
    }
}
