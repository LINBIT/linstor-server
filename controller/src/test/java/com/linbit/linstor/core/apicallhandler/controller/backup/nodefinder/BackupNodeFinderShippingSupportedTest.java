package com.linbit.linstor.core.apicallhandler.controller.backup.nodefinder;

import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.core.apicallhandler.controller.CtrlApiDataLoader;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.repository.SystemConfRepositoryImpl;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.utils.externaltools.ExtToolsManager;

import java.util.List;

import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Which "timeout" implementations {@link BackupNodeFinder#backupShippingSupported} accepts on a satellite.
 */
@SuppressWarnings("unchecked")
public class BackupNodeFinderShippingSupportedTest
{
    private ExtToolsManager extToolsManager;
    private Resource rsc;
    private BackupNodeFinder backupNodeFinder;

    @Before
    public void setUp() throws Exception
    {
        extToolsManager = new ExtToolsManager();
        Peer peer = mock(Peer.class);
        when(peer.getExtToolsManager()).thenReturn(extToolsManager);
        Node node = mock(Node.class);
        when(node.getPeer()).thenReturn(peer);

        // a ZFS backed resource: needs nothing but "timeout" for the shipping
        VolumeNumber vlmNr = new VolumeNumber(0);
        StorPool storPool = mock(StorPool.class);
        when(storPool.getDeviceProviderKind()).thenReturn(DeviceProviderKind.ZFS);
        VlmProviderObject<Resource> storageVlmData = mock(VlmProviderObject.class);
        when(storageVlmData.getStorPool()).thenReturn(storPool);
        AbsRscLayerObject<Resource> storageRscData = mock(AbsRscLayerObject.class);
        when(storageRscData.getLayerKind()).thenReturn(DeviceLayerKind.STORAGE);
        when(storageRscData.getResourceNameSuffix()).thenReturn("");
        doReturn(storageVlmData).when(storageRscData).getVlmProviderObject(vlmNr);

        rsc = mock(Resource.class);
        Volume vlm = mock(Volume.class);
        when(vlm.getVolumeNumber()).thenReturn(vlmNr);
        when(vlm.getAbsResource()).thenReturn(rsc);
        when(rsc.getNode()).thenReturn(node);
        when(rsc.getLayerData()).thenReturn(storageRscData);
        when(rsc.iterateVolumes()).thenAnswer(ignored -> List.of(vlm).iterator());

        backupNodeFinder = new BackupNodeFinder(mock(CtrlApiDataLoader.class), mock(SystemConfRepositoryImpl.class));
    }

    private ApiCallRcImpl shippingSupportedWith(ExtToolsInfo coreutilsInfo)
    {
        extToolsManager.updateExternalToolsInfo(List.of(coreutilsInfo));
        return backupNodeFinder.backupShippingSupported(rsc);
    }

    @Test
    public void gnuTimeoutIsAccepted()
    {
        ApiCallRcImpl errors = shippingSupportedWith(
            new ExtToolsInfo(ExtTools.COREUTILS_LINUX, true, 9, 7, null, List.of())
        );

        assertThat(errors).isEmpty();
    }

    @Test
    public void uutilsTimeoutIsAccepted()
    {
        // the version numbers of the uutils coreutils (e.g. 0.10.0 on Ubuntu 26.04) are unrelated to the GNU ones
        ApiCallRcImpl errors = shippingSupportedWith(
            new ExtToolsInfo(ExtTools.COREUTILS_LINUX, true, 0, 10, null, List.of())
        );

        assertThat(errors).isEmpty();
    }

    @Test
    public void missingTimeoutIsRejected()
    {
        ApiCallRcImpl errors = shippingSupportedWith(
            new ExtToolsInfo(ExtTools.COREUTILS_LINUX, false, null, null, null, List.of("command not found"))
        );

        assertThat(errors.hasErrors()).isTrue();
        assertThat(errors.get(0).getMessage()).contains("timeout from coreutils");
    }
}
