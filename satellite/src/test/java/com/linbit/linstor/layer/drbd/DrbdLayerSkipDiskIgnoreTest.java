package com.linbit.linstor.layer.drbd;

import com.linbit.drbd.DrbdVersion;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.devmgr.DeviceHandler;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.ResourceKey;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdEventPublisher;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateStore;
import com.linbit.linstor.layer.drbd.resfiles.DrbdResourceFileUtils;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.layer.drbd.utils.WindowsFirewall;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscDfnData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmDfnData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;

import java.util.Collections;
import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SuppressWarnings("unchecked")
public class DrbdLayerSkipDiskIgnoreTest
{
    private DrbdAdm drbdAdm;
    private DrbdLayer drbdLayer;

    private DrbdRscData<Resource> drbdRscData;
    private DrbdVlmData<Resource> drbdVlmData;
    private AbsRscLayerObject<Resource> dataChild;
    private AbsRscLayerObject<Resource> metaChild;

    @Before
    public void setUp() throws Exception
    {
        drbdAdm = mock(DrbdAdm.class);
        drbdLayer = new DrbdLayer(
            drbdAdm,
            mock(DrbdResourceFileUtils.class),
            mock(DrbdStateStore.class),
            mock(DrbdEventPublisher.class),
            mock(ErrorReporter.class),
            mock(CtrlStltSerializer.class),
            mock(ControllerPeerConnector.class),
            () -> mock(DeviceHandler.class),
            mock(ExtCmdFactory.class),
            mock(StltConfigAccessor.class),
            mock(DrbdVersion.class),
            mock(WindowsFirewall.class)
        );

        ResourceName rscName = new ResourceName("test-rsc");
        VolumeNumber vlmNr = new VolumeNumber(0);

        ResourceDefinition rscDfn = mock(ResourceDefinition.class);
        when(rscDfn.getFlags()).thenReturn(mock(StateFlags.class));
        when(rscDfn.getProps()).thenReturn(mock(Props.class));
        when(rscDfn.streamResource()).thenReturn(java.util.stream.Stream.empty());

        Resource rsc = mock(Resource.class);
        StateFlags<Resource.Flags> rscFlags = mock(StateFlags.class);
        when(rsc.getStateFlags()).thenReturn(rscFlags);
        when(rsc.getProps()).thenReturn(mock(Props.class));
        ResourceKey rscKey = mock(ResourceKey.class);
        when(rscKey.getResourceName()).thenReturn(rscName);
        when(rsc.getKey()).thenReturn(rscKey);
        when(rsc.getResourceDefinition()).thenReturn(rscDfn);
        when(rsc.iterateVolumes()).thenReturn(Collections.emptyIterator());
        when(rsc.isDrbdDiskless()).thenReturn(false);

        DrbdRscDfnData<Resource> drbdRscDfnData = mock(DrbdRscDfnData.class);
        when(drbdRscDfnData.getDrbdRscDataList()).thenReturn(Collections.emptyList());

        drbdRscData = mock(DrbdRscData.class);
        when(drbdRscData.getAbsResource()).thenReturn(rsc);
        when(drbdRscData.getResourceName()).thenReturn(rscName);
        when(drbdRscData.getSuffixedResourceName()).thenReturn("test-rsc");
        when(drbdRscData.getRscDfnLayerObject()).thenReturn(drbdRscDfnData);
        when(drbdRscData.getFlags()).thenReturn(mock(StateFlags.class));
        when(drbdRscData.getNodeId()).thenReturn(new NodeId(0));
        when(drbdRscData.isSkipDiskEnabled(any())).thenReturn(false);

        Volume vlm = mock(Volume.class);
        when(vlm.getFlags()).thenReturn(mock(StateFlags.class));

        drbdVlmData = mock(DrbdVlmData.class);
        when(drbdVlmData.getRscLayerObject()).thenReturn(drbdRscData);
        when(drbdVlmData.getVolume()).thenReturn(vlm);
        when(drbdVlmData.getVlmNr()).thenReturn(vlmNr);
        when(drbdVlmData.getVlmDfnLayerObject()).thenReturn(mock(DrbdVlmDfnData.class));
        when(drbdVlmData.getDataDevice()).thenReturn(null);
        when(drbdVlmData.getMetaDiskPath()).thenReturn(null);

        when(drbdRscData.getVlmLayerObjects()).thenReturn(Map.of(vlmNr, drbdVlmData));

        dataChild = mock(AbsRscLayerObject.class);
        metaChild = mock(AbsRscLayerObject.class);
        when(drbdRscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA)).thenReturn(dataChild);
        when(drbdRscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DRBD_META)).thenReturn(null);
    }

    @Test
    public void skipsCreateMdWhenDataChildIsIgnoredWithoutSkipDiskProp() throws Exception
    {
        when(dataChild.hasAnyPreventExecutionIgnoreReason()).thenReturn(true);

        drbdLayer.processResource(drbdRscData, new ApiCallRcImpl());

        verify(drbdAdm, never()).createMd(any(), anyInt(), anyInt(), anyBoolean(), any());
    }

    @Test
    public void skipsCreateMdWhenMetaChildIsIgnoredForExternalMd() throws Exception
    {
        when(dataChild.hasAnyPreventExecutionIgnoreReason()).thenReturn(false);
        when(drbdRscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DRBD_META)).thenReturn(metaChild);
        when(metaChild.hasAnyPreventExecutionIgnoreReason()).thenReturn(true);
        when(drbdVlmData.isUsingExternalMetaData()).thenReturn(true);
        when(drbdVlmData.getDataDevice()).thenReturn("/dev/drbd-data");

        drbdLayer.processResource(drbdRscData, new ApiCallRcImpl());

        verify(drbdAdm, never()).createMd(any(), anyInt(), anyInt(), anyBoolean(), any());
    }
}
