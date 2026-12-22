package com.linbit.linstor.layer.nvme;

import com.linbit.extproc.ExtCmdFactory;
import com.linbit.fsevent.FileSystemWatch;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.layer.storage.DeviceProviderMapper;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.ReadOnlyProps;
import com.linbit.linstor.storage.data.adapter.nvme.NvmeRscData;
import com.linbit.linstor.storage.data.provider.spdk.SpdkData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;

import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class NvmeUtilsSpdkTest
{
    @Test
    public void zeroVolumeNvmeResourceIsNotTreatedAsSpdk()
    {
        NvmeUtils utils = createUtils();

        assertThat(utils.isSpdkResource(emptyNvmeRscData())).isFalse();
    }

    @Test
    public void zeroVolumeSpdkTargetConfiguredCheckDoesNotThrow()
    {
        NvmeUtils utils = createUtils();
        NvmeRscData<Resource> rscData = emptyNvmeRscData();
        when(rscData.isSpdk()).thenReturn(true);

        assertThat(utils.isTargetConfigured(rscData)).isFalse();
    }

    @Test
    public void spdkVolumeResourceIsStillTreatedAsSpdk() throws Exception
    {
        NvmeUtils utils = createUtils();
        NvmeRscData<Resource> rscData = emptyNvmeRscData();
        AbsRscLayerObject<Resource> storage = mockStorageChildWithSpdkVolume();
        Set<AbsRscLayerObject<Resource>> children = new HashSet<>();
        children.add(storage);
        when(rscData.getChildren()).thenReturn(children);

        assertThat(utils.isSpdkResource(rscData)).isTrue();
    }

    private static NvmeUtils createUtils()
    {
        return new NvmeUtils(
            mock(ErrorReporter.class),
            mock(ExtCmdFactory.class),
            mock(ReadOnlyProps.class),
            mock(DeviceProviderMapper.class),
            mock(FileSystemWatch.class)
        );
    }

    @SuppressWarnings("unchecked")
    private static NvmeRscData<Resource> emptyNvmeRscData()
    {
        NvmeRscData<Resource> rscData = mock(NvmeRscData.class);
        when(rscData.getLayerKind()).thenReturn(DeviceLayerKind.NVME);
        when(rscData.getSuffixedResourceName()).thenReturn("fixture-empty-nvme-a");
        when(rscData.getResourceNameSuffix()).thenReturn("");
        when(rscData.getChildren()).thenReturn(Collections.emptySet());
        when(rscData.getVlmLayerObjects()).thenReturn(Collections.emptyMap());
        return rscData;
    }

    @SuppressWarnings("unchecked")
    private static AbsRscLayerObject<Resource> mockStorageChildWithSpdkVolume() throws Exception
    {
        AbsRscLayerObject<Resource> storage = mock(AbsRscLayerObject.class);
        when(storage.getLayerKind()).thenReturn(DeviceLayerKind.STORAGE);
        when(storage.getResourceNameSuffix()).thenReturn("");
        when(storage.getChildren()).thenReturn(Collections.emptySet());
        Map<VolumeNumber, VlmProviderObject<Resource>> vlms = new HashMap<>();
        vlms.put(new VolumeNumber(0), mock(SpdkData.class));
        doReturn(vlms).when(storage).getVlmLayerObjects();
        return storage;
    }
}
