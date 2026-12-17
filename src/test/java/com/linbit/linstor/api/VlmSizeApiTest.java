package com.linbit.linstor.api;

import com.linbit.linstor.api.pojo.VlmPojo;
import com.linbit.linstor.api.rest.v1.serializer.Json;
import com.linbit.linstor.api.rest.v1.serializer.JsonGenTypes;
import com.linbit.linstor.core.apis.VolumeApi;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.layer.LayerPayload;
import com.linbit.linstor.security.GenericDbBase;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;

import java.util.Collections;
import java.util.List;
import java.util.Optional;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Sizes of a volume as returned by the resource / volume list APIs.
 */
public class VlmSizeApiTest extends GenericDbBase
{
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String NODE_NAME = "node";
    private static final String RSC_NAME = "rsc";
    private static final String SP_NAME = "pool";
    private static final int VLM_NR = 0;

    private static final long VLM_DFN_SIZE = 10L * 1024L;
    private static final long VLM_DFN_SIZE_RESIZED = 20L * 1024L;
    private static final long ALLOCATED_SIZE = 4L * 1024L;
    private static final long USABLE_SIZE = 12L * 1024L;

    @Before
    public void setUp() throws Exception
    {
        setUpAndEnterScope();
    }

    @Test
    public void volumeReturnsTheSizeOfItsVolumeDefinition() throws Exception
    {
        Volume vlm = createVolume();

        VolumeApi vlmApi = vlm.getApiData(ALLOCATED_SIZE);
        assertThat(vlmApi.getVlmDfnSize()).contains(VLM_DFN_SIZE);

        JsonGenTypes.Volume vlmJson = Json.apiToVolume(vlmApi);
        assertThat(vlmJson.definition_size_kib).isEqualTo(VLM_DFN_SIZE);
        assertThat(vlmJson.allocated_size_kib).isEqualTo(ALLOCATED_SIZE);
        assertThat(toJsonNode(vlmJson).get("definition_size_kib").asLong()).isEqualTo(VLM_DFN_SIZE);
    }

    @Test
    public void volumeFollowsAResizeOfItsVolumeDefinition() throws Exception
    {
        Volume vlm = createVolume();

        vlm.getVolumeDefinition().setVolumeSize(VLM_DFN_SIZE_RESIZED);

        assertThat(Json.apiToVolume(vlm.getApiData(null)).definition_size_kib).isEqualTo(VLM_DFN_SIZE_RESIZED);
    }

    @Test
    public void volumeReturnsItsUsableSizeOnceReported() throws Exception
    {
        Volume vlm = createVolume();

        JsonGenTypes.Volume unreported = Json.apiToVolume(vlm.getApiData(null));
        assertThat(unreported.usable_size_kib).isNull();
        assertThat(toJsonNode(unreported).has("usable_size_kib")).isFalse();

        vlm.setUsableSize(USABLE_SIZE);

        JsonGenTypes.Volume reported = Json.apiToVolume(vlm.getApiData(null));
        assertThat(reported.usable_size_kib).isEqualTo(USABLE_SIZE);
        assertThat(toJsonNode(reported).get("usable_size_kib").asLong()).isEqualTo(USABLE_SIZE);
    }

    @Test
    public void unknownVolumeDefinitionSizeIsOmitted() throws Exception
    {
        VolumeApi vlmApi = new VlmPojo(
            java.util.UUID.randomUUID(),
            java.util.UUID.randomUUID(),
            null,
            VLM_NR,
            0,
            Collections.emptyMap(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Collections.emptyList(),
            SP_NAME,
            DeviceProviderKind.LVM,
            null
        );

        JsonGenTypes.Volume vlmJson = Json.apiToVolume(vlmApi);
        assertThat(vlmJson.definition_size_kib).isNull();
        assertThat(toJsonNode(vlmJson).has("definition_size_kib")).isFalse();
    }

    private Volume createVolume() throws Exception
    {
        nodeTestFactory.builder(NODE_NAME).build();
        resourceTestFactory.builder(NODE_NAME, RSC_NAME)
            .setLayerStack(List.of(DeviceLayerKind.STORAGE))
            .build();
        StorPool storPool = storPoolTestFactory.builder(NODE_NAME, SP_NAME)
            .setDriverKind(DeviceProviderKind.LVM)
            .build();
        volumeDefinitionTestFactory.builder(RSC_NAME)
            .setVlmNr(VLM_NR)
            .setSize(VLM_DFN_SIZE)
            .build();
        LayerPayload payload = new LayerPayload();
        payload.putStorageVlmPayload("", VLM_NR, storPool);
        return volumeTestFactory.builder(NODE_NAME, RSC_NAME, VLM_NR)
            .setLayerPayload(payload)
            .build();
    }

    private static JsonNode toJsonNode(JsonGenTypes.Volume vlmJson) throws Exception
    {
        return OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(vlmJson));
    }
}
