package com.linbit.linstor.api.rest.v1.serializer;

import com.linbit.linstor.api.pojo.StorageRscPojo;
import com.linbit.linstor.layer.LayerIgnoreReason;

import java.util.Collections;
import java.util.EnumSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class JsonResourceLayerTest
{
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void apiToResourceLayerIncludesIgnoreReasonsWhenPresent() throws Exception
    {
        StorageRscPojo storPojo = new StorageRscPojo(
            1,
            Collections.emptyList(),
            "",
            Collections.emptyList(),
            false,
            EnumSet.of(LayerIgnoreReason.DRBD_SKIP_DISK)
        );

        JsonGenTypes.ResourceLayer resourceLayer = Json.apiToResourceLayer(storPojo);

        assertThat(resourceLayer.ignore_reasons).containsExactly("DRBD_SKIP_DISK");
        JsonNode json = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(resourceLayer));
        assertThat(json.get("ignore_reasons").get(0).asText()).isEqualTo("DRBD_SKIP_DISK");
    }

    @Test
    public void apiToResourceLayerOmitsIgnoreReasonsWhenEmpty() throws Exception
    {
        StorageRscPojo storPojo = new StorageRscPojo(
            1,
            Collections.emptyList(),
            "",
            Collections.emptyList(),
            false,
            Collections.emptySet()
        );

        JsonGenTypes.ResourceLayer resourceLayer = Json.apiToResourceLayer(storPojo);

        assertThat(resourceLayer.ignore_reasons).isEmpty();
        JsonNode json = OBJECT_MAPPER.readTree(OBJECT_MAPPER.writeValueAsString(resourceLayer));
        assertThat(json.has("ignore_reasons")).isFalse();
    }
}
