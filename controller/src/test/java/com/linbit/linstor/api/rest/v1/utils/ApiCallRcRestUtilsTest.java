package com.linbit.linstor.api.rest.v1.utils;

import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;

import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class ApiCallRcRestUtilsTest
{
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Test
    public void toResponseWithStatusKeepsTheGivenStatus() throws Exception
    {
        Response response = ApiCallRcRestUtils.toResponseWithStatus(
            ApiCallRcImpl.singleApiCallRc(ApiConsts.FAIL_INVLD_REQUEST, "'nodes' must be a non-empty list"),
            Response.Status.BAD_REQUEST
        );

        assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(response.getMediaType()).isEqualTo(MediaType.APPLICATION_JSON_TYPE);
        assertSingleEntryList(response, ApiConsts.FAIL_INVLD_REQUEST, "'nodes' must be a non-empty list");
    }

    @Test
    public void toResponseDerivesTheStatusOfErrors() throws Exception
    {
        Response failed = ApiCallRcRestUtils.toResponse(
            ApiCallRcImpl.singleApiCallRc(ApiConsts.FAIL_INVLD_REQUEST, "failed"),
            Response.Status.CREATED
        );
        assertThat(failed.getStatus()).isEqualTo(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
        assertSingleEntryList(failed, ApiConsts.FAIL_INVLD_REQUEST, "failed");

        Response notFound = ApiCallRcRestUtils.toResponse(
            ApiCallRcImpl.singleApiCallRc(ApiConsts.FAIL_NOT_FOUND_RSC_DFN, "not found"),
            Response.Status.CREATED
        );
        assertThat(notFound.getStatus()).isEqualTo(Response.Status.NOT_FOUND.getStatusCode());
        assertSingleEntryList(notFound, ApiConsts.FAIL_NOT_FOUND_RSC_DFN, "not found");

        Response created = ApiCallRcRestUtils.toResponse(
            ApiCallRcImpl.singleApiCallRc(ApiConsts.CREATED | ApiConsts.MASK_RSC_DFN, "created"),
            Response.Status.CREATED
        );
        assertThat(created.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }

    private static void assertSingleEntryList(Response response, long expectedRetCode, String expectedMessage)
        throws Exception
    {
        JsonNode body = OBJECT_MAPPER.readTree((String) response.getEntity());
        assertThat(body.isArray()).isTrue();
        assertThat(body).hasSize(1);
        assertThat(body.get(0).get("ret_code").asLong()).isEqualTo(expectedRetCode);
        assertThat(body.get(0).get("message").asText()).isEqualTo(expectedMessage);
    }
}
