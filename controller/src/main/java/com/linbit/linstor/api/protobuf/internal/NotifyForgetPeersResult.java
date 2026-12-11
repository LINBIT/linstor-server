package com.linbit.linstor.api.protobuf.internal;

import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.api.ApiCallReactive;
import com.linbit.linstor.api.protobuf.ProtobufApiCall;
import com.linbit.linstor.core.apicallhandler.controller.helpers.CtrlDrbdNodeIdHelper;
import com.linbit.linstor.proto.javainternal.s2c.MsgIntForgetPeersResultOuterClass.MsgIntForgetPeersResult;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.io.InputStream;

import reactor.core.publisher.Flux;

@ProtobufApiCall(
    name = InternalApiConsts.API_NOTIFY_FORGET_PEERS_RESULT,
    description = "Called by the satellite to report which DRBD node-ids of a resource it has forgotten " +
        "and which it could not forget"
)
@Singleton
public class NotifyForgetPeersResult implements ApiCallReactive
{
    private final CtrlDrbdNodeIdHelper nodeIdHelper;

    @Inject
    public NotifyForgetPeersResult(CtrlDrbdNodeIdHelper nodeIdHelperRef)
    {
        nodeIdHelper = nodeIdHelperRef;
    }

    @Override
    public Flux<byte[]> executeReactive(InputStream msgDataIn) throws IOException
    {
        MsgIntForgetPeersResult msg = MsgIntForgetPeersResult.parseDelimitedFrom(msgDataIn);
        return nodeIdHelper.forgetPeersResult(
            msg.getResourceName(),
            msg.getForgottenNodeIdsList(),
            msg.getOccupiedNodeIdsList()
        ).thenMany(Flux.empty());
    }
}
