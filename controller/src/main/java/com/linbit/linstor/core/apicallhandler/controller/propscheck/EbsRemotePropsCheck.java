package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.ImplementationError;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.controller.CtrlApiDataLoader;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.remotes.AbsRemote;
import com.linbit.linstor.core.objects.remotes.EbsRemote;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

/**
 * An EBS_INIT storage pool has to name an existing EBS remote.
 */
@Singleton
class EbsRemotePropsCheck implements PropsCheck
{
    private static final String KEY_EBS_REMOTE =
        ApiConsts.NAMESPC_STORAGE_DRIVER + "/" + ApiConsts.NAMESPC_EBS + "/" + ApiConsts.KEY_REMOTE;

    private final CtrlApiDataLoader dataLoader;

    @Inject
    EbsRemotePropsCheck(CtrlApiDataLoader dataLoaderRef)
    {
        dataLoader = dataLoaderRef;
    }

    @Override
    public PropsCheckType getType()
    {
        return PropsCheckType.EBS_REMOTE;
    }

    @Override
    public boolean isAffected(PropsCheckContext ctx)
    {
        @Nullable StorPool storPool = ctx.target.storPool;
        // a missing remote also has to be reported when the pool is created without that key
        return storPool != null && storPool.getDeviceProviderKind() == DeviceProviderKind.EBS_INIT &&
            (ctx.anyChangedKeyStartsWith(KEY_EBS_REMOTE) || getRemoteName(ctx) == null);
    }

    @Override
    public void check(PropsCheckContext ctx) throws ApiRcException
    {
        @Nullable String ebsRemoteName = getRemoteName(ctx);
        if (ebsRemoteName == null || ebsRemoteName.isEmpty())
        {
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(
                    ApiConsts.FAIL_INVLD_PROP,
                    "Invalid EBS remote name: '" + ebsRemoteName + "'"
                )
                    .setSkipErrorReport(true)
                    .build()
            );
        }
        AbsRemote remote = dataLoader.loadRemote(ebsRemoteName);
        if (!(remote instanceof EbsRemote))
        {
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(
                    ApiConsts.FAIL_INVLD_PROP,
                    "Remote '" + ebsRemoteName + "' is not an EBS remote"
                )
                    .setSkipErrorReport(true)
                    .build()
            );
        }
    }

    private static @Nullable String getRemoteName(PropsCheckContext ctx)
    {
        @Nullable String value;
        try
        {
            value = ctx.props.getProp(KEY_EBS_REMOTE);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        return value;
    }
}
