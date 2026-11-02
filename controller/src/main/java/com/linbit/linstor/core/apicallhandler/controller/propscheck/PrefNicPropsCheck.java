package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.ImplementationError;
import com.linbit.InvalidNameException;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.identifier.NetInterfaceName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.propscon.InvalidKeyException;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.Arrays;
import java.util.List;

/**
 * The preferred network interfaces and the DRBD outside address have to name an existing network interface of the
 * node.
 */
@Singleton
class PrefNicPropsCheck implements PropsCheck
{
    private static final String KEY_OUTSIDE_ADDRESS =
        ApiConsts.NAMESPC_LINSTOR_DRBD + "/" + ApiConsts.KEY_DRBD_OUTSIDE_ADDRESS;
    private static final List<String> KEYS = Arrays.asList(
        ApiConsts.KEY_STOR_POOL_PREF_NIC,
        ApiConsts.NAMESPC_NVME + "/" + ApiConsts.KEY_PREF_NIC,
        KEY_OUTSIDE_ADDRESS
    );

    @Inject
    PrefNicPropsCheck()
    {
    }

    @Override
    public PropsCheckType getType()
    {
        return PropsCheckType.PREF_NIC;
    }

    @Override
    public boolean isAffected(PropsCheckContext ctx)
    {
        boolean affected = false;
        for (String key : KEYS)
        {
            if (ctx.changedKeys.contains(key))
            {
                affected = true;
                break;
            }
        }
        return affected;
    }

    @Override
    public void check(PropsCheckContext ctx) throws ApiRcException
    {
        Node node = ctx.target.node;
        for (String key : KEYS)
        {
            if (ctx.changedKeys.contains(key))
            {
                @Nullable String netIfName = getProp(ctx, key);
                // an empty outside address resets it to the default network interface
                boolean allowEmpty = key.equals(KEY_OUTSIDE_ADDRESS);
                if (netIfName != null && !(netIfName.isEmpty() && allowEmpty) && !netIfExists(node, netIfName))
                {
                    throw new ApiRcException(
                        ApiCallRcImpl.entryBuilder(
                            ApiConsts.MASK_ERROR | ctx.linstorObj.apiMask | ApiConsts.FAIL_INVLD_PROP,
                            "The network interface '" + netIfName + "' of node '" + node.getName() +
                                "' does not exist!"
                        )
                            .setSkipErrorReport(true)
                            .build()
                    );
                }
            }
        }
    }

    private static @Nullable String getProp(PropsCheckContext ctx, String key)
    {
        @Nullable String value;
        try
        {
            value = ctx.props.getProp(key);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        return value;
    }

    private static boolean netIfExists(Node node, String netIfName)
    {
        boolean exists;
        try
        {
            exists = node.getNetInterface(new NetInterfaceName(netIfName)) != null;
        }
        catch (InvalidNameException ignored)
        {
            exists = false;
        }
        return exists;
    }
}
