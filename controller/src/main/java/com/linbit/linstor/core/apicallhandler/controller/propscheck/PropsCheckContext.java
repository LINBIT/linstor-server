package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.linstor.api.prop.LinStorObject;
import com.linbit.linstor.propscon.ReadOnlyProps;

import java.util.Set;

public final class PropsCheckContext
{
    public final PropsCheckTarget target;
    public final LinStorObject linstorObj;
    /** all properties of the object, after the changes were applied */
    public final ReadOnlyProps props;
    /** keys that were set or removed in the current transaction */
    public final Set<String> changedKeys;

    PropsCheckContext(
        PropsCheckTarget targetRef,
        LinStorObject linstorObjRef,
        ReadOnlyProps propsRef,
        Set<String> changedKeysRef
    )
    {
        target = targetRef;
        linstorObj = linstorObjRef;
        props = propsRef;
        changedKeys = changedKeysRef;
    }

    public boolean anyChangedKeyStartsWith(String prefix)
    {
        boolean ret = false;
        for (String key : changedKeys)
        {
            if (key.startsWith(prefix))
            {
                ret = true;
                break;
            }
        }
        return ret;
    }
}
