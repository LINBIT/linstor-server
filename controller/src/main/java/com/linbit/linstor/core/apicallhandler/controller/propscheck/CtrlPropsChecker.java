package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.ImplementationError;
import com.linbit.linstor.api.prop.LinStorObject;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.propscon.Props;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Runs the property checks that need more than the whitelist, i.e. checks that look at other properties of the same
 * object or at other objects, or that validate keys of a wildcard namespace the whitelist does not know.
 *
 * <p>The checks run after all changes of a request were applied to the properties. A failed check throws an
 * ApiRcException, which rolls back the changes together with the rest of the transaction.</p>
 *
 * <p>Validators that also trigger actions do not belong here (see CtrlVlmDfnModifyApiCallHandler).</p>
 */
@Singleton
public class CtrlPropsChecker
{
    private final List<PropsCheck> checks;

    @Inject
    public CtrlPropsChecker(
        ConnectionPathsPropsCheck connectionPathsCheckRef,
        PrefNicPropsCheck prefNicCheckRef,
        EbsRemotePropsCheck ebsRemoteCheckRef,
        EbsTagsPropsCheck ebsTagsCheckRef
    )
    {
        checks = Arrays.asList(connectionPathsCheckRef, prefNicCheckRef, ebsRemoteCheckRef, ebsTagsCheckRef);
    }

    /**
     * Returns the namespaces that skip the whitelist check, because a check validates their keys instead.
     */
    public List<String> getWildcardNamespaces(LinStorObject linstorObj)
    {
        List<String> namespaces = new ArrayList<>();
        for (PropsCheck check : checks)
        {
            if (check.getType().appliesTo(linstorObj))
            {
                namespaces.addAll(check.getWildcardNamespaces());
            }
        }
        return namespaces;
    }

    /**
     * Runs the checks that apply to the given object and are affected by the keys that were set or removed in the
     * current transaction (see {@link Props#getDirtyKeys()}).
     */
    public void check(
        PropsCheckTarget target,
        LinStorObject linstorObj,
        Props props
    )
        throws ApiRcException
    {
        PropsCheckContext ctx = new PropsCheckContext(target, linstorObj, props, props.getDirtyKeys());
        for (PropsCheck check : checks)
        {
            PropsCheckType type = check.getType();
            if (type.appliesTo(linstorObj))
            {
                if (type.needsObject() && !target.hasObject)
                {
                    // independent of the changed keys, so every test that sets properties of this object finds it
                    throw new ImplementationError(
                        "Properties of " + linstorObj + " have to be set with a PropsCheckTarget naming the object, " +
                            "otherwise the " + type + " check cannot run"
                    );
                }
                if (check.isAffected(ctx))
                {
                    check.check(ctx);
                }
            }
        }
    }
}
