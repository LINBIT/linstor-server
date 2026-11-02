package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.linstor.core.apicallhandler.response.ApiRcException;

import java.util.Collections;
import java.util.List;

interface PropsCheck
{
    PropsCheckType getType();

    /**
     * Namespaces (ending with "/") whose keys are not known to the whitelist, but are validated by this check
     * instead.
     */
    default List<String> getWildcardNamespaces()
    {
        return Collections.emptyList();
    }

    /**
     * Returns true if the changes described by the context can violate this check.
     */
    boolean isAffected(PropsCheckContext ctx);

    /**
     * Throws an ApiRcException if the properties of the context are not valid. The properties already contain all
     * changes, so the exception has to roll back the transaction.
     */
    void check(PropsCheckContext ctx) throws ApiRcException;
}
