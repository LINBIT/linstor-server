package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.linstor.api.prop.LinStorObject;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

public enum PropsCheckType
{
    CONNECTION_PATHS(EnumSet.of(LinStorObject.NODE_CONN, LinStorObject.RSC_CONN), true),
    PREF_NIC(EnumSet.of(LinStorObject.NODE, LinStorObject.STOR_POOL, LinStorObject.RSC), true),
    EBS_REMOTE(EnumSet.of(LinStorObject.STOR_POOL), true),
    EBS_TAGS(
        EnumSet.of(
            LinStorObject.CTRL,
            LinStorObject.NODE,
            LinStorObject.RSC_DFN,
            LinStorObject.VLM_DFN,
            LinStorObject.SNAP_DFN
        ),
        false
    );

    @SuppressWarnings("ImmutableEnumChecker") // set is wrapped with Collections.unmodifiableSet
    private final Set<LinStorObject> objects;
    private final boolean needsObject;

    PropsCheckType(Set<LinStorObject> objectsRef, boolean needsObjectRef)
    {
        objects = Collections.unmodifiableSet(objectsRef);
        needsObject = needsObjectRef;
    }

    /**
     * Fast filter: properties of other objects never need this check
     */
    public boolean appliesTo(LinStorObject linstorObjRef)
    {
        return objects.contains(linstorObjRef);
    }

    /**
     * Whether the check needs the object that owns the properties (see {@link PropsCheckTarget})
     */
    public boolean needsObject()
    {
        return needsObject;
    }
}
