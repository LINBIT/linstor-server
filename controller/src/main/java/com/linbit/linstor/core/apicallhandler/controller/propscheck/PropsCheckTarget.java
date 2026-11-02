package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.NodeConnection;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceConnection;
import com.linbit.linstor.core.objects.StorPool;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The object whose properties are changed, for the checks that need it.
 */
public final class PropsCheckTarget
{
    final @Nullable Node node;
    final @Nullable StorPool storPool;
    /** both nodes of a node or resource connection, empty otherwise */
    final List<Node> connNodes;
    /** false if the caller did not name the object, so only checks that do not need it can run */
    final boolean hasObject;

    private PropsCheckTarget(
        @Nullable Node nodeRef,
        @Nullable StorPool storPoolRef,
        List<Node> connNodesRef,
        boolean hasObjectRef
    )
    {
        node = nodeRef;
        storPool = storPoolRef;
        connNodes = connNodesRef;
        hasObject = hasObjectRef;
    }

    /**
     * For properties of objects that have no check needing the object itself (see {@link
     * PropsCheckType#needsObject()})
     */
    public static PropsCheckTarget withoutObject()
    {
        return new PropsCheckTarget(
            null,
            null,
            Collections.emptyList(),
            false
        );
    }

    public static PropsCheckTarget forNode(Node nodeRef)
    {
        return new PropsCheckTarget(
            nodeRef,
            null,
            Collections.emptyList(),
            true
        );
    }

    public static PropsCheckTarget forStorPool(StorPool storPoolRef)
    {
        return new PropsCheckTarget(
            storPoolRef.getNode(),
            storPoolRef,
            Collections.emptyList(),
            true
        );
    }

    public static PropsCheckTarget forRsc(Resource rscRef)
    {
        return new PropsCheckTarget(
            rscRef.getNode(),
            null,
            Collections.emptyList(),
            true
        );
    }

    public static PropsCheckTarget forNodeConn(NodeConnection nodeConnRef)
    {
        return new PropsCheckTarget(
            null,
            null,
            Arrays.asList(nodeConnRef.getSourceNode(), nodeConnRef.getTargetNode()),
            true
        );
    }

    public static PropsCheckTarget forRscConn(ResourceConnection rscConnRef)
    {
        return new PropsCheckTarget(
            null,
            null,
            Arrays.asList(rscConnRef.getSourceResource().getNode(), rscConnRef.getTargetResource().getNode()),
            true
        );
    }
}
