package com.linbit.linstor.core.apicallhandler.controller.propscheck;

import com.linbit.InvalidNameException;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.identifier.NetInterfaceName;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.propscon.ReadOnlyProps;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Every connection path ("Paths/&lt;path&gt;/&lt;node&gt;" = network interface) needs exactly one entry for each of
 * the two nodes of the connection, otherwise the satellite cannot render it.
 */
@Singleton
class ConnectionPathsPropsCheck implements PropsCheck
{
    private static final String PATHS_PREFIX = ApiConsts.NAMESPC_CONNECTION_PATHS + ReadOnlyProps.PATH_SEPARATOR;
    private static final String PATTERN_PATH_PATH_NAME = "pathname";
    private static final String PATTERN_PATH_NODE_NAME = "nodename";
    private static final Pattern PATTERN_PATH = Pattern.compile(
        "^" + PATHS_PREFIX + "(?<" + PATTERN_PATH_PATH_NAME + ">[^/]+)/(?<" + PATTERN_PATH_NODE_NAME + ">[^/]+)$"
    );

    @Inject
    ConnectionPathsPropsCheck()
    {
    }

    @Override
    public PropsCheckType getType()
    {
        return PropsCheckType.CONNECTION_PATHS;
    }

    @Override
    public boolean isAffected(PropsCheckContext ctx)
    {
        return ctx.anyChangedKeyStartsWith(PATHS_PREFIX);
    }

    @Override
    public void check(PropsCheckContext ctx) throws ApiRcException
    {
        Node node1 = ctx.target.connNodes.get(0);
        Node node2 = ctx.target.connNodes.get(1);

        Map<String, Set<String>> nodeNamesByPath = new TreeMap<>();
        for (Entry<String, String> entry : ctx.props.map().entrySet())
        {
            String key = entry.getKey();
            if (key.startsWith(PATHS_PREFIX))
            {
                Matcher matcher = PATTERN_PATH.matcher(key);
                if (!matcher.find())
                {
                    throw new ApiRcException(
                        ApiCallRcImpl.entryBuilder(ApiConsts.FAIL_INVLD_PROP, "Connection path property invalid.")
                            .setCause("The key '" + key + "' is invalid.")
                            .setSkipErrorReport(true)
                            .build()
                    );
                }
                String nodeName = matcher.group(PATTERN_PATH_NODE_NAME);
                Node node = getNode(nodeName, node1, node2);
                if (ctx.changedKeys.contains(key))
                {
                    ensureNetIfExists(node, entry.getValue());
                }
                nodeNamesByPath.computeIfAbsent(
                    matcher.group(PATTERN_PATH_PATH_NAME),
                    ignored -> new TreeSet<>(String.CASE_INSENSITIVE_ORDER)
                ).add(nodeName);
            }
        }

        for (Entry<String, Set<String>> path : nodeNamesByPath.entrySet())
        {
            if (path.getValue().size() != 2)
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(ApiConsts.FAIL_INVLD_PROP, "Connection path incomplete.")
                        .setCause(
                            String.format(
                                "The connection path '%s' has to name a network interface for both nodes " +
                                    "'%s' and '%s'.",
                                path.getKey(),
                                node1.getName().displayValue,
                                node2.getName().displayValue
                            )
                        )
                        .setCorrection("Set or delete the entries of both nodes of the path together.")
                        .setSkipErrorReport(true)
                        .build()
                );
            }
        }
    }

    private Node getNode(String nodeName, Node node1, Node node2)
    {
        Node node;
        if (node1.getName().value.equalsIgnoreCase(nodeName))
        {
            node = node1;
        }
        else if (node2.getName().value.equalsIgnoreCase(nodeName))
        {
            node = node2;
        }
        else
        {
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(ApiConsts.FAIL_INVLD_PROP, "Connection path node unknown.")
                    .setCause("The node name '" + nodeName + "' is unknown.")
                    .setSkipErrorReport(true)
                    .build()
            );
        }
        return node;
    }

    private void ensureNetIfExists(Node node, String netIfName)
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
        if (!exists)
        {
            throw new ApiRcException(
                ApiCallRcImpl.entryBuilder(ApiConsts.FAIL_INVLD_PROP, "NetInterface for node unknown.")
                    .setCause(
                        String.format(
                            "The Netinterface '%s' is not known for node '%s'",
                            netIfName,
                            node.getName().displayValue
                        )
                    )
                    .setSkipErrorReport(true)
                    .build()
            );
        }
    }
}
