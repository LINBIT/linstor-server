package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.ImplementationError;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.SharedResourceManager;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.apicallhandler.response.ApiRcException;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.NodeConnection;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceConnection;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.repository.SystemConfRepository;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.satellitestate.SatelliteResourceState;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.locks.LockGuard;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.google.common.base.Splitter;

/**
 * Shared logic of "make-available --auto-manage-dual-primary" and "unmake-available": determining the
 * live-migration source, computing effective DRBD net options and setting/reverting the dual-primary
 * properties (allow-two-primaries, protocol C) including the internal marker props on the rsc-dfn.
 */
@Singleton
public class CtrlRscLiveMigrateHelper
{
    private static final String KEY_ALLOW_TWO_PRIMARIES = "allow-two-primaries";
    private static final String KEY_PROTOCOL = "protocol";
    private static final String PROTOCOL_C = "C";
    private static final String VALUE_YES = "yes";

    private final SystemConfRepository systemConfRepository;
    private final CtrlRscConnectionHelper rscConnHelper;
    private final SharedResourceManager sharedRscMgr;

    @Inject
    public CtrlRscLiveMigrateHelper(
        SystemConfRepository systemConfRepositoryRef,
        CtrlRscConnectionHelper rscConnHelperRef,
        SharedResourceManager sharedRscMgrRef
    )
    {
        systemConfRepository = systemConfRepositoryRef;
        rscConnHelper = rscConnHelperRef;
        sharedRscMgr = sharedRscMgrRef;
    }

    /**
     * Whether the resource's data lives in a shared storage pool, including pools whose locks are
     * managed externally (e.g. lvmlockd) instead of by LINSTOR.
     */
    public boolean hasSharedStorPool(Resource rsc)
    {
        boolean shared = false;
        for (StorPool sp : LayerVlmUtils.getStorPools(rsc))
        {
            if (sp.isShared())
            {
                shared = true;
                break;
            }
        }
        return shared;
    }

    /**
     * Determines the live-migration source resource: the resource currently reported as in-use (primary)
     * by its satellite.
     *
     * @return the in-use resource the live migration to the given target node starts from. Returns null
     *     if there is no live migration to prepare, which is the case if the resource is not in use on
     *     any node at all or if the resource is already in use on the target node itself; the caller is
     *     expected to perform a plain make-available then. Especially not being in use anywhere is
     *     deliberately not an error, so that clients that cannot tell a live-migration attach from a
     *     plain attach (e.g. Proxmox) can always set auto_manage_dual_primary.
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_EXISTS_LIVE_MIGRATE} if another migration (different
     *     source/target pair) is already prepared or the resource is in use on multiple unrelated nodes
     */
    public @Nullable Resource findMigrationSource(ResourceDefinition rscDfn, String tgtNodeNameRef)
    {
        List<Resource> inUseRscs = getInUseResources(rscDfn);
        @Nullable String markerSrc = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE);
        @Nullable String markerTgt = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE);

        @Nullable Resource srcRsc;
        if (inUseRscs.isEmpty())
        {
            // no in-use resource means no live migration is in progress, so there is nothing to
            // prepare and the call degrades to a plain make-available
            srcRsc = null;
        }
        else if (inUseRscs.size() == 1)
        {
            srcRsc = inUseRscs.get(0);
            String srcNodeName = srcRsc.getNode().getName().displayValue;
            if (markerSrc != null && markerTgt != null &&
                !(equalsNodeName(markerSrc, srcNodeName) && equalsNodeName(markerTgt, tgtNodeNameRef)))
            {
                throw failConflictingMigration(rscDfn, markerSrc, markerTgt);
            }
            if (equalsNodeName(srcNodeName, tgtNodeNameRef))
            {
                // resource is already in use on the target node, nothing to prepare
                srcRsc = null;
            }
        }
        else
        {
            /*
             * in use on multiple nodes: only allowed as idempotent re-apply while the prepared migration
             * (marker source/target pair) is running
             */
            srcRsc = null;
            boolean validReapply = markerSrc != null && markerTgt != null &&
                equalsNodeName(markerTgt, tgtNodeNameRef) && inUseRscs.size() == 2;
            if (validReapply)
            {
                for (Resource inUseRsc : inUseRscs)
                {
                    String inUseNodeName = inUseRsc.getNode().getName().displayValue;
                    if (equalsNodeName(inUseNodeName, markerSrc))
                    {
                        srcRsc = inUseRsc;
                    }
                    else if (!equalsNodeName(inUseNodeName, markerTgt))
                    {
                        validReapply = false;
                    }
                }
            }
            if (!validReapply || srcRsc == null)
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_EXISTS_LIVE_MIGRATE,
                        "Resource '" + rscDfn.getName().displayValue + "' is in use on multiple nodes"
                    )
                        .setCause("The live-migration source cannot be determined.")
                        .setSkipErrorReport(true)
                        .build()
                );
            }
        }
        return srcRsc;
    }

    /**
     * Verifies that the resource of the given migration source supports being active on two nodes of a
     * shared storage pool at once. The source's data must live in a shared storage pool: the caller
     * finds it via {@link SharedResourceManager}, i.e. as the active copy of the shared data the
     * migration target reuses. Note that none of the checks restricts the conflicting operation
     * itself - e.g. any number of concurrent clones of the source may run, they only delay opening
     * the dual-active window until they finish.
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_INVLD_LAYER_STACK} if the source resource uses DRBD,
     *     {@link ApiConsts#FAIL_INVLD_PROVIDER} if an externally locked storage pool's provider cannot
     *     activate volumes with shared locks,
     *     {@link ApiConsts#FAIL_EXISTS_SNAPSHOT} if snapshots of the resource or its shared data exist,
     *     {@link ApiConsts#FAIL_IN_USE} if the resource is currently being cloned or one of its volumes
     *     is being resized
     */
    public void ensureSharedDualActiveSupported(Resource srcRsc)
    {
        if (!sharedRscMgr.isBackedBySharedStorPool(srcRsc))
        {
            throw new ImplementationError(
                "Dual-active checked for resource without shared storage pool: " + srcRsc
            );
        }
        ResourceDefinition rscDfn = srcRsc.getResourceDefinition();
        if (srcRsc.hasDrbd())
        {
            throw new ApiRcException(
                ApiCallRcImpl.simpleEntry(
                    ApiConsts.FAIL_INVLD_LAYER_STACK,
                    "Activating resource '" + rscDfn.getName().displayValue +
                        "' on two nodes of a shared storage pool is not possible with DRBD",
                    true
                )
            );
        }
        for (StorPool sp : LayerVlmUtils.getStorPools(srcRsc))
        {
            if (sp.isExternalLocking() && !sp.getDeviceProviderKind().isSharedVolumeSupported())
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_INVLD_PROVIDER,
                        "Storage pool '" + sp.getName().displayValue + "' of provider kind '" +
                            sp.getDeviceProviderKind().name() + "' cannot activate volumes with a shared lock"
                    )
                        .setCause(
                            "Activating the resource on two nodes of an externally locked storage pool " +
                                "requires the backing volumes to support shared locks."
                        )
                        .setSkipErrorReport(true)
                        .build()
                );
            }
        }
        for (SnapshotDefinition snapDfn : rscDfn.getSnapshotDfns())
        {
            // the snapshot data lives once on the shared pool, so snapshots forbid the dual-active
            // window even if the migration source is missing the per-node snapshot objects. This includes the
            // source snapshot of a running clone (CF_<hash of the target name>).
            if (snapDfn.getSnapshot(srcRsc.getNode().getName()) != null ||
                sharedRscMgr.findSnapshotOnSharedSp(snapDfn, srcRsc) != null)
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_EXISTS_SNAPSHOT,
                        "Resource '" + rscDfn.getName().displayValue + "' still has snapshot '" +
                            snapDfn.getName().displayValue + "'"
                    )
                        .setCause(
                            "Activating a shared resource on two nodes is not supported while " +
                                "snapshots of the resource or its shared data exist."
                        )
                        .setCorrection("Delete the snapshots first.")
                        .setSkipErrorReport(true)
                        .build()
                );
            }
        }
        // the counterpart of VolumeDefinitionResizeCheckUtils#ensureSharedDataNotActiveOnMultipleNodes,
        // which refuses a resize while the dual-active window is already open
        Iterator<VolumeDefinition> vlmDfnIt = rscDfn.iterateVolumeDfn();
        while (vlmDfnIt.hasNext())
        {
            VolumeDefinition vlmDfn = vlmDfnIt.next();
            if (vlmDfn.getFlags().isSet(VolumeDefinition.Flags.RESIZE))
            {
                throw new ApiRcException(
                    ApiCallRcImpl.entryBuilder(
                        ApiConsts.FAIL_IN_USE,
                        "Volume definition " + vlmDfn.getVolumeNumber() + " of resource '" +
                            rscDfn.getName().displayValue + "' is currently being resized"
                    )
                        .setCause(
                            "Activating a shared resource on two nodes is not supported while one of " +
                                "its volumes is being resized."
                        )
                        .setCorrection("Wait for the resize to finish.")
                        .setSkipErrorReport(true)
                        .build()
                );
            }
        }
    }

    /**
     * Sets allow-two-primaries (and protocol C where the effective protocol differs) for the given
     * source/target pair, plus the internal marker props on the rsc-dfn. The props are set per
     * resource-connection: on the connection between source and target, or, if both resources are DRBD
     * diskless, on each migrating node's connections to the diskful peers,
     * since no connection section is generated between two diskless resources. Connections between
     * non-migrating nodes (e.g. a DRBD Proxy connection with protocol A) are never touched.
     * Caller must commit and update the satellites of the rsc-dfn afterwards.
     */
    public ApiCallRcImpl setDualPrimaryProps(Resource srcRsc, Resource tgtRsc)
    {
        ApiCallRcImpl responses = new ApiCallRcImpl();
        ResourceDefinition rscDfn = srcRsc.getResourceDefinition();
        String rscNameStr = rscDfn.getName().displayValue;
        String srcNodeNameStr = srcRsc.getNode().getName().displayValue;
        String tgtNodeNameStr = tgtRsc.getNode().getName().displayValue;

        // a re-apply of an already prepared migration finds the connection protocols already set to C,
        // so the recorded entries with their original protocols must win over freshly computed ones,
        // and entries of peers that are no longer diskful stay recorded for the cleanup
        Map<String, String> connSpecs = new LinkedHashMap<>();
        @Nullable String prevMarker = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_CONNS);
        if (prevMarker != null)
        {
            for (String spec : Splitter.on(' ').omitEmptyStrings().split(prevMarker))
            {
                connSpecs.put(connPartOf(spec), spec);
            }
        }

        String scopeDescr;
        if (srcRsc.isDrbdDiskless() && tgtRsc.isDrbdDiskless())
        {
            Iterator<Resource> rscIt = rscDfn.iterateResource();
            while (rscIt.hasNext())
            {
                Resource peerRsc = rscIt.next();
                // the peers the satellite writes a connection section for: DrbdResourceFileUtils drops inactive
                // peers and ConfFileBuilder deleted and diskless ones
                if (!peerRsc.getStateFlags().isSomeSet(Resource.Flags.DELETE, Resource.Flags.INACTIVE) &&
                    !peerRsc.disklessForDrbdPeers())
                {
                    // a migrating node in the middle of a toggle-disk is a diskful peer of the other one, but
                    // never of itself
                    if (!peerRsc.equals(srcRsc))
                    {
                        putConnSpec(connSpecs, setDualPrimaryConnProps(srcRsc, peerRsc, responses));
                    }
                    if (!peerRsc.equals(tgtRsc))
                    {
                        putConnSpec(connSpecs, setDualPrimaryConnProps(tgtRsc, peerRsc, responses));
                    }
                }
            }
            scopeDescr = "the connections of nodes '" + srcNodeNameStr + "' and '" + tgtNodeNameStr +
                "' to the diskful peers of resource '" + rscNameStr + "'";
        }
        else
        {
            putConnSpec(connSpecs, setDualPrimaryConnProps(srcRsc, tgtRsc, responses));
            scopeDescr = connDescr(srcNodeNameStr, tgtNodeNameStr, rscNameStr);
        }

        if (connSpecs.isEmpty())
        {
            // without a diskful peer there is no connection to set the props on
            // and nothing that would need a revert
            responses.addEntry(
                "Resource '" + rscNameStr + "' has no diskful peers, no dual-primary preparation possible",
                ApiConsts.MASK_INFO
            );
        }
        else
        {
            Props rscDfnProps = rscDfn.getProps();
            setProp(
                rscDfnProps,
                InternalApiConsts.KEY_LIVE_MIGRATE_CONNS,
                String.join(" ", connSpecs.values()),
                InternalApiConsts.NAMESPC_LIVE_MIGRATE
            );
            setProp(
                rscDfnProps,
                InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE,
                srcNodeNameStr,
                InternalApiConsts.NAMESPC_LIVE_MIGRATE
            );
            setProp(
                rscDfnProps,
                InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE,
                tgtNodeNameStr,
                InternalApiConsts.NAMESPC_LIVE_MIGRATE
            );
            responses.addEntry(
                "Enabled allow-two-primaries on " + scopeDescr + " for the live migration from node '" +
                    srcNodeNameStr + "' to node '" + tgtNodeNameStr + "'. Revert with unmake-available.",
                ApiConsts.MASK_INFO
            );
        }
        return responses;
    }

    /**
     * Marks the INACTIVE resource on the given node as the target of a live migration in a shared storage pool
     * with external locking. The source's satellite only shares its LV locks with active legs and this marked
     * target, so the marker has to reach the satellites before the target is activated. Removed by
     * {@link #cleanupDualPrimaryProps}. Caller must commit and update the satellites of the rsc-dfn afterwards.
     */
    public void setSharedTargetMarker(ResourceDefinition rscDfn, Node tgtNode)
    {
        setProp(
            rscDfn.getProps(),
            InternalApiConsts.KEY_LIVE_MIGRATE_SHARED_TARGET_NODE,
            tgtNode.getName().displayValue,
            InternalApiConsts.NAMESPC_LIVE_MIGRATE
        );
    }

    /**
     * Sets allow-two-primaries on the resource-connection between the two given resources, and
     * protocol C if their effective protocol differs, saving a protocol previously set on the
     * connection in the returned entry.
     *
     * @return the connection's entry for {@link InternalApiConsts#KEY_LIVE_MIGRATE_CONNS}
     */
    private String setDualPrimaryConnProps(Resource rscA, Resource rscB, ApiCallRcImpl responses)
    {
        String nodeAStr = rscA.getNode().getName().displayValue;
        String nodeBStr = rscB.getNode().getName().displayValue;
        String rscNameStr = rscA.getResourceDefinition().getName().displayValue;
        ResourceConnection rscConn = rscConnHelper.loadOrCreateRscConn(null, nodeAStr, nodeBStr, rscNameStr);
        Props connProps = rscConn.getProps();

        String spec = nodeAStr + "/" + nodeBStr;
        String effectiveProtocol = getEffectiveProtocol(rscA, rscB);
        if (!PROTOCOL_C.equalsIgnoreCase(effectiveProtocol))
        {
            @Nullable String prevExplicit = getProp(connProps, KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
            setProp(connProps, KEY_PROTOCOL, PROTOCOL_C, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
            spec += ":" +
                (prevExplicit == null ? InternalApiConsts.LIVE_MIGRATE_PROTOCOL_UNSET : prevExplicit);
            responses.addEntry(
                "DRBD protocol temporarily changed from '" + effectiveProtocol + "' to 'C' on " +
                    connDescr(nodeAStr, nodeBStr, rscNameStr),
                ApiConsts.MASK_INFO
            );
        }
        setProp(connProps, KEY_ALLOW_TWO_PRIMARIES, VALUE_YES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        return spec;
    }

    /** records the entry unless its connection is already recorded, see {@link #setDualPrimaryProps} */
    private static void putConnSpec(Map<String, String> connSpecs, String spec)
    {
        connSpecs.putIfAbsent(connPartOf(spec), spec);
    }

    /** the "nodeA/nodeB" part of a {@link InternalApiConsts#KEY_LIVE_MIGRATE_CONNS} entry */
    private static String connPartOf(String spec)
    {
        int colonIdx = spec.indexOf(':');
        return colonIdx == -1 ? spec : spec.substring(0, colonIdx);
    }

    private static String connDescr(String nodeAStr, String nodeBStr, String rscNameStr)
    {
        return "resource connection between nodes '" + nodeAStr + "' and '" + nodeBStr + "' of resource '" +
            rscNameStr + "'";
    }

    /**
     * Unconditionally removes allow-two-primaries (from the rsc-dfn, from all resource-connections of the
     * given resource, from the marker-recorded source/target connection and from the connections recorded
     * in the {@link InternalApiConsts#KEY_LIVE_MIGRATE_CONNS} marker), restores the protocols recorded by
     * make-available and removes the internal live-migrate marker props.
     * Caller must commit and update the satellites of the rsc-dfn afterwards.
     *
     * @return true if any property was changed, so the satellites need to be updated
     */
    public boolean cleanupDualPrimaryProps(ResourceDefinition rscDfn, @Nullable Resource rsc, ApiCallRcImpl responses)
    {
        boolean changed = false;
        Props rscDfnProps = rscDfn.getProps();
        String rscNameStr = rscDfn.getName().displayValue;

        @Nullable String markerSrc = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE);
        @Nullable String markerTgt = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE);
        @Nullable ResourceConnection markerRscConn = null;
        if (markerSrc != null && markerTgt != null)
        {
            markerRscConn = rscConnHelper.loadRscConnOrNull(markerSrc, markerTgt, rscNameStr);
        }

        changed |= removeProp(rscDfnProps, KEY_ALLOW_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        if (rsc != null)
        {
            for (ResourceConnection rscConn : rsc.getAbsResourceConnections())
            {
                changed |= removeProp(rscConn.getProps(), KEY_ALLOW_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
            }
        }
        if (markerRscConn != null)
        {
            changed |= removeProp(
                markerRscConn.getProps(),
                KEY_ALLOW_TWO_PRIMARIES,
                ApiConsts.NAMESPC_DRBD_NET_OPTIONS
            );
        }

        // connections recorded by make-available (each migrating node to its diskful peers when both
        // migration nodes are diskless, the source/target connection otherwise)
        @Nullable String connsMarker = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_CONNS);
        if (connsMarker != null)
        {
            for (String spec : Splitter.on(' ').omitEmptyStrings().split(connsMarker))
            {
                changed |= cleanupDualPrimaryConnProps(spec, rscDfn, responses);
            }
        }

        // markers written by a 1.35.x controller, kept so its prepared migrations stay revertible
        @Nullable String protocolSetOn = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_PROTOCOL_SET_ON);
        @Nullable String prevProtocol = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_PREV_PROTOCOL);
        if (protocolSetOn != null)
        {
            @Nullable Props protocolProps = null;
            String protocolScopeDescr = "resource-definition '" + rscNameStr + "'";
            if (InternalApiConsts.SET_ON_RSC_DFN.equals(protocolSetOn))
            {
                protocolProps = rscDfnProps;
            }
            else if (markerRscConn != null)
            {
                // if the connection is already gone its props died with it, nothing to restore
                protocolProps = markerRscConn.getProps();
                protocolScopeDescr = connDescr(
                    markerRscConn.getSourceResource().getNode().getName().displayValue,
                    markerRscConn.getTargetResource().getNode().getName().displayValue,
                    rscNameStr
                );
            }
            if (protocolProps != null)
            {
                if (prevProtocol != null)
                {
                    setProp(protocolProps, KEY_PROTOCOL, prevProtocol, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
                    addProtocolRestoredEntry(responses, protocolScopeDescr, prevProtocol);
                }
                else
                {
                    removeProp(protocolProps, KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
                }
                changed = true;
            }
        }

        try
        {
            changed |= rscDfnProps.removeNamespace(InternalApiConsts.NAMESPC_LIVE_MIGRATE);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
        return changed;
    }

    /**
     * Reverts one {@link InternalApiConsts#KEY_LIVE_MIGRATE_CONNS} entry: removes allow-two-primaries
     * from the recorded connection and restores or removes its protocol according to the entry's tag.
     */
    private boolean cleanupDualPrimaryConnProps(String spec, ResourceDefinition rscDfn, ApiCallRcImpl responses)
    {
        boolean changed = false;
        String rscNameStr = rscDfn.getName().displayValue;
        String connPart = connPartOf(spec);
        @Nullable String protocolTag = connPart.equals(spec) ? null : spec.substring(connPart.length() + 1);
        int slashIdx = connPart.indexOf('/');
        if (slashIdx != -1)
        {
            String nodeAStr = connPart.substring(0, slashIdx);
            String nodeBStr = connPart.substring(slashIdx + 1);
            @Nullable ResourceConnection rscConn = rscConnHelper.loadRscConnOrNull(nodeAStr, nodeBStr, rscNameStr);
            // if the connection is already gone its props died with it, nothing to revert
            if (rscConn != null)
            {
                Props connProps = rscConn.getProps();
                changed = removeProp(connProps, KEY_ALLOW_TWO_PRIMARIES, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
                if (protocolTag != null)
                {
                    if (InternalApiConsts.LIVE_MIGRATE_PROTOCOL_UNSET.equals(protocolTag))
                    {
                        changed |= removeProp(connProps, KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
                    }
                    else
                    {
                        setProp(connProps, KEY_PROTOCOL, protocolTag, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
                        addProtocolRestoredEntry(responses, connDescr(nodeAStr, nodeBStr, rscNameStr), protocolTag);
                        changed = true;
                    }
                }
            }
        }
        return changed;
    }

    private static void addProtocolRestoredEntry(ApiCallRcImpl responses, String scopeDescr, String protocol)
    {
        responses.addEntry(
            "DRBD protocol restored to '" + protocol + "' on " + scopeDescr,
            ApiConsts.MASK_INFO
        );
    }

    /**
     * The effective DRBD protocol between the two given resources, mirroring the priority order of the
     * satellite's ConfFileBuilder: rsc-conn, rsc-dfn, node-conn, rsc-grp, controller.
     */
    public String getEffectiveProtocol(Resource srcRsc, Resource tgtRsc)
    {
        PriorityProps prioProps = new PriorityProps();
        @Nullable ResourceConnection rscConn = srcRsc.getAbsResourceConnection(tgtRsc);
        if (rscConn != null)
        {
            prioProps.addProps(rscConn.getProps());
        }
        ResourceDefinition rscDfn = srcRsc.getResourceDefinition();
        prioProps.addProps(rscDfn.getProps());
        @Nullable NodeConnection nodeConn = srcRsc.getNode().getNodeConnection(tgtRsc.getNode());
        if (nodeConn != null)
        {
            prioProps.addProps(nodeConn.getProps());
        }
        prioProps.addProps(
            rscDfn.getResourceGroup().getProps(),
            systemConfRepository.getStltConfForView(),
            systemConfRepository.getCtrlConfForView()
        );
        @Nullable String protocol;
        try
        {
            protocol = prioProps.getProp(KEY_PROTOCOL, ApiConsts.NAMESPC_DRBD_NET_OPTIONS);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        return protocol == null ? PROTOCOL_C : protocol;
    }

    public @Nullable String getMarker(ResourceDefinition rscDfn, String key)
    {
        return getProp(rscDfn.getProps(), key, InternalApiConsts.NAMESPC_LIVE_MIGRATE);
    }

    private List<Resource> getInUseResources(ResourceDefinition rscDfn)
    {
        List<Resource> inUseRscs = new ArrayList<>();
        Iterator<Resource> rscIt = rscDfn.iterateResource();
        while (rscIt.hasNext())
        {
            Resource rsc = rscIt.next();
            if (isInUse(rsc))
            {
                inUseRscs.add(rsc);
            }
        }
        return inUseRscs;
    }

    /**
     * Whether the resource is Primary on its node. Deliberately not {@link SatelliteResourceState#isInUseOrOpen()}:
     * a live migration is defined by which nodes are Primary, a device that is merely opened (e.g. read-only)
     * on a Secondary is neither a migration source nor a target.
     */
    private boolean isInUse(Resource rsc)
    {
        @Nullable Boolean inUse = null;
        Node node = rsc.getNode();
        @Nullable Peer peer = node.getPeer();
        if (peer != null)
        {
            try (LockGuard ignored = LockGuard.createLocked(peer.getSatelliteStateLock().readLock()))
            {
                inUse = peer.getSatelliteState().getFromResource(
                    rsc.getResourceDefinition().getName(),
                    SatelliteResourceState::isInUse
                );
            }
        }
        return inUse != null && inUse;
    }

    /**
     * Checks the markers again in the transaction that sets the props, since a concurrent call for another target
     * can have prepared its migration after {@link #findMigrationSource} ran.
     *
     * @return whether this source/target pair is already prepared, so the caller re-applies it
     *
     * @throws ApiRcException {@link ApiConsts#FAIL_EXISTS_LIVE_MIGRATE} if another migration is prepared
     */
    public boolean ensureNoOtherMigrationPrepared(
        ResourceDefinition rscDfn,
        String srcNodeNameRef,
        String tgtNodeNameRef
    )
    {
        @Nullable String markerSrc = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_SOURCE_NODE);
        @Nullable String markerTgt = getMarker(rscDfn, InternalApiConsts.KEY_LIVE_MIGRATE_TARGET_NODE);
        boolean samePair = markerSrc != null && markerTgt != null &&
            equalsNodeName(markerSrc, srcNodeNameRef) && equalsNodeName(markerTgt, tgtNodeNameRef);
        if (markerSrc != null && markerTgt != null && !samePair)
        {
            throw failConflictingMigration(rscDfn, markerSrc, markerTgt);
        }
        return samePair;
    }

    private ApiRcException failConflictingMigration(
        ResourceDefinition rscDfn,
        String markerSrc,
        String markerTgt
    )
    {
        return new ApiRcException(
            ApiCallRcImpl.entryBuilder(
                ApiConsts.FAIL_EXISTS_LIVE_MIGRATE,
                "A live migration of resource '" + rscDfn.getName().displayValue + "' from node '" +
                    markerSrc + "' to node '" + markerTgt + "' is already prepared"
            )
                .setCorrection(
                    "Finish that migration and revert it with 'unmake-available " + markerSrc + " " +
                        rscDfn.getName().displayValue + "' first."
                )
                .setSkipErrorReport(true)
                .build()
        );
    }

    private static boolean equalsNodeName(String nodeNameA, String nodeNameB)
    {
        return nodeNameA.equalsIgnoreCase(nodeNameB);
    }

    private static @Nullable String getProp(Props props, String key, String namespace)
    {
        try
        {
            return props.getProp(key, namespace);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    private static void setProp(Props props, String key, String value, String namespace)
    {
        try
        {
            props.setProp(key, value, namespace);
        }
        catch (InvalidKeyException | InvalidValueException exc)
        {
            throw new ImplementationError(exc);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
    }

    private static boolean removeProp(Props props, String key, String namespace)
    {
        try
        {
            return props.removeProp(key, namespace) != null;
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
    }
}
