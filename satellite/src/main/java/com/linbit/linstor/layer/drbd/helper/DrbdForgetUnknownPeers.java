package com.linbit.linstor.layer.drbd.helper;

import com.linbit.ChildProcessTimeoutException;
import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.apicallhandler.StltExtToolsChecker;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdConnection;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateStore;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;
import com.linbit.linstor.layer.drbd.drbdstate.NoInitialStateException;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.layer.drbd.utils.MdSuperblockBuffer;
import com.linbit.linstor.layer.drbd.utils.MdSuperblockBuffer.PeerSlot;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.netcom.Peer;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;
import com.linbit.linstor.storage.kinds.ExtTools;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.kinds.ExtToolsInfo.Version;
import com.linbit.timer.Delay;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

@Singleton
public class DrbdForgetUnknownPeers
{
    private static final ExtToolsInfo.Version DRBD_KMOD_9_2_20 = new ExtToolsInfo.Version(9, 2, 20);
    private static final ExtToolsInfo.Version DRBD_KMOD_9_3_4 = new ExtToolsInfo.Version(9, 3, 4);

    private static final int DRBDSETUP_PROBE_DELAY_IN_MS = 50;
    private static final int DRBDSETUP_PROBE_RETRY_COUNT = 10;
    private static final ObjectMapper OBJ_MAPPER = new ObjectMapper();

    private final ErrorReporter errorReporter;
    private final ExtCmdFactory extCmdFactory;
    private final DrbdStateStore drbdState;
    private final DrbdAdm drbdUtils;
    private final StltExtToolsChecker extToolsChecker;
    private final StltConfigAccessor stltCfgAccessor;
    private final ControllerPeerConnector ctrlPeerConnector;
    private final CtrlStltSerializer ctrlStltSerializers;

    @Inject
    public DrbdForgetUnknownPeers(
        ErrorReporter errorReporterRef,
        StltExtToolsChecker extToolsCheckerRef,
        DrbdStateStore drbdStateRef,
        DrbdAdm drbdUtilsRef,
        ExtCmdFactory extCmdFactoryRef,
        StltConfigAccessor stltCfgAccessorRef,
        ControllerPeerConnector ctrlPeerConnectorRef,
        CtrlStltSerializer ctrlStltSerializersRef
    )
    {
        errorReporter = errorReporterRef;
        extToolsChecker = extToolsCheckerRef;
        drbdState = drbdStateRef;
        drbdUtils = drbdUtilsRef;
        extCmdFactory = extCmdFactoryRef;
        stltCfgAccessor = stltCfgAccessorRef;
        ctrlPeerConnector = ctrlPeerConnectorRef;
        ctrlStltSerializers = ctrlStltSerializersRef;
    }

    public void forgetUnknownPeersIfNeeded(DrbdRscData<Resource> drbdRscDataRef)
    {
        if (drbdRscDataRef.isRunForgetPeers() && !drbdRscDataRef.isSkipDiskEnabled(stltCfgAccessor.getReadonlyProps()))
        {
            try
            {
                Set<Integer> nodeIdsToForget = getNodeIdsToForget(drbdRscDataRef);
                Set<Integer> forgottenNodeIds = new TreeSet<>();

                if (nodeIdsToForget.isEmpty() || !hasGoodDrbdVersion(drbdRscDataRef, nodeIdsToForget))
                {
                    // if nodeIdsToForget is empty, there is nothing to do anyway.
                    // if the DrbdKmod versions are "bad", calling "forget-peer" would make things even worse.
                    drbdRscDataRef.setRunForgetPeers(false);
                }
                else
                {
                    forgottenNodeIds.addAll(forgetPeerImpl(drbdRscDataRef, nodeIdsToForget));
                    // setRunForgetPeers(false) is handled within forgetPeerImpl
                }
                Set<Integer> stillOccupiedNodeIds = new TreeSet<>(nodeIdsToForget);
                stillOccupiedNodeIds.removeAll(forgottenNodeIds);

                notifyController(drbdRscDataRef, forgottenNodeIds, stillOccupiedNodeIds);
            }
            catch (SuperblockReadException exc)
            {
                // while the disk is being added or removed, the backing device or its meta data might not exist.
                // in every other case DRBD would reject the same meta data, so there is nothing to forget either.
                boolean diskChanging = drbdRscDataRef.getAbsResource()
                    .getStateFlags()
                    .isSomeSet(Resource.Flags.DISK_ADDING, Resource.Flags.DISK_REMOVING);
                if (!diskChanging)
                {
                    errorReporter.logWarning(
                        "DRBD resource %s: cannot check for node-ids to forget: %s",
                        drbdRscDataRef.getSuffixedResourceName(),
                        exc.getMessage()
                    );
                }
            }
        }
    }

    /**
     * Tells the controller which node-ids were forgotten in this run and which are still occupied. Every other
     * node-id is free in the local superblocks. The controller only waits for this message while the
     * resource-definition has node-ids to forget, so an empty result is not sent otherwise.
     */
    private void notifyController(
        DrbdRscData<Resource> drbdRscDataRef,
        Set<Integer> forgottenNodeIdsRef,
        Set<Integer> stillOccupiedNodeIdsRef
    )
    {
        Resource rsc = drbdRscDataRef.getAbsResource();
        boolean ctrlWaitsForResult = rsc.getResourceDefinition()
            .getProps()
            .getNamespace(InternalApiConsts.NAMESPC_INTERNAL_DRBD_NODE_IDS_TO_FORGET) != null;
        @Nullable Peer ctrlPeer = ctrlPeerConnector.getControllerPeer();
        if (!drbdRscDataRef.isDiskless() && ctrlPeer != null &&
            (ctrlWaitsForResult || !forgottenNodeIdsRef.isEmpty() || !stillOccupiedNodeIdsRef.isEmpty()))
        {
            ctrlPeer.sendMessage(
                ctrlStltSerializers.onewayBuilder(InternalApiConsts.API_NOTIFY_FORGET_PEERS_RESULT)
                    .notifyForgetPeersResult(rsc, forgottenNodeIdsRef, stillOccupiedNodeIdsRef)
                    .build(),
                InternalApiConsts.API_NOTIFY_FORGET_PEERS_RESULT
            );
        }
    }

    /**
     * Runs 'forget-peer' for the given node-ids if all volumes are attached.
     *
     * @return the node-ids for which 'forget-peer' succeeded
     */
    private Set<Integer> forgetPeerImpl(DrbdRscData<Resource> drbdRscDataRef, Set<Integer> nodeIdsToForgetRef)
    {
        Set<Integer> ret = new HashSet<>();
        if (!allVlmsAttached(drbdRscDataRef))
        {
            if (drbdRscDataRef.wasFailedForgetPeerAlreadyReported())
            {
                errorReporter.logWarning(
                    "DRBD resource '%s' still needs 'forget-peer' for node-ids %s, but DRBD volumes are" +
                        " not fully attached. See ErrorReport %s",
                    drbdRscDataRef.getSuffixedResourceName(),
                    nodeIdsToForgetRef,
                    drbdRscDataRef.getFailedForgetPeerReportId()
                );
            }
            else
            {
                @Nullable String reportError = errorReporter.reportError(
                    new StorageException(
                        "Could not run needed 'forget-peer' for DRBD resource '" + drbdRscDataRef
                            .getSuffixedResourceName() + "'",
                        null,
                        "All DRBD volumes need to be attached before 'forget-peer' can be executed",
                        null,
                        "Node-ids that need 'forget-peer': " + nodeIdsToForgetRef,
                        null,
                        null
                    )
                );
                drbdRscDataRef.setFailedForgetPeerReportId(reportError);
            }
        }
        else
        {
            for (Integer nodeIdToForget : nodeIdsToForgetRef)
            {
                try
                {
                    drbdUtils.forgetPeer(drbdRscDataRef.getSuffixedResourceName(), nodeIdToForget);
                    ret.add(nodeIdToForget);
                }
                catch (ExtCmdFailedException exc)
                {
                    errorReporter.reportError(
                        new StorageException(
                            "Failed to 'drbdsetup forget-peer' an occupied peer that LINSTOR does not " +
                                "know about",
                            null,
                            null,
                            null,
                            "DRBD resource: '" + drbdRscDataRef.getSuffixedResourceName() + "', node-ids to forget: " +
                                nodeIdToForget,
                            exc
                        )
                    );
                }
            }
            drbdRscDataRef.setRunForgetPeers(false);
        }
        return ret;
    }

    /**
     * Returns {@code false} for DRBD versions with a known bug in 'drbdsetup forget-peer'. On those versions,
     * LINSTOR must not run 'forget-peer'.
     * <p>DRBD 9.2.20 and 9.3.4 set MDF_PEER_DIVERGENCE_BITMAP on every unused peer slot. Because of that,
     * 'forget-peer' does not find a slot holding the day0 UUID, and sets the bitmap UUID of the forgotten
     * slot to 0 instead of the day0 UUID. The bitmap itself is still copied correctly. The next new current
     * UUID then fills that slot with an older current UUID. A peer later created with the day0 UUID (thin
     * provisioning) can then be refused as unrelated data, or synced from the wrong bitmap. The slot no
     * longer looks occupied afterwards, so LINSTOR would not notice and would not run 'forget-peer' again.</p>
     * <p>DRBD 9.2.21 and 9.3.5 repair such meta data when the disk is attached. A different kmod version
     * can only be running after the module was reloaded, which attaches the disk again, so checking only
     * the locally loaded version is enough.</p>
     * <p>Note: Technically this method also returns {@code false} if LINSTOR could not determine the kernel version
     * of DRBD, but practically this method should be part / after "drbdadm adjust" which already requires a known
     * DRBD version. Even if we would have called without knowing the kmod version, we would not be allowed to run
     * forget-peer in that case either. If the user later fixes the kmod version, LINSTOR needs to reconnect
     * anyway which re-enables the forgetPeer check so we are getting called again.</p>
     */
    private boolean hasGoodDrbdVersion(DrbdRscData<Resource> drbdRscDataRef, Set<Integer> nodeIdsToForgetRef)
    {
        @Nullable ExtToolsInfo drbdExtTool = extToolsChecker.getExternalTools(false).get(ExtTools.DRBD9_KERNEL);
        boolean ret = false;
        if (drbdExtTool != null)
        {
            Version drbdKmodVersion = drbdExtTool.getVersion();
            ret = !drbdKmodVersion.equals(DRBD_KMOD_9_2_20) && !drbdKmodVersion.equals(DRBD_KMOD_9_3_4);
            if (!ret)
            {
                errorReporter.logWarning(
                    "DRBD resource %s has occupied node-ids (%s) that should be forgotten. The currently " +
                        "installed version of DRBD (%s) has a bug with 'drbdsetup forget-peer'. Please upgrade " +
                        "DRBD so that LINSTOR can issue 'drbdsetup forget-peer'.",
                    drbdRscDataRef.getSuffixedResourceName(),
                    nodeIdsToForgetRef,
                    drbdKmodVersion.toString()
                );
            }
        }
        return ret;
    }

    private Set<Integer> getNodeIdsToForget(DrbdRscData<Resource> drbdRscDataRef) throws SuperblockReadException
    {
        Set<Integer> ret = new HashSet<>();

        // we only care about those nodeIds that look occupied because we can always safely ignore unoccupied slots
        ret.addAll(getOccupiedNodeIds(drbdRscDataRef));

        removeKnownNodeIds(ret, drbdRscDataRef);
        return ret;
    }

    /**
     * Returns the node-ids of all DRBD connections of the given resource that LINSTOR does not know. A failed
     * "drbdadm adjust" might have left such connections behind, since it removes them late. This method does not
     * change anything in DRBD.
     */
    public Set<Integer> getUnknownConnectedNodeIds(DrbdRscData<Resource> drbdRscDataRef)
    {
        Set<Integer> ret = new TreeSet<>();
        try
        {
            @Nullable DrbdResource drbdResource = drbdState.getDrbdResource(
                drbdRscDataRef.getSuffixedResourceName()
            );
            if (drbdResource != null)
            {
                for (DrbdConnection drbdConnection : drbdResource.getConnectionsMap().values())
                {
                    ret.add(drbdConnection.getPeerNodeId());
                }
                removeKnownNodeIds(ret, drbdRscDataRef);
            }
        }
        catch (NoInitialStateException exc)
        {
            // ignored - without the DRBD state we do not know of any connection
        }
        return ret;
    }

    /**
     * Removes all node-ids that are known by LINSTOR. That includes the local node-id as well as all diskful and
     * diskless peers. A peer with the DELETE flag is not known in this sense: it is no longer part of the .res
     * file, so a successful adjust removes its connection and its slot has to be forgotten. Such a peer stays known
     * only if another peer uses the same node-id (shared storage pool). A peer that only has DRBD_DELETE set is
     * still in the .res file and therefore still connected.
     */
    private void removeKnownNodeIds(Set<Integer> nodeIdsRef, DrbdRscData<Resource> drbdRscDataRef)
    {
        for (DrbdRscData<Resource> drbdRscData : drbdRscDataRef.getRscDfnLayerObject().getDrbdRscDataList())
        {
            if (drbdRscData.equals(drbdRscDataRef) ||
                drbdRscData.getAbsResource()
                    .getStateFlags()
                    .isUnset(Resource.Flags.DELETE))
            {
                nodeIdsRef.remove(drbdRscData.getNodeId().value);
            }
        }
    }

    /**
     * Returns a set of node-ids (as ints) that at least one volume shows as occupied. If volumes have different
     * occupation-states, we still want to run forget-peer, even if that is a resource level operation, since the
     * volumes that do show the node-id as occupied should receive the forget-peer and the volumes that do not have
     * the node-id as occupied will be mostly a safe noop.
     *
     * @throws SuperblockReadException if there was an IOException while reading the superblock
     */
    private Set<Integer> getOccupiedNodeIds(DrbdRscData<Resource> drbdRscDataRef) throws SuperblockReadException
    {
        Set<Integer> ret = new HashSet<>();
        if (!drbdRscDataRef.isDiskless())
        {
            for (DrbdVlmData<Resource> drbdVlmData : drbdRscDataRef.getVlmLayerObjects().values())
            {
                @Nullable String deviceWithMetadata = drbdVlmData.getDeviceWithMetadata();
                if (deviceWithMetadata != null)
                {
                    ret.addAll(
                        getOccupiedNodeIdsFromSuperblock(
                            deviceWithMetadata,
                            drbdVlmData.isUsingExternalMetaData()
                        )
                    );
                }
                else
                {
                    throw new SuperblockReadException(
                        String.format("No device path found for DRBD volume: %s", drbdVlmData.getIdentifier()),
                        null
                    );
                }
            }
        }
        return ret;
    }

    private Set<Integer> getOccupiedNodeIdsFromSuperblock(String deviceWithMetadataRef, boolean isExternalMetadataRef)
        throws SuperblockReadException
    {
        Set<Integer> ret = new HashSet<>();
        try
        {
            MdSuperblockBuffer mdSuperBuffer = new MdSuperblockBuffer();
            mdSuperBuffer.readObject(
                extCmdFactory,
                deviceWithMetadataRef,
                isExternalMetadataRef,
                true
            );
            for (PeerSlot peerSlot : mdSuperBuffer.getPeerSlots())
            {
                if (peerSlot.isOccupied())
                {
                    ret.add(peerSlot.getNodeId());
                }
            }
        }
        catch (IOException exc)
        {
            throw new SuperblockReadException(
                String.format(
                    "Failed to read the superblock of DRBD. Device: '%s'. External: %b",
                    deviceWithMetadataRef,
                    isExternalMetadataRef
                ),
                exc
            );
        }
        return ret;
    }

    /**
     * Checks if all volumes are attached. This is done in two steps:
     * <p>First we ask our local "events2" stream. In most cases the event stream should be fast enough so that after
     * a "drbdadm adjust" we already see our volumes as attached.</p>
     * <p>If the events stream does not show that, we additionally ask "drbdsetup status $rsc --json" for the same
     * information, with 50ms delay up to 10 times.</p>
     * <p>If that also does not show all volumes in an attached state, this method returns false.</p>
     */
    private boolean allVlmsAttached(DrbdRscData<Resource> drbdRscDataRef)
    {
        @Nullable DrbdResource drbdResource = null;
        try
        {
            drbdResource = drbdState.getDrbdResource(drbdRscDataRef.getSuffixedResourceName());
        }
        catch (NoInitialStateException exc)
        {
            // ignored - will retry in the next devMgrRun
        }
        boolean allVlmsAttached = false;
        // drbdResource tracks what LINSTOR sees through the events2 stream. watching the events stream is
        // inherently a race-condition. drbdResource might be null right after a successful "drbdadm adjust"
        // or might be non-null, but has not yet populated the drbdVolumes entries, and so on. that is also
        // the reason why, if allVlmsAttached returns false we still ask "drbdsetup status"
        if (drbdResource != null)
        {
            allVlmsAttached = allVlmsAttachedByEvents2(drbdRscDataRef, drbdResource);
        }
        if (!allVlmsAttached)
        {
            allVlmsAttached = allVlmsAttachedByDrbdSetup(drbdRscDataRef);
        }
        return allVlmsAttached;
    }

    private boolean allVlmsAttachedByEvents2(DrbdRscData<Resource> drbdRscDataRef, DrbdResource drbdResourceRef)
    {
        boolean ret = true;
        Map<VolumeNumber, DrbdVlmData<Resource>> drbdVlmsMap = drbdRscDataRef.getVlmLayerObjects();
        for (Map.Entry<VolumeNumber, DrbdVlmData<Resource>> entry : drbdVlmsMap.entrySet())
        {
            VolumeNumber vlmNr = entry.getKey();
            @Nullable DrbdVolume drbdVlm = drbdResourceRef.getVolume(vlmNr);
            // all volumes must be attached, otherwise 'drbdsetup forget-peer' returns -ENODEV.
            if (drbdVlm == null || !isDiskAttached(drbdVlm.getDiskState()) ||
                entry.getValue().getDeviceWithMetadata() == null)
            {
                ret = false;
                break;
            }
        }

        return ret;
    }

    private boolean allVlmsAttachedByDrbdSetup(DrbdRscData<Resource> drbdRscDataRef)
    {
        boolean ret = false;
        try
        {
            /*
             * if we already reported a failure, we are currently in a new devMgrRun which means that even more time
             * already passed. if drbdsetup fails again, it makes only little sense to retry it and delay everything for
             * another 450ms
             */
            int maxAttempt = drbdRscDataRef.wasFailedForgetPeerAlreadyReported() ? 1 : DRBDSETUP_PROBE_RETRY_COUNT;
            for (int attempt = 0; !ret && attempt < maxAttempt; attempt++)
            {
                ret = allVlmsAttachedByDrbdSetupImpl(drbdRscDataRef);
                if (!ret && attempt + 1 != maxAttempt)
                {
                    /*
                     * Yes, we are in the devMgr thread, where we should really not sleep. However this method should
                     * be only called in a state where we know we have to call 'forget-peer'.
                     * If we call `drbdsetup forget-peer` before all volumes are attached, we get a silent -ENODEV.
                     * If we skip 'drbdsetup forget-peer' and try to delay it into the next devMgrRun, the controller
                     * might have re-assigned node-ids that we should have forgotten by then. Such a re-use would cause
                     * incorrect syncs and could therefore lead to data corruption.
                     */
                    Delay.sleep(DRBDSETUP_PROBE_DELAY_IN_MS);
                }
            }
        }
        catch (ChildProcessTimeoutException | IOException | UnexpectedJsonOutputException exc)
        {
            errorReporter.reportError(
                exc,
                null,
                "Error during 'drbdsetup' to find out if all volumes are attached or not"
            );
        }
        return ret;
    }

    private boolean allVlmsAttachedByDrbdSetupImpl(DrbdRscData<Resource> drbdRscDataRef)
        throws IOException, ChildProcessTimeoutException, UnexpectedJsonOutputException
    {
        boolean ret = false;
        OutputData outputData = extCmdFactory.create()
            .exec("drbdsetup", "status", drbdRscDataRef.getSuffixedResourceName(), "--json");
        JsonNode root = OBJ_MAPPER.readTree(outputData.stdoutData);
        if (!root.isArray() || root.size() != 1)
        {
            throw new UnexpectedJsonOutputException(
                String.format(
                    "Got unexpected number of results from 'drbdsetup status %s --json': %d. 1 expected." +
                        " Aborting attempt to check for forget-peers.",
                    drbdRscDataRef.getSuffixedResourceName(),
                    root.size()
                )
            );
        }
        else
        {
            ret = checkJsonResult(root.get(0), drbdRscDataRef.getVlmLayerObjects().keySet());
        }
        return ret;
    }

    private boolean checkJsonResult(JsonNode rscRef, Set<VolumeNumber> expectedVlmNrsRef)
    {
        HashSet<Integer> uncheckedVlmNrs = new HashSet<>();
        for (VolumeNumber vlmNr : expectedVlmNrsRef)
        {
            uncheckedVlmNrs.add(vlmNr.value);
        }
        @Nullable JsonNode devicesArr = rscRef.get("devices");
        if (devicesArr != null && devicesArr.isArray())
        {
            Iterator<JsonNode> valuesIt = devicesArr.values();
            while (valuesIt.hasNext())
            {
                JsonNode deviceObj = valuesIt.next();
                if (deviceObj.isObject())
                {
                    @Nullable JsonNode diskStateJson = deviceObj.get("disk-state");
                    @Nullable JsonNode vlmNrJson = deviceObj.get("volume");
                    if (diskStateJson == null || !diskStateJson.isTextual() ||
                        !isDiskAttached(DiskState.parseDiskState(diskStateJson.asText())) ||
                        vlmNrJson == null || !vlmNrJson.isNumber())
                    {
                        break;
                    }
                    else
                    {
                        uncheckedVlmNrs.remove(vlmNrJson.numberValue().intValue());
                    }
                }
            }
        }
        return uncheckedVlmNrs.isEmpty();
    }

    private boolean isDiskAttached(DiskState diskStateRef)
    {
        return switch (diskStateRef)
        {
            case INCONSISTENT, CONSISTENT, OUTDATED, UP_TO_DATE -> true;
            case ATTACHING, DETACHING, DISKLESS, FAILED, NEGOTIATING, UNKNOWN -> false;
        };
    }

    private static class UnexpectedJsonOutputException extends StorageException
    {
        private UnexpectedJsonOutputException(String messageRef)
        {
            super(messageRef);
        }
    }

    private static class SuperblockReadException extends StorageException
    {
        private SuperblockReadException(
            String messageRef,
            @Nullable Exception causeRef
        )
        {
            super(messageRef, causeRef);
        }
    }
}
