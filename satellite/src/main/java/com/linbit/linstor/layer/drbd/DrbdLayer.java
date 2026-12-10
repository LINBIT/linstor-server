package com.linbit.linstor.layer.drbd;

import com.linbit.ImplementationError;
import com.linbit.Platform;
import com.linbit.ValueOutOfRangeException;
import com.linbit.drbd.DrbdVersion;
import com.linbit.drbd.md.GidGenerator;
import com.linbit.drbd.md.GidGenerator.GidGeneratorException;
import com.linbit.drbd.md.MetaData;
import com.linbit.extproc.ChildProcessHandler;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.SysBlockUtils;
import com.linbit.linstor.core.devmgr.DeviceHandler;
import com.linbit.linstor.core.devmgr.exceptions.ResourceException;
import com.linbit.linstor.core.devmgr.exceptions.VolumeException;
import com.linbit.linstor.core.identifier.ResourceName;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.AbsResource;
import com.linbit.linstor.core.objects.AbsVolume;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.pojos.LocalPropsChangePojo;
import com.linbit.linstor.core.types.MinorNumber;
import com.linbit.linstor.core.types.NodeId;
import com.linbit.linstor.core.types.TcpPortNumber;
import com.linbit.linstor.core.utils.TcpPortUtils;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.layer.DeviceLayer;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdConnection;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdEventPublisher;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource.Role;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateStore;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdStateTracker;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;
import com.linbit.linstor.layer.drbd.drbdstate.NoInitialStateException;
import com.linbit.linstor.layer.drbd.drbdstate.ResourceObserver;
import com.linbit.linstor.layer.drbd.helper.DrbdadmAdjust;
import com.linbit.linstor.layer.drbd.helper.ReadyForPrimaryNotifier;
import com.linbit.linstor.layer.drbd.resfiles.ConfFileBuilder;
import com.linbit.linstor.layer.drbd.resfiles.DrbdResourceFileUtils;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.layer.drbd.utils.DrbdGiStringBuilder;
import com.linbit.linstor.layer.drbd.utils.MdSuperblockBuffer;
import com.linbit.linstor.layer.drbd.utils.WindowsFirewall;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdVlmData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject.Size;
import com.linbit.linstor.storage.interfaces.layers.drbd.DrbdRscObject.DrbdRscFlags;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.ExtToolsInfo;
import com.linbit.linstor.storage.utils.Commands;
import com.linbit.linstor.storage.utils.MkfsUtils;
import com.linbit.linstor.storage.utils.VolumeUtils;
import com.linbit.linstor.utils.layer.DrbdLayerUtils;
import com.linbit.linstor.utils.layer.LayerRscUtils;

import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.slf4j.event.Level;

@Singleton
public class DrbdLayer implements DeviceLayer
{
    public static final String DRBD_DEVICE_PATH_FORMAT = "/dev/drbd%d";

    private static final long HAS_VALID_STATE_FOR_PRIMARY_TIMEOUT = 2000;

    private static final int KIB_TO_B = 1024;

    private final DrbdAdm drbdUtils;
    private final DrbdResourceFileUtils drbdResFileUtils;
    private final DrbdStateStore drbdState;
    private final DrbdEventPublisher drbdEventPublisher;
    private final ErrorReporter errorReporter;
    private final CtrlStltSerializer interComSerializer;
    private final ControllerPeerConnector controllerPeerConnector;
    private final Provider<DeviceHandler> resourceProcessorProvider;
    private final ExtCmdFactory extCmdFactory;
    private final StltConfigAccessor stltCfgAccessor;
    private final DrbdVersion drbdVersion;
    private final WindowsFirewall windowsFirewall;

    @Nullable private static String drbdSetupStatusOutput;

    /**
     * This is a list of resource names (lowercase) that needs to be adjusted, in the devmanager run
     * If null, adjust all resources as before this command was available
     */
    @Nullable private static List<String> adjustResourcesList;


    @Inject
    public DrbdLayer(
        DrbdAdm drbdUtilsRef,
        DrbdResourceFileUtils drbdResFileUtilsRef,
        DrbdStateStore drbdStateRef,
        DrbdEventPublisher drbdEventPublisherRef,
        ErrorReporter errorReporterRef,
        CtrlStltSerializer interComSerializerRef,
        ControllerPeerConnector controllerPeerConnectorRef,
        Provider<DeviceHandler> resourceProcessorRef,
        ExtCmdFactory extCmdFactoryRef,
        StltConfigAccessor stltCfgAccessorRef,
        DrbdVersion drbdVersionRef,
        WindowsFirewall windowsFirewallRef
    )
    {
        drbdUtils = drbdUtilsRef;
        drbdResFileUtils = drbdResFileUtilsRef;
        drbdState = drbdStateRef;
        drbdEventPublisher = drbdEventPublisherRef;
        errorReporter = errorReporterRef;
        interComSerializer = interComSerializerRef;
        controllerPeerConnector = controllerPeerConnectorRef;
        resourceProcessorProvider = resourceProcessorRef;
        extCmdFactory = extCmdFactoryRef;
        stltCfgAccessor = stltCfgAccessorRef;
        drbdVersion = drbdVersionRef;
        windowsFirewall = windowsFirewallRef;
    }

    @Override
    public String getName()
    {
        return this.getClass().getSimpleName();
    }

    @Override
    public void prepare(
        Set<AbsRscLayerObject<Resource>> rscDataList,
        Set<AbsRscLayerObject<Snapshot>> affectedSnapshots
    )
        throws StorageException, DatabaseException
    {
        if (drbdSetupStatusOutput == null)
        {
            drbdSetupStatusOutput = drbdUtils.drbdSetupStatus();
        }

        List<String> notGeneratedResFiles = regenerateAllResFile(rscDataList);

        if (drbdVersion.getUtilsVsn().greaterOrEqual(new ExtToolsInfo.Version(9, 32, 0)))
        {
            try
            {
                adjustResourcesList = drbdUtils.listAdjustable();
                if (adjustResourcesList != null)
                {
                    adjustResourcesList.addAll(notGeneratedResFiles);
                }
            }
            catch (ExtCmdFailedException extCmdExc)
            {
                adjustResourcesList = null;
                errorReporter.reportError(extCmdExc);
            }
        }
    }

    @Override
    public boolean resourceFinished(AbsRscLayerObject<Resource> layerDataRef)
    {
        /*
         * Although the corresponding events2 event will also trigger the "resource created"
         * linstor event, we still trigger it here in case the resource already existed before
         * we did anything (migration).
         *
         * If we do not do that, the controller will wait for the resource-ready event, which should
         * be triggered by the events2. However, that events2 will not come, as we already received it
         * at startup of the satellite.
         */
        boolean resourceReadySent = false;
        DrbdResource drbdResource;
        try
        {
            drbdResource = drbdState.getDrbdResource(layerDataRef.getSuffixedResourceName());
            // drbdResource might be null if we are over an nvme-initiator
            if (drbdResource != null)
            {
                drbdEventPublisher.resourceCreated(drbdResource);
                resourceReadySent = true;
            }
        }
        catch (NoInitialStateException exc)
        {
            // we should not have been called
            throw new ImplementationError(exc);
        }
        return resourceReadySent;
    }

    @Override
    public void clearCache()
    {
        drbdSetupStatusOutput = null;
        adjustResourcesList = null;
    }

    @Override
    public boolean isDiscGranFeasible(AbsRscLayerObject<Resource> rscLayerObjectRef)
    {
        return !Platform.isWindows() && !rscLayerObjectRef.getAbsResource().isDrbdDiskless();
    }

    @Override
    public void processResource(
        AbsRscLayerObject<Resource> rscLayerData,
        ApiCallRcImpl apiCallRc
    )
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        DrbdRscData<Resource> drbdRscData = (DrbdRscData<Resource>) rscLayerData;

        Resource rsc = rscLayerData.getAbsResource();
        final Map<String, String> rscPropsMap = rsc.getProps().map();

        condRestartResource(rsc, drbdRscData, rscPropsMap);

        if (rscPropsMap.containsKey(ApiConsts.KEY_RSC_ROLLBACK_TARGET))
        {
            /*
             *  snapshot rollback:
             *  - delete drbd
             *  - rollback snapshot
             *  - start drbd
             */
            deleteDrbd(drbdRscData, apiCallRc);
            if (processChild(drbdRscData, apiCallRc))
            {
                adjustDrbd(drbdRscData, apiCallRc, true, null);
                try
                {
                    stopCopiedCbt(drbdRscData);
                }
                catch (ExtCmdFailedException exc)
                {
                    throw new ResourceException(
                        String.format(
                            "Failed to stop the changed block tracking of DRBD resource %s after the rollback",
                            drbdRscData.getSuffixedResourceName()
                        ),
                        exc
                    );
                }

                // this should not be executed if adjusting the drbd resource fails
                drbdResFileUtils.copyResFileToBackup(drbdRscData);
            }
        }
        else
        {
            if (shouldDrbdDeviceBeDeleted(drbdRscData))
            {
                deleteDrbd(drbdRscData, apiCallRc);

                processChild(drbdRscData, apiCallRc);

                // this should not be executed if deleting the drbd resource fails
                drbdResFileUtils.deleteBackupResFile(drbdRscData);
            }
            else
            {
                if (adjustDrbd(drbdRscData, apiCallRc, false, drbdSetupStatusOutput))
                {
                    addAdjustedMsg(drbdRscData, apiCallRc);

                    // this should not be executed if adjusting the drbd resource fails
                    drbdResFileUtils.copyResFileToBackup(drbdRscData);
                }
                else
                {
                    addNotAdjustedMsg(drbdRscData, apiCallRc);
                }
            }
        }
    }

    private void condRestartResource(
        final Resource rsc,
        final DrbdRscData<Resource> drbdRscData,
        final Map<String, String> rscPropsMap
    )
    {
        final ResourceName rscName = rsc.getKey().getResourceName();
        boolean isDeleting = rsc.getStateFlags()
            .isSomeSet(Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE);

        if (!isDeleting)
        {
            final String restartReqStr = rscPropsMap.getOrDefault(
                InternalApiConsts.MIN_IO_SIZE_RESTART_DRBD,
                "false"
            );
            final boolean restartReq = Boolean.parseBoolean(restartReqStr);
            errorReporter.logDebug(
                "DrbdLayer processResource: DRBD resource \"%s\", restart request = %b",
                rscName,
                restartReq
            );

            if (restartReq)
            {
                @Nullable DrbdResource rscState = null;
                boolean performRestart = false;
                try
                {
                    rscState = drbdState.getDrbdResource(rscName.displayValue);
                    if (rscState != null)
                    {
                        final boolean hasPrimary = isSomePeerPrimary(rscState);
                        // "down" fails while the device is open, also read-only on a Secondary. DRBD only reports
                        // this for the local devices, a peer that has the device open skips the restart itself
                        final boolean isOpen = Boolean.TRUE.equals(
                            DrbdEventPublisher.isAnyVolumeOpen(rscState.getVolumesMap())
                        );
                        performRestart = !hasPrimary && !isOpen;
                        errorReporter.logDebug(
                            "DrbdLayer processResource: DRBD resource \"%s\", have primary peer = %b, open = %b",
                            rscName,
                            hasPrimary,
                            isOpen
                        );
                    }
                }
                catch (NoInitialStateException ignored)
                {
                }

                if (performRestart)
                {
                    errorReporter.logDebug(
                        "DrbdLayer processResource: Restarting DRBD resource \"%s\"",
                        rscName
                    );
                    final CountDownLatch syncPoint = new CountDownLatch(1);
                    final ResourceObserver rscObs = new ResourceObserver()
                    {
                        @Override
                        public void resourceDestroyed(DrbdResource rsc)
                        {
                            syncPoint.countDown();
                        }
                    };

                    drbdState.addObserver(rscObs, DrbdStateTracker.OBS_RES_DSTR);

                    try
                    {
                        // rscState != null is invariant at this point, but probably need the check for spotbugs
                        // Also, not a bad idea if performRestart behavior changes in the future
                        if (rscState != null)
                        {
                            rscState.suppressDestroyEvent(true);
                        }

                        drbdUtils.down(drbdRscData);
                        syncPoint.await(ChildProcessHandler.getDefaultWaitTimeout(), TimeUnit.MILLISECONDS);

                        drbdResFileUtils.regenerateResFile(drbdRscData);

                        drbdUtils.adjust(drbdRscData, false, false, false);

                        errorReporter.logDebug(
                            "DrbdLayer processResource: DRBD resource \"%s\", reset property, %s = %b",
                            rscName,
                            InternalApiConsts.MIN_IO_SIZE_RESTART_DRBD,
                            false
                        );
                        rscPropsMap.put(InternalApiConsts.MIN_IO_SIZE_RESTART_DRBD, "false");
                    }
                    catch (InterruptedException ignored)
                    {
                    }
                    catch (ExtCmdFailedException | StorageException exc)
                    {
                        errorReporter.reportError(Level.ERROR, exc);
                    }
                    finally
                    {
                        if (rscState != null)
                        {
                            rscState.suppressDestroyEvent(false);
                        }
                        drbdState.removeObserver(rscObs);
                    }
                }
            }
        }
    }

    /**
     * Checks whether a peer (local or remote) is primary
     *
     * @return true if a peer (local or remote) is primary
     */
    private boolean isSomePeerPrimary(final DrbdResource rscState)
    {
        boolean isSomePeerPrimary = rscState.getRole() == Role.PRIMARY;
        final Map<String, DrbdConnection> connStateMap = rscState.getConnectionsMap();
        final Iterator<DrbdConnection> iterator = connStateMap.values().iterator();
        while (!isSomePeerPrimary && iterator.hasNext())
        {
            DrbdConnection connState = iterator.next();
            if (connState.getPeerRole() == Role.PRIMARY)
            {
                isSomePeerPrimary = true;
                break;
            }
        }
        return isSomePeerPrimary;
    }

    /**
     * Copies of the same data in a shared storage pool share one DRBD node ID. When one of them is deleted, the
     * node ID still belongs to the other copies, so del-peer would drop the connection to the copy that is active
     * and forget-peer would reset its bitmap.
     *
     * @param deletedRscData the peer resource that is being deleted
     *
     * @return true if another resource of the same resource definition, that is not being deleted, has the same
     *     node ID
     */
    private boolean isNodeIdStillInUse(DrbdRscData<Resource> deletedRscData)
    {
        boolean inUse = false;
        for (DrbdRscData<Resource> rscData : deletedRscData.getRscDfnLayerObject().getDrbdRscDataList())
        {
            if (!rscData.equals(deletedRscData) &&
                rscData.getNodeId().equals(deletedRscData.getNodeId()) &&
                rscData.getAbsResource().getStateFlags().isUnset(Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE))
            {
                inUse = true;
                break;
            }
        }
        return inUse;
    }

    private boolean shouldDrbdDeviceBeDeleted(DrbdRscData<Resource> drbdRscData)
    {
        boolean ret = drbdRscData.getRscDfnLayerObject().isDown();
        if (!ret)
        {
            Resource rsc = drbdRscData.getAbsResource();
            StateFlags<Flags> rscFlags = rsc.getStateFlags();
            ret = rscFlags.isSomeSet(
                Resource.Flags.DELETE,
                Resource.Flags.DRBD_DELETE,
                Resource.Flags.INACTIVE
            );
            if (!ret)
            {
                Iterator<Volume> vlmIt = rsc.iterateVolumes();
                while (vlmIt.hasNext())
                {
                    Volume vlm = vlmIt.next();
                    if (vlm.getFlags().isSet(Volume.Flags.CLONING))
                    {
                        ret = true;
                        break;
                    }
                }
            }
        }
        return ret;
    }

    private void addDeletedMsg(DrbdRscData<Resource> drbdRscData, ApiCallRcImpl apiCallRc)
    {
        final String msg = "Resource '" +  drbdRscData.getSuffixedResourceName() + "' [DRBD] deleted.";
        apiCallRc.addEntry(
            ApiCallRcImpl.simpleEntry(
                ApiConsts.MASK_RSC | ApiConsts.DELETED,
                msg
            )
        );
        errorReporter.logInfo(msg);
    }

    private void addAdjustedMsg(DrbdRscData<Resource> drbdRscData, ApiCallRcImpl apiCallRc)
    {
        final String msg = "Resource '" +  drbdRscData.getSuffixedResourceName() + "' [DRBD] adjusted.";
        apiCallRc.addEntry(
            ApiCallRcImpl.simpleEntry(
                ApiConsts.MASK_RSC | ApiConsts.MODIFIED,
                msg
            )
        );
        errorReporter.logInfo(msg);
    }

    private void addNotAdjustedMsg(DrbdRscData<Resource> drbdRscData, ApiCallRcImpl apiCallRc)
    {
        final String msg = "Resource '" + drbdRscData.getSuffixedResourceName() + "' [DRBD] not adjusted ";
        apiCallRc.addEntry(
            ApiCallRcImpl.simpleEntry(
                ApiConsts.MASK_RSC,
                msg
            ).setCause(
                "This happened most likely because the layer below did not provide a device to work with."
            )
        );
        errorReporter.logInfo(msg);
    }

    private boolean processChild(
        DrbdRscData<Resource> drbdRscData,
        ApiCallRcImpl apiCallRc
    )
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        boolean isDiskless = drbdRscData.getAbsResource().isDrbdDiskless();
        StateFlags<Flags> rscFlags = drbdRscData.getAbsResource().getStateFlags();
        boolean isDiskRemoving = rscFlags.isSet(Resource.Flags.DISK_REMOVING);

        boolean contProcess = isDiskless;

        boolean processChildren = !isDiskless || isDiskRemoving;
        // do not process children when ONLY DRBD_DELETE flag is set (DELETE flag is still unset)
        processChildren &= (!rscFlags.isSet(Resource.Flags.DRBD_DELETE) ||
            rscFlags.isSet(Resource.Flags.DELETE));

        if (processChildren)
        {
            AbsRscLayerObject<Resource> dataChild = drbdRscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DATA);
            resourceProcessorProvider.get().processResource(dataChild, apiCallRc);

            AbsRscLayerObject<Resource> metaChild = drbdRscData.getChildBySuffix(RscLayerSuffixes.SUFFIX_DRBD_META);
            if (metaChild != null)
            {
                resourceProcessorProvider.get().processResource(metaChild, apiCallRc);
            }

            contProcess = true;
        }
        return contProcess;
    }

    /**
     * Deletes a given DRBD resource, by calling {@code drbdadm down <resource-name>} and deleting
     * the resource specific .res file
     * {@link Resource#delete()} is also called on the given resource
     *
     */
    private void deleteDrbd(DrbdRscData<Resource> drbdRscData, ApiCallRcImpl apiCallRc) throws
        StorageException, DatabaseException
    {
        String suffixedRscName = drbdRscData.getSuffixedResourceName();
        try
        {
            /*
             * If the resource is INACTIVE, this method is also called; every time
             * the rscDfn changes.
             * If the DRBD resource is already down, no need to re-issue "drbdsetup down $rscName"
             */
            updateResourceToCurrentDrbdState(drbdRscData);
            if (drbdRscData.exists())
            {
                errorReporter.logTrace("Shutting down drbd resource %s", suffixedRscName);
                drbdUtils.down(drbdRscData);
                if (Platform.isWindows())
                {
                    for (TcpPortNumber port : drbdRscData.getTcpPortList())
                    {
                        windowsFirewall.closePort(port.value);
                    }
                }
                addDeletedMsg(drbdRscData, apiCallRc);
            }
            drbdResFileUtils.deleteResFile(drbdRscData);

            drbdRscData.setExists(false);
            for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
            {
                drbdVlmData.setExists(false);
                drbdVlmData.setDevicePath(null);

                // in case we want to undelete this resource... but the metadata got already wiped
                drbdVlmData.setCheckMetaData(true);
            }
            drbdRscData.setAdjustRequired(true);
            if (adjustResourcesList != null && !drbdRscData.getAbsResource()
                .getStateFlags()
                .isSet(Resource.Flags.DRBD_DELETE))
            {
                /*
                 * If DRBD_DELETE is not set but this method (delete DRBD) got still called, we are most likely in some
                 * rollback scenario where we will most likely need to adjust the just deleted DRBD resource, possibly
                 * even in the current deviceManagerRun.
                 */
                adjustResourcesList.add(drbdRscData.getResourceName().displayValue.toLowerCase());
            }
        }
        catch (ExtCmdFailedException cmdExc)
        {
            throw new StorageException(
                "Shutdown of the DRBD resource '" + suffixedRscName + " failed",
                getAbortMsg(drbdRscData),
                "The external command for stopping the DRBD resource failed",
                """
                - Check whether the required software is installed
                - Check whether the application's search path includes the location
                  of the external software
                - Check whether the application has execute permission for the external command
                """,
                null,
                cmdExc
            );
        }
        catch (IOException exc)
        {
            throw new StorageException("IOException while removing resource file", exc);
        }
    }

    /**
     * Adjusts (creates or modifies) a given DRBD resource
     *
     * @throws BlockedPortsException if {@code drbdadm adjust} detected one or more TCP ports
     *     already in use on the satellite; the controller is expected to repick and retry.
     */
    private boolean adjustDrbd(
        DrbdRscData<Resource> drbdRscData,
        ApiCallRcImpl apiCallRc,
        boolean childAlreadyProcessed,
        @Nullable String drbdSetupStatus
    )
        throws StorageException, DatabaseException, ResourceException, VolumeException,
        AbortLayerProcessingException
    {
        boolean contProcess = true;
        updateRequiresAdjust(drbdRscData);

        /*
         * we have to split here into several steps:
         * - first we have to detach all volumes marked for deletion and delete the DRBD-volumes
         * - call the underlying layer's process method
         * - create metaData for new volumes
         * -- check which volumes are new
         * -- render all res files
         * -- create-md only for new volumes (create-md needs already valid .res files)
         * - adjust all remaining and newly created volumes
         * - resume IO if allowed by all snapshots
         */

        if (Platform.isWindows())
        {
            for (TcpPortNumber port : drbdRscData.getTcpPortList())
            {
                windowsFirewall.openPort(port.value);
            }
        }

        updateResourceToCurrentDrbdState(drbdRscData);

        List<DrbdVlmData<Resource>> checkMetaData = detachVolumesIfNecessary(drbdRscData);

        shrinkVolumesIfNecessary(drbdRscData);

        final boolean skipDisk = drbdRscData.isSkipDiskEnabled(stltCfgAccessor.getReadonlyProps());

        if (!childAlreadyProcessed && !skipDisk)
        {
            contProcess = processChild(drbdRscData, apiCallRc);
        }

        if (contProcess)
        {
            for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
            {
                // only continue if either both flags (RESIZE + DRBD_RESIZE) are set or none of them
                if (areBothResizeFlagsSet(drbdVlmData))
                {
                    contProcess = true;
                    drbdRscData.setAdjustRequired(true);
                }
                else if (isNeitherResizeFlagsSet(drbdVlmData))
                {
                    contProcess = true;
                }
                else
                {
                    contProcess = false;
                }
            }

            if (contProcess)
            {
                for (DrbdRscData<Resource> peer : drbdRscData.getRscDfnLayerObject().getDrbdRscDataList())
                {
                    if (!drbdRscData.equals(peer))
                    {
                        for (DrbdVlmData<Resource> peerVlm : peer.getVlmLayerObjects().values())
                        {
                            if (isFlagSet(peerVlm, Volume.Flags.DRBD_RESIZE) &&
                                !isFlagSet(peerVlm, Volume.Flags.RESIZE))
                            {
                                // if a peer is currently shrinking, don't do anything
                                contProcess = false;
                                break;
                            }
                        }
                    }
                }
            }
        }

        if (contProcess)
        {
            // hasMetaData needs to be run after child-resource processed
            List<DrbdVlmData<Resource>> createMetaData = new ArrayList<>();
            if (!drbdRscData.getAbsResource().isDrbdDiskless() && !skipDisk)
            {
                // do not try to create meta data while the resource is diskless or skipDisk is enabled
                for (DrbdVlmData<Resource> drbdVlmData : checkMetaData)
                {
                    if (!hasMetaData(drbdVlmData) || needsNewMetaData(drbdVlmData, drbdSetupStatus))
                    {
                        createMetaData.add(drbdVlmData);
                    }
                }
            }

            // The .res file might not have been generated in the prepare method since it was
            // missing information from the child-layers. Now that we have processed them, we
            // need to make sure the .res file exists in all circumstances.
            drbdResFileUtils.regenerateResFile(drbdRscData);

            // createMetaData needs rendered resFile
            for (DrbdVlmData<Resource> drbdVlmData : createMetaData)
            {
                createMetaData(drbdVlmData);
            }

            try
            {
                for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
                {
                    if (needsResize(drbdVlmData) && drbdVlmData.getSizeState().equals(Size.TOO_SMALL))
                    {
                        drbdUtils.resize(
                            drbdVlmData,
                            // TODO: not sure if we should "--assume-clean" if data device is only partially
                            // thinly backed
                            VolumeUtils.isVolumeThinlyBacked(drbdVlmData, false),
                            null
                        );
                        errorReporter.logInfo(
                            "DRBD resized %s/%d",
                            drbdRscData.getSuffixedResourceName(),
                            drbdVlmData.getVlmNr().getValue()
                        );
                        drbdRscData.setAdjustRequired(true);
                    }
                }

                for (DrbdRscData<Resource> otherRsc : drbdRscData.getRscDfnLayerObject().getDrbdRscDataList())
                {
                    StateFlags<Flags> otherRscFlags = otherRsc.getAbsResource().getStateFlags();
                    if (!otherRsc.equals(drbdRscData) && // skip local rsc
                        /* also call forget-peer for diskless-peers */
                        otherRscFlags.isSomeSet(Resource.Flags.DELETE, Resource.Flags.DRBD_DELETE) &&
                        !isNodeIdStillInUse(otherRsc))
                    {
                        /*
                         * If a peer is getting deleted, we issue a forget-peer (which requires
                         * a del-peer) so that the bitmap of that peer is reset to day0
                         *
                         * This gets important if a new node is created with a never seen node-id but we
                         * simply ran out of unused peer-slots (as those are already bound to old node-ids)
                         */
                        ExtCmdFailedException delPeerExc = null;
                        try
                        {
                            /*
                             * "drbdadm del-peer ..." only updates the kernel (using "drbdsetup") but does not need
                             * metadata - can therefore also be used for diskless peers as well as during skipDisk
                             */

                            /*
                             * Race condition:
                             * If two linstor-resources are deleted concurrently, and one is much
                             * faster than the other, the slower will get an "unknown connection"
                             * from the drbd-utils when executing the del-peer command.
                             * In that case, we will still try the forget-peer.
                             * If the forget-peer command succeeds, ignore the exception of the failed
                             * del-peer command.
                             * If the forget-peer command also failed we ignore that exception and
                             * re-throw the del-peer's exception as there could be a different reason
                             * for the del-peer to have failed than this race-condition
                             */
                            drbdUtils.deletePeer(otherRsc);
                            drbdRscData.setAdjustRequired(true);
                        }
                        catch (ExtCmdFailedException exc)
                        {
                            delPeerExc = exc;
                        }
                        if (!drbdRscData.getAbsResource().isDrbdDiskless())
                        {
                            if (!skipDisk)
                            {
                                try
                                {
                                    drbdUtils.forgetPeer(otherRsc);
                                    drbdRscData.setAdjustRequired(true);
                                }
                                catch (ExtCmdFailedException forgetPeerExc)
                                {
                                    if (!otherRsc.getAbsResource().isDrbdDiskless())
                                    {
                                        /*
                                         * let us check our current version of the events2 stream.
                                         * if the peer we just tried to delete does not exist, we should be fine
                                         */
                                        try
                                        {
                                            DrbdResource drbdRscState = drbdState.getDrbdResource(
                                                drbdRscData.getSuffixedResourceName()
                                            );
                                            if (drbdRscState != null)
                                            {
                                                // we might not even have started this resource -> no peer we could
                                                // forget about
                                                DrbdConnection peerConnection = drbdRscState.getConnection(
                                                    otherRsc.getAbsResource().getNode().getName().displayValue
                                                );
                                                if (peerConnection != null)
                                                {
                                                    throw delPeerExc != null ? delPeerExc : forgetPeerExc;
                                                }
                                                else
                                                {
                                                    // ignore the exceptions, the peer does not seem to exist
                                                    // anymore
                                                    errorReporter.logDebug(
                                                        "del-peer and forget-peer failed, but we also failed " +
                                                            "to find the specific peer. noop"
                                                    );
                                                }
                                            }
                                        }
                                        catch (NoInitialStateException exc)
                                        {
                                            throw new ImplementationError(exc);
                                        }
                                    }
                                    else
                                    {
                                        /*
                                         * instead of throwing any exception when the peer resource is diskless
                                         * (which might happen with older DRBD versions), we simply log a warning to
                                         * leave some trace of this behavior
                                         */
                                        errorReporter.logDebug(
                                            "Ignoring error caused by forget-peer for a diskless resource"
                                        );
                                    }
                                }
                            }
                            else
                            {
                                /*
                                 * we cannot call "drbdadm forget-peer" right now as that would also need to update
                                 * metadata. Since skipDisk is currently enabled, we cannot access the metadata
                                 * right now.
                                 * Instead, we store the node-id in ApiConsts.NAMESPC_STLT+ "/" +
                                 * InternalApiConsts.KEY_BACKUP_NODE_IDS_TO_RESET property so that a "forget-peer"
                                 * is executed later while we can confirm the deletion of the peer-resource in the
                                 * meantime
                                 */
                                Props rscProps = drbdRscData.getAbsResource().getProps();
                                try
                                {
                                    String oldIds = rscProps.getPropWithDefault(
                                        InternalApiConsts.KEY_DRBD_NODE_IDS_TO_RESET,
                                        ApiConsts.NAMESPC_STLT + "/" + InternalApiConsts.NAMESPC_DRBD,
                                        ""
                                    );
                                    String updatedIds = oldIds.isBlank() ?
                                        "" :
                                        oldIds + InternalApiConsts.KEY_BACKUP_NODE_ID_SEPERATOR;
                                    updatedIds += Integer.toString(otherRsc.getNodeId().value);
                                    rscProps.setProp(
                                        InternalApiConsts.KEY_DRBD_NODE_IDS_TO_RESET,
                                        updatedIds,
                                        ApiConsts.NAMESPC_STLT + "/" + InternalApiConsts.NAMESPC_DRBD
                                    );
                                }
                                catch (InvalidKeyException | InvalidValueException exc)
                                {
                                    throw new ImplementationError(exc);
                                }
                            }
                        }
                    }
                }

                if (drbdRscData.isAdjustRequired())
                {
                    if (!isDrbdRscUp(drbdRscData))
                    {
                        // currently we only run the blocked port check if the DRBD resource is down.
                        // we might want to change this in the future, especially as soon as the user
                        // can somehow trigger changing ports, where the DRBD resource will most likely
                        // be up and running but the new port might still be blocked by something else
                        checkBlockedPorts(drbdRscData);
                    }
                    adjustBuilder(drbdRscData)
                        .withSkipDisk(skipDisk)
                        .withRetryOnResizeNotAllowedDuringResync(true)
                        .withRestoreResFileOnFailure(true)
                        .adjust();
                }

                if (drbdRscData.getAbsResource()
                    .getStateFlags()
                    .isSet(Resource.Flags.RESTORE_FROM_SNAPSHOT) &&
                    !DrbdLayerUtils.isForceInitialSyncSet(drbdRscData))
                {
                    /*
                     * If forceInitialSync is set, we already created new metadata, so no resetting needed.
                     *
                     * Basically a similar scenario as "we have the current peer and ALL other peers were removed".
                     * See delete-case's forget-peer comment
                     */
                    String ids = drbdRscData.getAbsResource()
                        .getResourceDefinition()
                        .getProps()
                        .getProp(
                            InternalApiConsts.KEY_BACKUP_NODE_IDS_TO_RESET,
                            ApiConsts.NAMESPC_BACKUP_SHIPPING
                        );
                    forgetPeersCleanup(drbdRscData, ids);
                    stopCopiedCbt(drbdRscData);
                }
                if (drbdRscData.getAbsResource()
                    .getResourceDefinition()
                    .getFlags()
                    .isSet(ResourceDefinition.Flags.CLONING))
                {
                    /*
                     * The volumes finished cloning (DRBD is down while they clone), the controller clears the
                     * resource definition's flag only after the post-clone resize and balancing. A DRBD passthrough
                     * clone copied the source snapshot's metadata, including its changed block tracking.
                     */
                    stopCopiedCbt(drbdRscData);
                }

                recoverAfterSkipdisk(drbdRscData);

                setDevicePaths(drbdRscData);
                setReadOnlyForCbtSession(drbdRscData);
                if (!skipDisk)
                {
                    // mkfs must run after device paths were set
                    runPostInitializationIfNeeded(drbdRscData);
                }
            }
            catch (ExtCmdFailedException exc)
            {
                throw new ResourceException(
                    String.format("Failed to adjust DRBD resource %s", drbdRscData.getSuffixedResourceName()),
                    exc
                );
            }
        }
        return contProcess;
    }

    private DrbdadmAdjust adjustBuilder(DrbdRscData<Resource> drbdRscDataRef)
    {
        return new DrbdadmAdjust(errorReporter, drbdUtils, drbdResFileUtils, drbdRscDataRef);
    }

    private void runPostInitializationIfNeeded(DrbdRscData<Resource> drbdRscDataRef)
        throws StorageException
    {
        List<Integer> initializedVlmNrList = new ArrayList<>();
        for (DrbdVlmData<Resource> drbdVlmData : drbdRscDataRef.getVlmLayerObjects().values())
        {
            // check the flag first: an initialized volume definition might not have the InitialUptoDateOn
            // property (e.g. backup shipping removes it), and isInitialReplica throws without it
            if (!isVlmInitialized(drbdVlmData) && isInitialReplica(drbdVlmData))
            {
                initializedVlmNrList.add(drbdVlmData.getVlmNr().value);
            }
        }
        if (!initializedVlmNrList.isEmpty())
        {
            // The controller is notified only after the file system exists. Once it sets DRBD_INITIALIZED this
            // method is never entered again for these volumes, so a failure below must leave the flag unset to get
            // the file system created on the next run.

            // TODO we should move the mkfs outside of the devMgr, but that is a different issue/MR
            Resource rsc = drbdRscDataRef.getAbsResource();
            if (MkfsUtils.needsToCreateFs(rsc))
            {
                // we need to be primary even if autoPromote is deactivated to create the filesystem
                // regardless if we need to switch to primary and back afterwards or if we are already primary (i.e.
                // other volumes might already be in use), we still need to wait until the just created volume can
                // technically be set to primary before running mkfs
                waitForValidStateForPrimary(drbdRscDataRef);
                if (drbdRscDataRef.isPrimary())
                {
                    MkfsUtils.makeFileSystemOnMarked(errorReporter, extCmdFactory, rsc);
                }
                else
                {
                    /*
                     * primary needs to be done with --force since we might have configured quorum, but did not give
                     * DRBD enough time to connect to peers.
                     */
                    try (var ignored = drbdUtils.primaryAutoClose(drbdRscDataRef, true, false))
                    {
                        MkfsUtils.makeFileSystemOnMarked(errorReporter, extCmdFactory, rsc);
                    }
                    catch (ExtCmdFailedException exc)
                    {
                        throw new StorageException("Failed to become secondary again after creating filesystem", exc);
                    }
                }
            }
            sendNotifyCtrlVlmNrsWereInitialized(drbdRscDataRef, initializedVlmNrList);
        }
    }

    private void waitForValidStateForPrimary(DrbdRscData<Resource> drbdRscData) throws StorageException
    {
        try
        {
            final Object syncObj = new Object();
            synchronized (syncObj)
            {
                String rscNameStr = drbdRscData.getSuffixedResourceName();
                @Nullable DrbdResource drbdResource = drbdState.getDrbdResource(rscNameStr);
                if (drbdResource != null)
                {
                    ReadyForPrimaryNotifier resourceObserver = new ReadyForPrimaryNotifier(
                        rscNameStr,
                        syncObj,
                        !drbdRscData.getAbsResource().isDrbdDiskless()
                    );
                    drbdState.addObserver(resourceObserver, DrbdStateTracker.OBS_DISK);
                    try
                    {
                        // evaluate once per iteration: the events thread may change the state between two checks
                        boolean ready = resourceObserver.hasValidStateForPrimary(drbdResource);
                        long now = System.currentTimeMillis();
                        final long waitUntil = now + HAS_VALID_STATE_FOR_PRIMARY_TIMEOUT;
                        while (!ready && now < waitUntil)
                        {
                            syncObj.wait(waitUntil - now);
                            ready = resourceObserver.hasValidStateForPrimary(drbdResource);
                            now = System.currentTimeMillis();
                        }
                        if (!ready)
                        {
                            throw new StorageException(
                                "Device did not get ready within " + HAS_VALID_STATE_FOR_PRIMARY_TIMEOUT + "ms"
                            );
                        }
                    }
                    finally
                    {
                        drbdState.removeObserver(resourceObserver);
                    }
                }
            }
        }
        catch (NoInitialStateException exc)
        {
            throw new StorageException("No initial drbd state", exc);
        }
        catch (InterruptedException exc)
        {
            Thread.currentThread().interrupt();
            throw new StorageException("Interrupted", exc);
        }
    }

    private void sendNotifyCtrlVlmNrsWereInitialized(
        DrbdRscData<Resource> drbdRscDataRef,
        List<Integer> initializedVlmNrListRef
    )
    {
        String rscName = drbdRscDataRef.getResourceName().displayValue;
        byte[] data = interComSerializer
            .onewayBuilder(InternalApiConsts.API_NOTIFY_DRBD_SET_VLM_UP_TO_DATE)
            .notifyUpToDateVlm(rscName, initializedVlmNrListRef)
            .build();
        errorReporter.logTrace(
            "Notifying that we set DRBD volume UpToDate for resource: %s, volume(s): %s",
            rscName,
            initializedVlmNrListRef
        );
        controllerPeerConnector.getControllerPeer()
            .sendMessage(
                data,
                InternalApiConsts.API_NOTIFY_DRBD_SET_VLM_UP_TO_DATE
            );
    }

    private void setDevicePaths(DrbdRscData<Resource> drbdRscData) throws DatabaseException
    {
        // set device paths
        for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
        {
            StateFlags<Volume.Flags> vlmFlags = ((Volume) drbdVlmData.getVolume()).getFlags();
            if (vlmFlags.isSomeSet(
                Volume.Flags.DELETE,
                Volume.Flags.DRBD_DELETE,
                Volume.Flags.CLONING
            ))
            {
                // `drbdadm adjust` just deleted that volume or an exception was thrown.
                drbdVlmData.setExists(false);
            }
            else
            {
                drbdVlmData.setExists(true);
                drbdVlmData.setDevicePath(generateDevicePath(drbdVlmData));
                drbdVlmData.setSizeState(Size.AS_EXPECTED);
            }
        }
    }

    /**
     * The temporary resource of a CBT session is a read-only data path: its DRBD devices are set read-only, so a write
     * open fails before DRBD would auto-promote. Repeated on every run, as it is cheap and a device recreated by a
     * down/up loses the setting.
     */
    private void setReadOnlyForCbtSession(DrbdRscData<Resource> drbdRscData) throws StorageException
    {
        @Nullable String sessionSnapName;
        try
        {
            sessionSnapName = drbdRscData.getAbsResource()
                .getResourceDefinition()
                .getProps()
                .getProp(InternalApiConsts.KEY_CBT_SESSION_SNAPSHOT, InternalApiConsts.NAMESPC_INTERNAL_CBT);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        if (sessionSnapName != null)
        {
            List<String> devicePaths = new ArrayList<>();
            for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
            {
                @Nullable String devicePath = drbdVlmData.getDevicePath();
                if (drbdVlmData.exists() && devicePath != null)
                {
                    devicePaths.add(devicePath);
                }
            }
            if (!devicePaths.isEmpty() && drbdRscData.getAbsResource().isDrbdDiskless())
            {
                waitConnectForCbtSession(drbdRscData);
            }
            for (String devicePath : devicePaths)
            {
                Commands.genericExecutor(
                    extCmdFactory.create(),
                    new String[] {"blockdev", "--setro", devicePath},
                    "Failed to set the DRBD device " + devicePath + " of the CBT session read-only",
                    "Failed to set the DRBD device " + devicePath + " of the CBT session read-only"
                );
            }
        }
    }

    /**
     * blockdev has to open the device, and DRBD only lets a diskless device be opened while the snapshot node is
     * connected, which it usually is not yet right after the adjust. The open itself would wait for the connection,
     * but only for DRBD's auto-promote-timeout, and on older kernels (5.4) the waiting open even blocks the connect
     * it waits for. So wait here, where the device is not held open.
     */
    private void waitConnectForCbtSession(DrbdRscData<Resource> drbdRscData) throws StorageException
    {
        try
        {
            drbdUtils.waitConnectResource(drbdRscData, DrbdAdm.WAIT_CONNECT_RES_TIME);
        }
        catch (ExtCmdFailedException exc)
        {
            throw new StorageException(
                "The diskless DRBD resource " + drbdRscData.getSuffixedResourceName() +
                    " of the CBT session did not connect to the snapshot node",
                exc
            );
        }
    }

    private void recoverAfterSkipdisk(DrbdRscData<Resource> drbdRscData)
        throws ExtCmdFailedException, DatabaseException, InvalidKeyException
    {
        Props rscProps = drbdRscData.getAbsResource().getProps();
        String ids = rscProps
            .getProp(
                InternalApiConsts.KEY_DRBD_NODE_IDS_TO_RESET,
                ApiConsts.NAMESPC_STLT + "/" + InternalApiConsts.NAMESPC_DRBD
            );
        if (ids != null && !ids.isBlank())
        {
            forgetPeersCleanup(drbdRscData, ids);
        }

        rscProps.removeProp(
            InternalApiConsts.KEY_DRBD_NODE_IDS_TO_RESET,
            ApiConsts.NAMESPC_STLT + "/" + InternalApiConsts.NAMESPC_DRBD
        );
    }

    private void forgetPeersCleanup(DrbdRscData<Resource> drbdRscData, String ids)
        throws ExtCmdFailedException
    {
        List<String> nodeIds = new ArrayList<>();
        if (ids != null && !ids.isEmpty())
        {
            nodeIds.addAll(
                Arrays.asList(ids.split(InternalApiConsts.KEY_BACKUP_NODE_ID_SEPERATOR))
            );
        }

        for (DrbdRscData<Resource> rscData : drbdRscData.getRscDfnLayerObject().getDrbdRscDataList())
        {
            nodeIds.remove("" + rscData.getNodeId().value);
        }
        for (String strId : nodeIds)
        {
            int nodeId = Integer.parseInt(strId);
            if (drbdRscData.getNodeId().value != nodeId)
            {
                try
                {
                    drbdUtils.forgetPeer(drbdRscData.getSuffixedResourceName(), nodeId);
                    drbdRscData.setAdjustRequired(true);
                }
                catch (ExtCmdFailedException exc)
                {
                    errorReporter.logDebug("ignoring error in forget-peer %d after restoring", nodeId);
                }
            }
        }

        if (drbdRscData.isAdjustRequired())
        {
            drbdUtils.adjust(
                drbdRscData,
                false,
                false,
                false
            );
        }
    }

    private boolean needsNewMetaData(DrbdVlmData<Resource> drbdVlmData, @Nullable String drbdSetupStatusOut)
        throws StorageException
    {
        boolean isRscUp = drbdSetupStatusOut != null ?
            drbdSetupStatusOut.contains(drbdVlmData.getRscLayerObject().getSuffixedResourceName() + " role:") :
            drbdUtils.drbdSetupStatusRscIsUp(drbdVlmData.getRscLayerObject().getSuffixedResourceName());
        StateFlags<DrbdRscFlags> flags = drbdVlmData.getRscLayerObject().getFlags();
        return flags.isUnset(DrbdRscFlags.INITIALIZED) &&
            flags.isSet(DrbdRscFlags.FORCE_NEW_METADATA) &&
            !isRscUp;
    }

    private boolean areBothResizeFlagsSet(DrbdVlmData<Resource> drbdVlmData)
    {
        StateFlags<Volume.Flags> vlmFlags = ((Volume) drbdVlmData.getVolume()).getFlags();
        return vlmFlags.isSet(Volume.Flags.RESIZE, Volume.Flags.DRBD_RESIZE);
    }

    private boolean isNeitherResizeFlagsSet(DrbdVlmData<Resource> drbdVlmData)
    {
        StateFlags<Volume.Flags> vlmFlags = ((Volume) drbdVlmData.getVolume()).getFlags();
        return vlmFlags.isUnset(Volume.Flags.RESIZE, Volume.Flags.DRBD_RESIZE);
    }


    private boolean isFlagSet(DrbdVlmData<Resource> drbdVlmData, Volume.Flags... flagsRef)
    {
        StateFlags<Volume.Flags> vlmFlags = ((Volume) drbdVlmData.getVolume()).getFlags();
        return vlmFlags.isSet(flagsRef);
    }

    private boolean needsResize(DrbdVlmData<Resource> drbdVlmData) throws StorageException
    {
        // A resize should not be called on a resize without a disk
        // there was a bug in pre 0.9.2 versions where diskless would be chosen for the resize command
        boolean isResizeFlagSet = ((Volume) drbdVlmData.getVolume()).getFlags()
            .isSet(Volume.Flags.DRBD_RESIZE);
        boolean needsResize = isResizeFlagSet && drbdVlmData.hasDisk();

        /* No way to query DRBD size on Windows. The block
         * device only exists when it is Primary.
         */

        if (needsResize && Platform.isLinux())
        {
            long sizeInSectors = SysBlockUtils.getDrbdSizeInSectors(
                extCmdFactory,
                drbdVlmData.getVlmDfnLayerObject().getMinorNr().value
            );
            long actualSizeInKib = sizeInSectors / 2;
            if (drbdVlmData.getUsableSize() != actualSizeInKib)
            {
                if (drbdVlmData.getUsableSize() > actualSizeInKib)
                {
                    drbdVlmData.setSizeState(Size.TOO_SMALL);
                }
                else
                {
                    drbdVlmData.setSizeState(Size.TOO_LARGE);
                }
            }
            else
            {
                drbdVlmData.setSizeState(Size.AS_EXPECTED);
                needsResize = false;
            }
        }

        return needsResize;
    }

    private String generateDevicePath(DrbdVlmData<Resource> drbdVlmData)
    {
        return String.format(DRBD_DEVICE_PATH_FORMAT, drbdVlmData.getVlmDfnLayerObject().getMinorNr().value);
    }

    private void updateRequiresAdjust(DrbdRscData<?> drbdRscData)
    {
        drbdRscData.setAdjustRequired(
            adjustResourcesList == null || adjustResourcesList.contains(
                drbdRscData.getResourceName().displayValue.toLowerCase()));
    }

    private List<DrbdVlmData<Resource>> detachVolumesIfNecessary(DrbdRscData<Resource> drbdRscData)
        throws StorageException, DatabaseException
    {
        List<DrbdVlmData<Resource>> checkMetaData = new ArrayList<>();
        Resource rsc = drbdRscData.getAbsResource();
        if (!rsc.isDrbdDiskless() ||
            rsc.getStateFlags().isSet(Resource.Flags.DISK_REMOVING)
        )
        {
            // using a dedicated list to prevent concurrentModificationException
            List<DrbdVlmData<Resource>> volumesToDelete = new ArrayList<>();
            List<DrbdVlmData<Resource>> volumesToMakeDiskless = new ArrayList<>();

            for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
            {
                if (((Volume) drbdVlmData.getVolume()).getFlags().isSomeSet(
                    Volume.Flags.DELETE,
                    Volume.Flags.DRBD_DELETE,
                    Volume.Flags.CLONING
                ))
                {
                    if (drbdVlmData.hasDisk() && !drbdVlmData.hasFailed())
                    {
                        volumesToDelete.add(drbdVlmData);
                    }
                }
                else
                if (rsc.getStateFlags().isSet(Resource.Flags.DISK_REMOVING))
                {
                    if (drbdVlmData.hasDisk() && !drbdVlmData.hasFailed())
                    {
                        volumesToMakeDiskless.add(drbdVlmData);
                    }
                }
                else
                {
                    checkMetaData.add(drbdVlmData);
                }
            }
            for (DrbdVlmData<Resource> drbdVlmData : volumesToDelete)
            {
                detachDrbdVolume(drbdVlmData, false);
                drbdVlmData.setExists(false);
            }
            for (DrbdVlmData<Resource> drbdVlmData : volumesToMakeDiskless)
            {
                detachDrbdVolume(drbdVlmData, true);
                drbdVlmData.setExists(false);
            }

            if (!volumesToDelete.isEmpty() || !volumesToMakeDiskless.isEmpty())
            {
                drbdRscData.setAdjustRequired(true);
            }
        }
        return checkMetaData;
    }

    private void detachDrbdVolume(DrbdVlmData<Resource> drbdVlmData, boolean diskless) throws StorageException
    {
        errorReporter.logTrace(
            "Detaching volume %s/%d",
            drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
            drbdVlmData.getVlmNr().value
        );
        try
        {
            drbdUtils.detach(drbdVlmData, diskless);
            drbdVlmData.setHasDisk(false);
        }
        catch (ExtCmdFailedException exc)
        {
            throw new StorageException(
                String.format(
                    "Failed to detach DRBD volume %s/%d",
                    drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                    drbdVlmData.getVlmNr().value
                ),
                exc
            );
        }
    }

    private void shrinkVolumesIfNecessary(DrbdRscData<Resource> drbdRscData)
        throws StorageException, ResourceException
    {
        try
        {
            if (
                !drbdRscData.getAbsResource().getStateFlags()
                    .isSet(Resource.Flags.DRBD_DISKLESS)
            )
            {
                for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
                {
                    if (needsResize(drbdVlmData) && drbdVlmData.getSizeState().equals(Size.TOO_LARGE))
                    {
                        drbdUtils.resize(
                            drbdVlmData,
                            false, // we dont need to --assume-clean when shrinking...
                            drbdVlmData.getUsableSize()
                        );
                        // DO NOT set size.AS_EXPECTED as we most likely want to grow a little
                        // bit again once the layers below finished shrinking
                        drbdRscData.setAdjustRequired(true);
                    }
                }
            }
        }
        catch (ExtCmdFailedException exc)
        {
            throw new ResourceException(
                String.format("Failed to shrink DRBD resource %s", drbdRscData.getSuffixedResourceName()),
                exc
            );
        }
    }

    @Override
    public boolean isSuspendIoSupported()
    {
        return true;
    }

    @Override
    public void resumeIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException
    {
        var drbdRscDataRef = (DrbdRscData<Resource>) rscDataRef;
        if (drbdResFileUtils.doesResFileExist(drbdRscDataRef))
        {
            drbdUtils.resumeIo(drbdRscDataRef);
        }
        else
        {
            drbdUtils.resumeIoOnMinorNr(drbdRscDataRef);
        }
    }

    @Override
    public void suspendIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException
    {
        drbdUtils.suspendIo((DrbdRscData<Resource>) rscDataRef);
    }

    @Override
    public void updateSuspendState(AbsRscLayerObject<Resource> rscDataRef) throws StorageException, DatabaseException
    {
        try
        {
            DrbdResource drbdRscState = drbdState.getDrbdResource(rscDataRef.getSuffixedResourceName());
            rscDataRef.setIsSuspended(
                drbdRscState != null && drbdRscState.getSuspendedUser() != null &&
                    drbdRscState.getSuspendedUser()
            );
        }
        catch (NoInitialStateException exc)
        {
            throw new StorageException("Need initial DRBD state", exc);
        }
    }

    /**
     * A changed block tracking snapshot ({@link SnapshotDefinition.Flags#CBT}) writes DRBD's tracking bitmap to the
     * metadata before the snapshot below is taken ({@code cbt-flush}), so that the snapshot contains it, and starts
     * the next tracking interval with the snapshot's bookmark id afterwards ({@code cbt-start}). Both have to happen
     * within the I/O suspension of the snapshot. Other snapshots are left to the device handler.
     */
    @Override
    public boolean processSnapshot(AbsRscLayerObject<Snapshot> snapLayerDataRef, ApiCallRcImpl apiCallRcRef)
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        boolean processedChildren = false;
        @Nullable DrbdRscData<Resource> drbdRscData = getRscDataForCbtSnapshot(snapLayerDataRef);
        if (drbdRscData != null)
        {
            String bookmarkId = getCbtBookmarkId(snapLayerDataRef.getAbsResource().getSnapshotDefinition());
            List<DrbdVlmData<Resource>> vlmsToStart = new ArrayList<>();
            for (VolumeNumber vlmNr : snapLayerDataRef.getVlmLayerObjects().keySet())
            {
                @Nullable DrbdVlmData<Resource> drbdVlmData = drbdRscData.getVlmLayerObjects().get(vlmNr);
                // the snapshot stays to be taken until its last round trip: a volume whose interval already started
                // with this bookmark id is done
                if (drbdVlmData != null && !bookmarkId.equalsIgnoreCase(getCbtStatus(drbdVlmData).bookmarkId()))
                {
                    vlmsToStart.add(drbdVlmData);
                }
            }

            for (DrbdVlmData<Resource> drbdVlmData : vlmsToStart)
            {
                try
                {
                    drbdUtils.cbtFlush(drbdVlmData);
                }
                catch (ExtCmdFailedException exc)
                {
                    throw cbtFailed(drbdVlmData, "cbt-flush", ApiConsts.FAIL_CBT_START, exc);
                }
            }
            for (AbsRscLayerObject<Snapshot> child : snapLayerDataRef.getChildren())
            {
                resourceProcessorProvider.get().processSnapshot(child, apiCallRcRef);
            }
            processedChildren = true;
            for (DrbdVlmData<Resource> drbdVlmData : vlmsToStart)
            {
                try
                {
                    drbdUtils.cbtStart(drbdVlmData, bookmarkId);
                }
                catch (ExtCmdFailedException exc)
                {
                    throw cbtFailed(drbdVlmData, "cbt-start", ApiConsts.FAIL_CBT_START, exc);
                }
            }
        }
        return processedChildren;
    }

    /**
     * Returns the DRBD layer data of the live resource if the given snapshot is a CBT snapshot that is to be taken
     * now, i.e. while the resource is suspended. Otherwise {@code null}.
     */
    private @Nullable DrbdRscData<Resource> getRscDataForCbtSnapshot(AbsRscLayerObject<Snapshot> snapLayerDataRef)
    {
        @Nullable DrbdRscData<Resource> ret = null;
        Snapshot snap = snapLayerDataRef.getAbsResource();
        boolean cbtSnapshotToBeTaken = snap.getSnapshotDefinition().getFlags().isSet(SnapshotDefinition.Flags.CBT) &&
            snap.getTakeSnapshot() &&
            snap.getFlags().isUnset(Snapshot.Flags.DELETE);
        if (cbtSnapshotToBeTaken)
        {
            @Nullable Resource rsc = snap.getResourceDefinition().getResource(snap.getNodeName());
            if (rsc != null &&
                !rsc.getStateFlags().isSomeSet(Flags.INACTIVE, Flags.INACTIVE_PERMANENTLY, Flags.INACTIVATING))
            {
                Set<AbsRscLayerObject<Resource>> candidates = LayerRscUtils.getRscDataByLayer(
                    rsc.getLayerData(),
                    DeviceLayerKind.DRBD,
                    snapLayerDataRef.getResourceNameSuffix()::equals
                );
                if (candidates.size() == 1)
                {
                    AbsRscLayerObject<Resource> rscData = candidates.iterator().next();
                    // suspended in the first round trip, resumed in the third
                    if (rscData.exists() && rscData.getShouldSuspendIo())
                    {
                        ret = (DrbdRscData<Resource>) rscData;
                    }
                }
            }
        }
        return ret;
    }

    private static String getCbtBookmarkId(SnapshotDefinition snapDfnRef) throws StorageException
    {
        @Nullable String bookmarkId;
        try
        {
            bookmarkId = snapDfnRef.getSnapDfnProps().getProp(ApiConsts.KEY_CBT_ID, ApiConsts.NAMESPC_CBT);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        if (bookmarkId == null)
        {
            throw new StorageException(
                "The CBT snapshot " + snapDfnRef.getName().displayValue + " of resource " +
                    snapDfnRef.getResourceName().displayValue + " has no bookmark id"
            );
        }
        return bookmarkId;
    }

    /**
     * A resource restored, rolled back or cloned (passthrough) from a snapshot inherits the changed block tracking
     * record of the snapshot's metadata, which means nothing for this resource and occupies one of its bitmap slots:
     * stop it, so the tracking only runs after a CBT snapshot of this resource. Idempotent, as restore and clone run
     * this on every adjust until the controller clears their flag.
     */
    private void stopCopiedCbt(DrbdRscData<Resource> drbdRscDataRef) throws ExtCmdFailedException
    {
        /*
         * Not by the volumes' hasDisk(): that is the state before the adjust that attached the disks. DRBD is down
         * before a restore or clone, so hasDisk() is still false in the first run afterwards, and the controller can
         * clear the flag before a second run.
         */
        if (!drbdRscDataRef.getAbsResource().isDrbdDiskless() &&
            !drbdRscDataRef.isSkipDiskEnabled(stltCfgAccessor.getReadonlyProps()))
        {
            for (DrbdVlmData<Resource> drbdVlmData : drbdRscDataRef.getVlmLayerObjects().values())
            {
                @Nullable DrbdAdm.CbtStatus cbtStatus;
                try
                {
                    cbtStatus = drbdUtils.cbtStatus(drbdVlmData);
                }
                catch (ExtCmdFailedException | StorageException exc)
                {
                    // a DRBD without changed block tracking, or a volume without disk, has no record to stop
                    errorReporter.logDebug(
                        "Changed block tracking status of %s not available: %s",
                        drbdVlmData.getIdentifier(),
                        exc.getMessage()
                    );
                    cbtStatus = null;
                }
                if (cbtStatus != null && cbtStatus.isActive())
                {
                    errorReporter.logInfo(
                        "Stopping the changed block tracking %s copied from the snapshot to %s",
                        cbtStatus.bookmarkId(),
                        drbdVlmData.getIdentifier()
                    );
                    drbdUtils.cbtStop(drbdVlmData);
                }
            }
        }
    }

    private DrbdAdm.CbtStatus getCbtStatus(DrbdVlmData<Resource> drbdVlmDataRef) throws StorageException
    {
        try
        {
            return drbdUtils.cbtStatus(drbdVlmDataRef);
        }
        catch (ExtCmdFailedException exc)
        {
            // usually a DRBD version without changed block tracking
            throw cbtFailed(drbdVlmDataRef, "cbt-status", ApiConsts.FAIL_CBT_NOT_SUPPORTED, exc);
        }
    }

    private static StorageException cbtFailed(
        DrbdVlmData<Resource> drbdVlmDataRef,
        String cmdRef,
        long retCodeRef,
        ExtCmdFailedException exc
    )
    {
        return new StorageException(
            "Changed block tracking failed for volume " + drbdVlmDataRef.getVlmNr().value + " of resource '" +
                drbdVlmDataRef.getRscLayerObject().getSuffixedResourceName() + "': drbdsetup " + cmdRef + " failed",
            null,
            exc.getMessage(),
            retCodeRef == ApiConsts.FAIL_CBT_START ?
                "DRBD refuses to start the tracking while a resync is running or if no bitmap slot is free " +
                    "(the tracking needs one of the resource's peer slots)." :
                "Changed block tracking needs a DRBD version that supports it.",
            null,
            retCodeRef,
            exc
        );
    }

    private boolean hasExternalMd(DrbdVlmData<Resource> drbdVlmData)
    {
        return drbdVlmData.getMetaDiskPath() != null;
    }

    private boolean hasExternalMd(DrbdRscData<?> drbdRscDataRef)
    {
        return drbdRscDataRef.getChildren().size() > 1;
    }

    private boolean hasMetaData(DrbdVlmData<Resource> drbdVlmData)
        throws VolumeException
    {
        boolean externalMd = hasExternalMd(drbdVlmData);
        String metaDiskPath = externalMd ? drbdVlmData.getMetaDiskPath() : drbdVlmData.getDataDevice();

        boolean hasMetaData = false;
        if (metaDiskPath != null)
        {
            MdSuperblockBuffer mdUtils = new MdSuperblockBuffer();
            try
            {
                mdUtils.readObject(extCmdFactory, metaDiskPath, externalMd);
            }
            catch (IOException exc)
            {
                throw new VolumeException(
                    String.format(
                        "Failed to access DRBD super-block of volume %s/%d",
                        drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                        drbdVlmData.getVlmNr().value
                    ),
                    exc
                );
            }

            // Assume that meta data is there and do not create meta data if the check is disabled (checkMetaData),
            // except if there is no disk, because when adding a disk, meta data for a disk must be created
            // despite the DRBD logic still saying it is diskless
            hasMetaData = !drbdVlmData.checkMetaData() && drbdVlmData.hasDisk();
            if (!hasMetaData)
            {
                if (mdUtils.hasMetaData())
                {
                    boolean isMetaDataCorrupt;
                    try
                    {
                        isMetaDataCorrupt = !drbdUtils.hasMetaData(
                            metaDiskPath,
                            drbdVlmData.getVlmDfnLayerObject().getMinorNr().value,
                            externalMd ? "flex-external" : "internal"
                        );
                    }
                    catch (ExtCmdFailedException exc)
                    {
                        throw new VolumeException(
                            String.format(
                                "Failed to check DRBD meta-data integrity of volume %s/%d",
                                drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                                drbdVlmData.getVlmNr().value
                            ),
                            exc
                        );
                    }
                    if (isMetaDataCorrupt)
                    {
                        throw new VolumeException(
                            "Corrupted drbd-metadata",
                            null,
                            "Linstor has found existing DRBD meta data, " +
                                "but drbdmeta could not read them",
                            "Check if the DRBD-utils version matches the DRBD kernel version.",
                            null
                        );
                    }
                    else
                    {
                        hasMetaData = true;
                    }
                }
            }
        }
        else
        {
            errorReporter.logDebug("metaDiskPath == null in %s method hasMetaData", getClass().getCanonicalName());
        }
        errorReporter.logTrace("Found metadata: %s", hasMetaData);
        return hasMetaData;
    }

    private void createMetaData(DrbdVlmData<Resource> drbdVlmData)
        throws StorageException, ImplementationError, VolumeException
    {
        try
        {
            int bitmapBlockSizeKiB = MetaData.DRBD_DEFAULT_BM_BIT_COVER_kiB;
            final AbsVolume<?> absVlm = drbdVlmData.getVolume();
            if (absVlm instanceof Volume vlm)
            {
                final Props vlmProps = vlm.getProps();
                final @Nullable String valueStr = vlmProps.getProp(ApiConsts.KEY_BITMAP_BLOCK_SIZE);
                if (valueStr != null)
                {
                    try
                    {
                        bitmapBlockSizeKiB = Integer.parseInt(valueStr);
                    }
                    catch (NumberFormatException ignored)
                    {
                    }
                }
            }
            final int bitmapBlockSize;
            try
            {
                if (bitmapBlockSizeKiB <= 0)
                {
                    throw new ArithmeticException("Bitmap block size is negative or zero: " + bitmapBlockSizeKiB);
                }
                bitmapBlockSize = Math.multiplyExact(bitmapBlockSizeKiB, KIB_TO_B);
            }
            catch (ArithmeticException mathExc)
            {
                throw new StorageException(
                    "Unable to create DRBD meta data, " + bitmapBlockSizeKiB +
                    " is not a valid value for bitmap block size",
                    "Cannot create DRBD meta data with the specified bitmap block size",
                    "The bitmap block size is out of range",
                    "Specify a valid bitmap block size in kiB as the value of the associated property",
                    "The properties for specifying bitmap block size are " +
                    ApiConsts.KEY_BITMAP_BLOCK_SIZE + " or " + ApiConsts.KEY_BITMAP_BLOCK_SIZE_NEW_RESOURCE + ". " +
                    "Refer to LINSTOR documentation for information on which property is relevant for your use case.",
                    mathExc
                );
            }

            // only removing all resources (including diskless!) removes the DRBD_INITIALIZED flag.
            // see "Note: " comment in CtrlRscDeleteApiHelper's deleteDataInTransaction
            final boolean isVlmDfnInitialized = isVlmInitialized(drbdVlmData);
            // flag first, isInitialReplica throws if the property is missing (see runPostInitializationIfNeeded)
            final boolean isInitialReplica = !isVlmDfnInitialized && isInitialReplica(drbdVlmData);
            final boolean skipInitSync = DrbdLayerUtils.skipInitSync(drbdVlmData);
            // A thin replica that joins an already initialized volume definition must not claim to be UpToDate,
            // since the existing replicas might hold data. All thin replicas that are created before the volume
            // definition is initialized are equally empty and keep claiming to be UpToDate.
            final boolean attachInconsistent = skipInitSync && isVlmDfnInitialized;
            // only needed to avoid the full-sync of replicas that do not claim to be UpToDate
            @Nullable Long effectiveSizeInKiB = attachInconsistent ? drbdVlmData.getUsableSize() : null;

            drbdUtils.createMd(
                drbdVlmData,
                drbdVlmData.getRscLayerObject().getPeerSlots(),
                bitmapBlockSize,
                // new metadata on existing data (a restored backup or a failed snapshot rollback): create-md marks
                // all blocks as written then. For now only CBT needs this: with a cleared bitmap,
                // cbt-dump --mode=zero reports the data as never written and a full backup skips it. Obsolete once
                // we can inject the bitmap of the backup or snapshot into the new metadata.
                drbdVlmData.getRscLayerObject().getFlags().isSet(DrbdRscFlags.FORCE_NEW_METADATA),
                effectiveSizeInKiB
            );
            errorReporter.logInfo(
                "DRBD meta data created for %s/%d",
                drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                drbdVlmData.getVlmNr().getValue()
            );
            drbdVlmData.setMetaDataIsNew(true);

            DrbdRscData<Resource> drbdRscData = drbdVlmData.getRscLayerObject();
            drbdRscData.setAdjustRequired(true);

            boolean runSetGi = false;
            DrbdGiStringBuilder localNodeIdGiBuilder = new DrbdGiStringBuilder();
            DrbdGiStringBuilder otherNodeIdGiBuilder = new DrbdGiStringBuilder();
            if (isInitialReplica)
            {
                // same logic for both, thick and thin

                // random yes, but make sure to use the same random for all peerslots
                final String randomGid = GidGenerator.generateRandomGid();
                final String day0 = getCurrentGiFromVlmDfnProp(drbdVlmData);
                localNodeIdGiBuilder.withCurrentUUID(randomGid)
                    .withBitmapBaseDataUUID(day0)
                    .withConsistent(true)
                    .withUpToDate(true);
                // deliberately no currentUuid, not consistent and not UpToDate.
                otherNodeIdGiBuilder.withBitmapBaseDataUUID(day0);
                runSetGi = true;
            }
            else // non-initial replica
            {
                if (skipInitSync)
                {
                    final String day0 = getCurrentGiFromVlmDfnProp(drbdVlmData);
                    localNodeIdGiBuilder.withCurrentUUID(day0);
                    otherNodeIdGiBuilder.withCurrentUUID(day0);
                    if (!attachInconsistent)
                    {
                        localNodeIdGiBuilder.withUpToDate(true);
                    }
                    // else: we deliberately stay inconsistent (neither upToDate nor consistent flags are set).
                    // the unnecessary full-sync is avoided using --effective-size (which is not the same as
                    // DrbdOptions/ExactSize) and rs-discard-granularity.
                    runSetGi = true;
                }
                else
                {
                    // noop. thick non-initial replica just leaves metadata in NEW_UUID / just_created state.
                    runSetGi = false;
                }
            }

            if (runSetGi)
            {
                String metaDiskPath = drbdVlmData.getMetaDiskPath();
                boolean internal = false;
                if (metaDiskPath == null)
                {
                    // internal metadata
                    metaDiskPath = drbdVlmData.getDataDevice();
                    internal = true;
                }

                MinorNumber minorNr = drbdVlmData.getVlmDfnLayerObject().getMinorNr();
                final int localNodeId = drbdRscData.getNodeId().value;
                for (int nodeId = 0; nodeId <= NodeId.NODE_ID_MAX; nodeId++)
                {
                    drbdUtils.setGi(
                        new NodeId(nodeId),
                        minorNr,
                        metaDiskPath,
                        nodeId == localNodeId ? localNodeIdGiBuilder : otherNodeIdGiBuilder,
                        internal
                    );
                }
                errorReporter.logInfo(
                    "DRBD skipping initial sync for %s/%s",
                    drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                    drbdVlmData.getVlmNr().getValue()
                );
            }
        }
        catch (ExtCmdFailedException exc)
        {
            throw new VolumeException(
                String.format(
                    "Failed to create meta-data for DRBD volume %s/%d",
                    drbdVlmData.getRscLayerObject().getSuffixedResourceName(),
                    drbdVlmData.getVlmNr().value
                ),
                exc
            );
        }
        catch (GidGeneratorException | ValueOutOfRangeException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    /**
     * <p>Returns {@code true} iff the given {@code DrbdVlmData}'s NodeName matches the NodeName the controller
     * picked as initial UpToDate replica, regardless if the volume definition is already initialized or not.</p>
     */
    public static boolean isInitialReplica(DrbdVlmData<Resource> drbdVlmDataRef)
    {
        DrbdRscData<Resource> drbdRscData = drbdVlmDataRef.getRscLayerObject();
        return drbdRscData.getNodeName().value.equalsIgnoreCase(
            getInitialReplicaNodeName(drbdVlmDataRef.getVolume().getVolumeDefinition())
        );
    }

    public static boolean isVlmInitialized(DrbdVlmData<Resource> drbdVlmDataRef)
    {
        return drbdVlmDataRef.getVolume()
            .getVolumeDefinition()
            .getFlags()
            .isSet(VolumeDefinition.Flags.DRBD_INITIALIZED);
    }

    static String getInitialReplicaNodeName(VolumeDefinition vlmDfn)
    {
        @Nullable String val = vlmDfn.getProps()
            .getProp(InternalApiConsts.KEY_LINSTOR_DRBD_INITIAL_UPTODATE_ON);
        if (val == null)
        {
            throw new ImplementationError(
                InternalApiConsts.KEY_LINSTOR_DRBD_INITIAL_UPTODATE_ON + " was unexpectedly null"
            );
        }
        return val;
    }

    private String getCurrentGiFromVlmDfnProp(DrbdVlmData<Resource> drbdVlmData)
        throws ImplementationError, StorageException
    {
        String currentGi = null;
        try
        {
            currentGi = drbdVlmData.getVlmDfnLayerObject().getVolumeDefinition()
                .getProps().getProp(ApiConsts.KEY_DRBD_CURRENT_GI);
        }
        catch (InvalidKeyException invKeyExc)
        {
            throw new ImplementationError(
                "API constant contains an invalid key",
                invKeyExc
            );
        }
        if (currentGi == null)
        {
            int vlmNr = drbdVlmData.getVlmNr().value;
            throw new StorageException(
                "Meta data creation for resource '" +
                drbdVlmData.getRscLayerObject().getSuffixedResourceName() + "' volume " + vlmNr + " failed",
                getAbortMsg(drbdVlmData),
                "Volume " + vlmNr +
                    " of the resource uses a thin provisioning storage driver,\nbut no initial value for the DRBD" +
                    " current generation is set on the volume definition",
                """
                - Ensure that the initial DRBD current generation is set on the volume definition
                or
                - Recreate the volume definition""",
                "The key of the initial DRBD current generation property is:\n" +
                ApiConsts.KEY_DRBD_CURRENT_GI,
                null
            );
        }
        return currentGi;
    }

    private boolean isDrbdRscUp(DrbdRscData<Resource> drbdRscData)
    {
        boolean ret;
        try
        {
            @Nullable DrbdResource drbdRscState = drbdState.getDrbdResource(drbdRscData.getSuffixedResourceName());
            ret = drbdRscState != null;
        }
        catch (NoInitialStateException exc)
        {
            ret = false;
        }
        return ret;
    }

    private void updateResourceToCurrentDrbdState(DrbdRscData<Resource> drbdRscData)
        throws StorageException, DatabaseException
    {
        try
        {
            errorReporter.logTrace(
                "Synchronizing Linstor-state with DRBD-state for resource %s",
                drbdRscData.getSuffixedResourceName()
            );
            fillResourceState(drbdRscData);

            DrbdResource drbdRscState = drbdState.getDrbdResource(drbdRscData.getSuffixedResourceName());
            if (drbdRscState == null)
            {
                drbdRscData.setExists(false);
                for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
                {
                    drbdVlmData.setExists(false);
                }
            }
            else
            {
                drbdRscData.setExists(true);

                { // check drbdRole
                    Role rscRole = drbdRscState.getRole();
                    if (rscRole == Role.UNKNOWN)
                    {
                        drbdRscData.setAdjustRequired(true);
                    }
                    else
                    if (rscRole == Role.PRIMARY)
                    {
                        drbdRscData.setPrimary(true);
                    }
                }

                { // check promotion stuff, not used on Satellite yet
                    drbdRscData.setPromotionScore(drbdRscState.getPromotionScore());
                    drbdRscData.setMayPromote(drbdRscState.mayPromote());
                }

                { // check drbd connections
                    Resource localResource = drbdRscData.getAbsResource();
                    localResource.getResourceDefinition().streamResource()
                        .filter(otherRsc -> !otherRsc.equals(localResource))
                        .forEach(
                            otherRsc ->
                                {
                                    DrbdConnection drbdConn = drbdRscState.getConnection(
                                        otherRsc.getNode().getName().displayValue
                                    );
                                    if (drbdConn != null)
                                    {
                                        DrbdConnection.State connState = drbdConn.getState();
                                        switch (connState)
                                        {
                                            case STANDALONE, DISCONNECTING, UNCONNECTED,
                                                TIMEOUT, BROKEN_PIPE, NETWORK_FAILURE,
                                                PROTOCOL_ERROR, TEAR_DOWN, UNKNOWN ->
                                                drbdRscData.setAdjustRequired(true);
                                            case CONNECTING, CONNECTED -> {
                                                // no action needed
                                            }
                                            default -> throw new ImplementationError(
                                                "Missing switch case for enumeration value '" +
                                                connState.name() + "'",
                                                null
                                            );
                                        }
                                    }
                                    else
                                    {
                                        // Missing connection
                                        drbdRscData.setAdjustRequired(true);
                                    }
                                }
                        );
                }

                Map<VolumeNumber, DrbdVolume> drbdVolumes = drbdRscState.getVolumesMap();

                for (DrbdVlmData<Resource> drbdVlmData : drbdRscData.getVlmLayerObjects().values())
                {
                    { // check drbd-volume
                        DrbdVolume drbdVlmState = drbdVolumes.remove(drbdVlmData.getVlmNr());
                        if (drbdVlmState != null)
                        {
                            drbdVlmData.setExists(true);
                            DiskState diskState = drbdVlmState.getDiskState();

                            /*
                             *  The following line is commented out to prevent confusion
                             *  The problem is that this will be filled when the resource changes (thats nice)
                             *  but it will not be updated when an events2 event occurs.
                             *  Even if we can update this field upon an events2, we would then have to
                             *  update the whole DrbdVlmData, for which there is currently no mechanism
                             *  (apart from the EventSystem, but that does not allow such complex data
                             *  as layerData).
                             *
                             *  That means that the EventSystem converts events2 diskChange events as usual
                             *  (this sets on controller the volume_states accordingly), but
                             *  drbdVlmData.getDiskState() will stay the same for a long time. To prevent
                             *  this divergence, we simply do not set the diskstate here (until we might rework
                             *  the EventSystem somehow)
                             */
                            // drbdVlmData.setDiskState(diskState.toString());
                            switch (diskState)
                            {
                                case DISKLESS:
                                    if (!drbdVlmState.isClient())
                                    {
                                        drbdVlmData.setFailed(true);
                                        drbdRscData.setAdjustRequired(true);
                                        // if we are unintentionally diskless, we should check our metadata as soon as
                                        // we have our disk again
                                        drbdVlmData.setCheckMetaData(true);
                                    }
                                    else
                                    {
                                        drbdVlmData.setCheckMetaData(false);
                                    }
                                    break;
                                case DETACHING:
                                    // TODO: May be a transition from storage to client
                                    // fall-through
                                case FAILED:
                                    drbdVlmData.setFailed(true);
                                    // fall-through
                                case NEGOTIATING:
                                    // fall-through
                                case UNKNOWN:
                                    // The local disk state should not be unknown,
                                    // try adjusting anyways
                                    drbdRscData.setAdjustRequired(true);
                                    break;
                                case UP_TO_DATE:
                                    // fall-through
                                case CONSISTENT:
                                    // fall-through
                                case INCONSISTENT:
                                    // fall-through
                                case OUTDATED:
                                    drbdVlmData.setHasMetaData(true);
                                    // No additional check for existing meta data is required
                                    drbdVlmData.setCheckMetaData(false);

                                    drbdVlmData.setFailed(false);
                                    // fall-through
                                case ATTACHING:
                                    drbdVlmData.setHasDisk(true);
                                    break;
                                default:
                                    throw new ImplementationError(
                                        "Missing switch case for enumeration value '" +
                                        diskState.name() + "'",
                                        null
                                    );
                            }
                        }
                        else
                        {
                            // Missing volume, adjust the resource
                            drbdRscData.setAdjustRequired(true);
                            drbdVlmData.setExists(false);
                        }
                    }

                    drbdVlmData.setMetaDataIsNew(false);
                }
                if (!drbdVolumes.isEmpty())
                {
                    // The DRBD resource has additional unknown volumes,
                    // adjust the resource
                    drbdRscData.setAdjustRequired(true);
                }

                drbdRscData.setIsSuspended(
                    drbdRscState.getSuspendedUser() == null ?
                        false :
                        drbdRscState.getSuspendedUser()
                );
            }
        }
        catch (IllegalArgumentException exc)
        {
            throw new ImplementationError(exc);
        }
        catch (NoInitialStateException exc)
        {
            throw new StorageException("Need initial DRBD state", exc);
        }
    }

    private void fillResourceState(DrbdRscData<Resource> drbdRscData)
    {
        Resource localResource = drbdRscData.getAbsResource();

        boolean isRscDisklessFlagSet = localResource.getStateFlags().isSet(Resource.Flags.DRBD_DISKLESS);

        Iterator<DrbdVlmData<Resource>> drbdVlmDataIter = drbdRscData.getVlmLayerObjects().values().iterator();
        while (drbdVlmDataIter.hasNext())
        {
            DrbdVlmData<Resource> drbdVlmData = drbdVlmDataIter.next();

            if (isRscDisklessFlagSet)
            {
                drbdVlmData.setCheckMetaData(false);
            }
        }
    }



    private List<String> regenerateAllResFile(Set<AbsRscLayerObject<Resource>> rscDataList)
    {
        List<String> notGeneratedList = new ArrayList<>();
        for (AbsRscLayerObject<Resource> rscLayerObject : rscDataList)
        {
            DrbdRscData<Resource> drbdRscData = (DrbdRscData<Resource>) rscLayerObject;
            try
            {
                if (drbdRscData.isResFileReady() &&
                    !drbdRscData.getAbsResource().getStateFlags().isSomeSet(Flags.DRBD_DELETE, Flags.DELETE, Flags.INACTIVE))
                {
                    drbdResFileUtils.regenerateResFile(drbdRscData);
                }
                else
                {
                    notGeneratedList.add(drbdRscData.getResourceName().displayValue.toLowerCase());
                }
            }
            catch (StorageException exc)
            {
                errorReporter.reportError(exc);
                notGeneratedList.add(drbdRscData.getResourceName().displayValue.toLowerCase());
            }
        }
        return notGeneratedList;
    }

    /*
     * DELETE method and its utilities
     */
    public static String getAbortMsg(DrbdRscData<Resource> drbdRscData)
    {
        return "Operations on resource '" + drbdRscData.getSuffixedResourceName() + "' were aborted";
    }

    private String getAbortMsg(DrbdVlmData<Resource> drbdVlmData)
    {
        return "Operations on volume " + drbdVlmData.getVlmNr().value + " of resource '" +
            drbdVlmData.getRscLayerObject().getSuffixedResourceName() + "' were aborted";
    }

    @Override
    public @Nullable LocalPropsChangePojo setLocalNodeProps(Props localNodePropsRef)
    {
        // ignored
        return null;
    }

    @Override
    public boolean isDeleteFlagSet(AbsRscLayerObject<?> rscDataRef)
    {
        if (!(rscDataRef instanceof DrbdRscData))
        {
            throw new ImplementationError(
                "method called with unexpected rscData: " + rscDataRef.getClass().getCanonicalName()
            );
        }
        boolean isDeleteFlagSet;
        AbsResource<?> absRsc = rscDataRef.getAbsResource();
        if (absRsc instanceof Resource)
        {
            @SuppressWarnings("unchecked")
            DrbdRscData<Resource> drbdRscData = (DrbdRscData<Resource>) rscDataRef;
            isDeleteFlagSet = shouldDrbdDeviceBeDeleted(drbdRscData);
        }
        else
        {
            isDeleteFlagSet = false; // DRBD does not manage snapshots
        }

        return isDeleteFlagSet;
    }

    @Override
    public CloneSupportResult getCloneSupport(
        AbsRscLayerObject<?> sourceRscDataRef,
        AbsRscLayerObject<?> targetRscDataRef
    )
    {
        final CloneSupportResult ret;
        final boolean isSourceDrbd = sourceRscDataRef.getLayerKind().equals(DeviceLayerKind.DRBD);
        final boolean isTargetDrbd = targetRscDataRef.getLayerKind().equals(DeviceLayerKind.DRBD);
        if (isSourceDrbd)
        {
            final boolean hasSourceInternalMd = !hasExternalMd((DrbdRscData<?>) sourceRscDataRef);
            if (isTargetDrbd)
            {
                // passthrough is an option, but only if both agree on internal or external MD.
                final boolean hasTargetInternalMd = !hasExternalMd((DrbdRscData<?>) targetRscDataRef);

                if (hasSourceInternalMd == hasTargetInternalMd)
                {
                    ret = CloneSupportResult.PASSTHROUGH;
                }
                else
                {
                    ret = CloneSupportResult.TRUE;
                }
            }
            else
            {
                if (hasSourceInternalMd)
                {
                    ret = CloneSupportResult.TRUE;
                }
                else
                {
                    // if source has external MD and target has no DRBD at all, we can use PASSTHROUGH
                    ret = CloneSupportResult.PASSTHROUGH;
                }
            }
        }
        else
        {
            if (isTargetDrbd)
            {
                ret = CloneSupportResult.TRUE;
            }
            else
            {
                throw new ImplementationError("Neither source, nor target is a DRBD resource");
            }
        }
        return ret;
    }

    private void cloneLastKnownBlockDeviceFile(int srcMinorNr, int tgtMinorNr) throws IOException
    {
        String srcPath = String.format("/var/lib/drbd/drbd-minor-%d.lkbd", srcMinorNr);
        String tgtPath = String.format("/var/lib/drbd/drbd-minor-%d.lkbd", tgtMinorNr);

        Files.copy(Path.of(srcPath), Path.of(tgtPath), StandardCopyOption.REPLACE_EXISTING);
    }

    /**
     * If we clone from ZFS -> LVM, the LVM volume will be larger and the dd drbd metadata will not be at the device end
     * Therefore we have to make sure the metadata gets moved to the end.
     * DRBD keeps a .lkbd file in /var/lib/drbd that stores the last known metadata path/offset, we have to clone this
     * file to the new resource and afterward call drbdmeta check-resize (which will move the metadata to the end).
     */
    @Override
    public void processAfterClone(
        VlmProviderObject<Snapshot> vlmSrc,
        VlmProviderObject<Resource> vlmTgt,
        String clonedPath
    )
        throws StorageException
    {
        DrbdVlmData<Resource> drbdVlmData = (DrbdVlmData<Resource>) vlmTgt;
        try
        {
            /*
             * The clone source is a snapshot, which has no DRBD minor: the last known block device file belongs to the
             * DRBD device of the source resource the snapshot was taken from (on this node).
             */
            Snapshot srcSnap = vlmSrc.getRscLayerObject().getAbsResource();
            @Nullable Resource srcRsc = srcSnap.getResourceDefinition().getResource(srcSnap.getNodeName());
            @Nullable AbsRscLayerObject<Resource> srcDrbdLayer = null;
            if (srcRsc != null)
            {
                srcDrbdLayer = LayerRscUtils.getRscDataByLayer(srcRsc.getLayerData(), DeviceLayerKind.DRBD)
                    .stream()
                    .findFirst()
                    .orElse(null);
            }
            if (srcDrbdLayer != null)
            {
                DrbdVlmData<Resource> drbdSrcVlmData = (DrbdVlmData<Resource>) srcDrbdLayer.getVlmProviderObject(
                    drbdVlmData.getVlmNr());
                if (!hasExternalMd(drbdSrcVlmData))
                {
                    // only internal metadata needs to be possibly moved.
                    String metaDiskPath = drbdVlmData.getDataDevice() != null ?
                        drbdVlmData.getDataDevice() : clonedPath;
                    if (metaDiskPath != null)
                    {
                        int srcMinorNr = drbdSrcVlmData.getVlmDfnLayerObject().getMinorNr().value;
                        int tgtMinorNr = drbdVlmData.getVlmDfnLayerObject().getMinorNr().value;
                        cloneLastKnownBlockDeviceFile(srcMinorNr, tgtMinorNr);
                        drbdUtils.drbdMetaCheckResize(metaDiskPath, tgtMinorNr);
                    }
                    else
                    {
                        errorReporter.logInfo("drbdmeta-check-resize: Skipping because MD device path is null.");
                    }
                }
            }
        }
        catch (IOException ioExc)
        {
            throw new StorageException("clone DRBD last known block device file failed.", ioExc);
        }
        catch (ExtCmdFailedException exc)
        {
            throw new StorageException("drbdmeta check-resize failed", exc);
        }
    }

    private void checkBlockedPorts(DrbdRscData<Resource> drbdRscDataRef)
        throws BlockedPortsException, StorageException
    {
        // check the ports on the local IP addresses DRBD will actually bind to (resolved by the same logic as the
        // res file generation, i.e. connection paths, PrefNic, etc.). Briefly binding 0.0.0.0 instead is not
        // reliable on all platforms: on Windows a wildcard bind does not conflict with a socket already listening
        // on a specific address, so blocked ports would go undetected there.
        //
        // the controller (currently) only has 1 list of blocked ports, not one per IP / NetIf. Therefore a port
        // that is blocked on any of the local bind addresses is reported as blocked on this node.
        Set<InetAddress> bindAddrs = ConfFileBuilder.getLocalBindAddresses(
            drbdRscDataRef,
            DrbdResourceFileUtils.getPeerRscDataList(drbdRscDataRef),
            stltCfgAccessor.getReadonlyProps(),
            errorReporter
        );
        Iterator<InetAddress> bindAddrsIt = bindAddrs.iterator();
        while (bindAddrsIt.hasNext())
        {
            InetAddress bindAddr = bindAddrsIt.next();
            if (!TcpPortUtils.isIpAddressLocallyAssigned(bindAddr))
            {
                // binding this IP fails regardless of the chosen port, so reporting its ports as blocked would
                // only cause pointless port repicking. DRBD will run into its own, more descriptive error instead
                errorReporter.logWarning(
                    "DrbdLayer: IP address %s of resource %s is not assigned on this node. Skipping port " +
                        "availability check for this address.",
                    bindAddr.getHostAddress(),
                    drbdRscDataRef.getSuffixedResourceName()
                );
                bindAddrsIt.remove();
            }
        }
        // if no bind address could be determined, getBlockedPortsAsIntList falls back to checking on 0.0.0.0
        List<Integer> blockedPorts = TcpPortUtils.getBlockedPortsAsIntList(
            errorReporter,
            bindAddrs,
            drbdRscDataRef.getTcpPortList()
        );
        if (!blockedPorts.isEmpty())
        {
            errorReporter.logWarning(
                "DrbdLayer: Port%s %s blocked by external process. Notifying Controller.",
                blockedPorts.size() == 1 ? "" : "s",
                blockedPorts.toString()
            );
            throw new BlockedPortsException(drbdRscDataRef, blockedPorts, ApiConsts.FAIL_PORT_BLOCKED_DRBD_ADJUST);
        }
    }

    @Override
    public DeviceLayerKind getKind()
    {
        return DeviceLayerKind.DRBD;
    }
}
