package com.linbit.linstor.api.interfaces.serializer;

import com.linbit.linstor.api.ApiCallRc;
import com.linbit.linstor.api.SpaceInfo;
import com.linbit.linstor.core.apicallhandler.controller.internal.helpers.AtomicUpdateSatelliteData;
import com.linbit.linstor.core.cfg.StltConfig;
import com.linbit.linstor.core.identifier.SharedStorPoolName;
import com.linbit.linstor.core.objects.ExternalFile;
import com.linbit.linstor.core.objects.Node;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.remotes.AbsRemote;
import com.linbit.linstor.core.pojos.LocalPropsChangePojo;
import com.linbit.linstor.storage.LsBlkEntry;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.storage.kinds.RaidLevel;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public interface CtrlStltSerializer extends CommonSerializer
{
    @Override
    CtrlStltSerializerBuilder headerlessBuilder();

    @Override
    CtrlStltSerializerBuilder onewayBuilder(String apiCall);

    @Override
    CtrlStltSerializerBuilder apiCallBuilder(String apiCall, Long apiCallId);

    @Override
    CtrlStltSerializerBuilder answerBuilder(String msgContent, Long apiCallId);

    @Override
    CtrlStltSerializerBuilder completionBuilder(Long apiCallId);

    interface CtrlStltSerializerBuilder extends CommonSerializerBuilder
    {
        /*
         * Controller -> Satellite
         */
        CtrlStltSerializerBuilder notifyUpToDateVlm(String rscNameRef, List<Integer> vlmNrList);

        CtrlStltSerializerBuilder authMessage(UUID nodeUuid, String nodeName, byte[] sharedSecret, UUID ctrlUuid);

        CtrlStltSerializerBuilder authTokenMessage(String authToken);

        CtrlStltSerializerBuilder changedData(AtomicUpdateSatelliteData atomicUpdateDataRef);

        CtrlStltSerializerBuilder changedNode(UUID nodeUuid, String nodeName);
        CtrlStltSerializerBuilder changedResource(UUID rscUuid, String rscName);

        CtrlStltSerializerBuilder changedStorPool(UUID storPoolUuid, String nodeName, String storPoolName);
        CtrlStltSerializerBuilder changedSnapshot(String rscName, UUID snapshotUuid, String snapshotName);

        CtrlStltSerializerBuilder changedConfig(StltConfig stltConfig) throws IOException;

        CtrlStltSerializerBuilder changedExtFile(UUID extFileUUID, String extFileNameRef);
        CtrlStltSerializerBuilder changedRemote(UUID remoteUUID, String remoteNameRef);

        CtrlStltSerializerBuilder controllerData(long fullSyncTimestamp, long updateId);
        CtrlStltSerializerBuilder node(
            Node node,
            Collection<Node> relatedNodes,
            long fullSyncTimestamp,
            long updateId
        );
        CtrlStltSerializerBuilder deletedNode(String nodeNameStr, long fullSyncTimestamp, long updateId);
        CtrlStltSerializerBuilder resource(Resource localResource, long fullSyncTimestamp, long updateId);
        CtrlStltSerializerBuilder deletedResource(String rscNameStr, long fullSyncTimestamp, long updateId);
        CtrlStltSerializerBuilder storPool(StorPool storPool, long fullSyncTimestamp, long updateId);

        CtrlStltSerializerBuilder deletedStorPool(
            String nodeNameRef,
            String storPoolNameRef,
            long fullSyncTimestamp,
            long updateId
        );
        CtrlStltSerializerBuilder snapshot(Snapshot snapshot, long fullSyncId, long updateId);
        CtrlStltSerializerBuilder endedSnapshot(
            String resourceNameStr,
            String snapshotNameStr,
            long fullSyncId,
            long updateId
        );

        CtrlStltSerializerBuilder fullSync(
            Set<Node> nodeSet,
            Set<StorPool> storPools,
            Set<Resource> resources,
            Set<Snapshot> snapshots,
            Set<ExternalFile> externalFilesRef,
            Set<AbsRemote> remotes,
            long timestamp,
            long updateId
        );

        CommonSerializerBuilder externalFile(
            ExternalFile extFileRef,
            boolean includeContent,
            long fullSyncIdRef,
            long updateIdRef
        );
        CommonSerializerBuilder deletedExternalFile(String extFileNameStrRef, long fullSyncIdRef, long updateIdRef);

        CommonSerializerBuilder remote(
            AbsRemote remoteRef,
            long fullSyncIdRef,
            long updateIdRef
        );

        CommonSerializerBuilder deletedRemote(
            String remoteNameRef,
            long fullSyncIdRef,
            long updateIdRef
        );

        CtrlStltSerializerBuilder grantsharedStorPoolLocks(Set<SharedStorPoolName> locksRef);

        /*
         * Satellite -> Controller
         */
        CtrlStltSerializerBuilder notifyNodeApplied(Node node);
        CtrlStltSerializerBuilder updateLocalProps(LocalPropsChangePojo pojoRefRef);

        CtrlStltSerializerBuilder notifyResourceApplied(
            Resource resource
        );
        CtrlStltSerializerBuilder notifyResourceFailed(
            Resource resource,
            ApiCallRc apiCallRc
        );

        CtrlStltSerializerBuilder notifyForgetPeersResult(
            Resource rscRef,
            Collection<Integer> forgottenNodeIdsRef,
            Collection<Integer> occupiedNodeIdsRef
        );

        CommonSerializerBuilder notifySnapshotRollbackResult(
            Resource rscRef,
            ApiCallRc apiCallRcRef,
            boolean successRef
        );

        CtrlStltSerializerBuilder notifyCloneUpdate(
            String rscName,
            int vlmNr,
            boolean successRef
        );

        CtrlStltSerializerBuilder notifyBackupShipped(
            SnapshotDefinition.Key snapKey,
            boolean successRef,
            Set<Integer> ports,
            String remoteName
        );

        CtrlStltSerializerBuilder notifyBackupShippingId(
            Snapshot snap,
            String backupName,
            String uploadId,
            String remoteName
        );

        CtrlStltSerializerBuilder notifyBackupShippingWrongPorts(
            String remoteName,
            String snapName,
            String rscName,
            Set<Integer> ports
        );

        CtrlStltSerializerBuilder notifyBackupRcvReady(
            String remoteName,
            String snapName,
            String rscName,
            String nodeName
        );

        CtrlStltSerializerBuilder notifyBackupShippingFinished(String rscName, String snapName, String remoteName);

        CtrlStltSerializerBuilder requestControllerUpdate();
        CtrlStltSerializerBuilder requestNodeUpdate(UUID nodeUuid, String nodeName);
        CtrlStltSerializerBuilder requestResourceUpdate(UUID rscUuid, String nodeName, String rscName);
        CtrlStltSerializerBuilder requestStoragePoolUpdate(UUID storPoolUuid, String nodeNameRef, String storPoolName);
        CtrlStltSerializerBuilder requestSnapshotUpdate(
            String rscName,
            UUID snapshotUuid,
            String snapshotName
        );
        CtrlStltSerializerBuilder requestSharedStorPoolLocks(Set<SharedStorPoolName> sharedSPLocksRef);
        CommonSerializerBuilder requestExternalFileUpdate(UUID extFileUuidRef, String extFileNameRef);

        CommonSerializerBuilder requestRemoteUpdate(UUID remoteUuidRef, String remoteNameRef);

        CtrlStltSerializerBuilder updateFreeCapacities(Map<StorPool, SpaceInfo> spaceInfoMap);

        CtrlStltSerializerBuilder cryptKey(
            byte[] masterKey,
            byte[] cryptHash,
            byte[] cryptSalt,
            byte[] encKey,
            long timestamp,
            long updateId
        );

        CommonSerializerBuilder storPoolApplied(
            StorPool storPoolRef,
            SpaceInfo spaceInfoRef,
            boolean supportsSnapshotsRef
        );

        CtrlStltSerializerBuilder stltConfigApplied(boolean success) throws IOException;

        CtrlStltSerializerBuilder requestPhysicalDevices(boolean filter);
        CtrlStltSerializerBuilder physicalDevices(
            List<LsBlkEntry> entries
        );
        CtrlStltSerializerBuilder createDevicePool(
            List<String> devicePaths,
            DeviceProviderKind providerKindRef,
            RaidLevel raidLevel,
            String poolName,
            boolean vdoEnabled,
            long vdoLogicalSizeKib,
            long vdoSlabSizeKib,
            boolean sed,
            List<String> sedPasswords,
            final List<String> pvCreateArguments,
            final List<String> vgCreateArguments,
            final List<String> lvCreateArguments,
            final List<String> zpoolCreateArguments
        );

        CtrlStltSerializerBuilder deleteDevicePool(
            List<String> devicePaths,
            DeviceProviderKind providerKindRef,
            String poolName
        );

        CtrlStltSerializerBuilder archiveLogs(long ageDays);

        @Override
        CtrlStltSerializerBuilder drbdReactorExecResponse(int exitCode, byte[] stdout, byte[] stderr);
    }
}
