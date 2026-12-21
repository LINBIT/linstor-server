package com.linbit.linstor.layer.luks;

import com.linbit.ImplementationError;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.LinStorException;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.DecryptionHelper;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.StltSecurityObjects;
import com.linbit.linstor.core.devmgr.DeviceHandler;
import com.linbit.linstor.core.devmgr.DeviceHandler.CloneStrategy;
import com.linbit.linstor.core.devmgr.exceptions.ResourceException;
import com.linbit.linstor.core.devmgr.exceptions.VolumeException;
import com.linbit.linstor.core.objects.AbsResource;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Resource.Flags;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.SnapshotDefinition;
import com.linbit.linstor.core.objects.SnapshotVolume;
import com.linbit.linstor.core.objects.SnapshotVolumeDefinition;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.pojos.LocalPropsChangePojo;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.event.common.ResourceState;
import com.linbit.linstor.layer.DeviceLayer;
import com.linbit.linstor.layer.ReadOnlyOpener;
import com.linbit.linstor.layer.ReadOnlySnapshotHandle;
import com.linbit.linstor.layer.dmsetup.DmSetupUtils;
import com.linbit.linstor.layer.utils.LayerVlmSizeUtils;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.luks.LuksRscData;
import com.linbit.linstor.storage.data.adapter.luks.LuksVlmData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject.Size;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.storage.utils.Commands;
import com.linbit.linstor.storage.utils.LayerUtils;
import com.linbit.linstor.utils.layer.LayerVlmUtils;
import com.linbit.utils.Base64;
import com.linbit.utils.ShellUtils;

import jakarta.inject.Inject;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;

@Singleton
public class LuksLayer implements DeviceLayer
{
    // always use DEVICE_COPY as it keeps the resource thin in the beginning
    private static final Set<DeviceHandler.CloneStrategy> SUPPORTED_CLONE_STRATS = Collections.singleton(
        DeviceHandler.CloneStrategy.DEVICE_COPY
    );

    private final CryptSetupCommands cryptSetup;
    private final Provider<DeviceHandler> resourceProcessorProvider;
    private final ExtCmdFactory extCmdFactory;
    private final ErrorReporter errorReporter;
    private final StltSecurityObjects secObjs;
    private final DecryptionHelper decryptionHelper;
    private final StltConfigAccessor stltConfigAccessor;

    @Inject
    public LuksLayer(
        CryptSetupCommands cryptSetupRef,
        ExtCmdFactory extCmdFactoryRef,
        Provider<DeviceHandler> resourceProcessorRef,
        ErrorReporter errorReporterRef,
        StltSecurityObjects secObjsRef,
        DecryptionHelper decryptionHelperRef,
        StltConfigAccessor stltConfigAccessorRef
    )
    {
        cryptSetup = cryptSetupRef;
        extCmdFactory = extCmdFactoryRef;
        resourceProcessorProvider = resourceProcessorRef;
        errorReporter = errorReporterRef;
        secObjs = secObjsRef;
        decryptionHelper = decryptionHelperRef;
        stltConfigAccessor = stltConfigAccessorRef;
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
        // no-op
    }

    @Override
    public boolean resourceFinished(AbsRscLayerObject<Resource> layerDataRef)
    {
        StateFlags<Flags> rscFlags = layerDataRef.getAbsResource().getStateFlags();
        if (rscFlags.isSet(Resource.Flags.DELETE))
        {
            resourceProcessorProvider.get().sendResourceDeletedEvent(layerDataRef);
        }
        else
        {
            boolean isActive = rscFlags.isSet(Resource.Flags.INACTIVE);
            resourceProcessorProvider.get().sendResourceCreatedEvent(
                layerDataRef,
                new ResourceState(
                    isActive,
                    // no (drbd) connections to peers
                    Collections.emptyMap(),
                    // we could check here if one of your LuksVlms is open - but this method is only called
                    // right after the creation, where nothing can be in use now.
                    false,
                    isActive,
                    null,
                    null
                )
            );
        }
        return true;
    }

    @Override
    public void clearCache() throws StorageException
    {
        // no-op
    }

    @Override
    public @Nullable LocalPropsChangePojo setLocalNodeProps(Props localNodeProps)
    {
        // no-op
        return null;
    }

    @Override
    public boolean isSuspendIoSupported()
    {
        return true;
    }

    @Override
    public void suspendIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException, StorageException
    {
        DmSetupUtils.suspendIo(
            errorReporter,
            extCmdFactory,
            rscDataRef,
            true,
            null
        );
    }

    @Override
    public void resumeIo(AbsRscLayerObject<Resource> rscDataRef, boolean ignoredAsRootLayerRef)
        throws ExtCmdFailedException, StorageException
    {
        DmSetupUtils.suspendIo(errorReporter, extCmdFactory, rscDataRef, false, null);
    }

    @Override
    public void updateSuspendState(AbsRscLayerObject<Resource> rscDataRef)
        throws DatabaseException, ExtCmdFailedException
    {
        rscDataRef.setIsSuspended(DmSetupUtils.isSuspended(extCmdFactory, rscDataRef));
    }

    @Override
    public void processResource(
        AbsRscLayerObject<Resource> rscData,
        ApiCallRcImpl apiCallRc
    )
        throws StorageException, ResourceException, VolumeException, DatabaseException
    {
        LuksRscData<Resource> luksRscData = (LuksRscData<Resource>) rscData;
        StateFlags<Flags> flags = luksRscData.getAbsResource().getStateFlags();
        boolean deleteRsc = flags.isSomeSet(Resource.Flags.DELETE, Resource.Flags.DISK_REMOVING);
        boolean deactivateRsc = flags.isSet(Resource.Flags.INACTIVE);

        boolean failedMissingDecryptedPassphrase = false;

        for (LuksVlmData<Resource> vlmData : luksRscData.getVlmLayerObjects().values())
        {
            StateFlags<Volume.Flags> vlmFlags = ((Volume) vlmData.getVolume()).getFlags();
            // a volume that is being cloned is handled like a deleted one: it must not be (or stay) opened
            boolean deleteVlm = deleteRsc || vlmFlags.isSomeSet(Volume.Flags.DELETE, Volume.Flags.CLONING);
            vlmData.setDataDevice(vlmData.getSingleChild().getDevicePath());

            @Nullable byte[] decryptedPassphrase = vlmData.getDecryptedPassword();
            if (deleteVlm || deactivateRsc)
            {
                /*
                 * checking if the luks device is open or to close it does *not* require the volume's (decrypted)
                 * passphrase to be set. We can freely run those operations.
                 */
                String identifier = getIdentifier(vlmData);

                boolean wasOpen = cryptSetup.isOpen(identifier);
                if (wasOpen)
                {
                    cryptSetup.closeLuksDevice(identifier);
                    vlmData.setOpened(false);
                    vlmData.setExists(false);
                }

                if (deleteVlm && !allStorageChildrenZfs(luksRscData))
                {
                    /*
                     * Not only erase the keyslots right after closing the device: if erasing failed, the device is
                     * already closed when the deletion is retried, and the backing device would get deleted with
                     * its keyslots still intact.
                     *
                     * The keyslots of a volume that is being cloned were just copied from the clone's source and
                     * must be kept. The backing device of an inactive resource might be in use by another node
                     * (shared storage pool).
                     */
                    boolean deleteBackingDevice = deleteRsc || vlmFlags.isSet(Volume.Flags.DELETE);
                    @Nullable String dataDevice = vlmData.getDataDevice();
                    if (deleteBackingDevice && (wasOpen || !deactivateRsc) && dataDevice != null &&
                        cryptSetup.hasLuksFormat(dataDevice))
                    {
                        cryptSetup.eraseKeyslots(dataDevice);
                    }
                }
                else if (wasOpen)
                {
                    vlmData.setDevicePath(null);
                }
            }
            else
            {
                // shrink if necessary
                Volume vlm = (Volume) vlmData.getVolume();
                if (vlm.getFlags().isSet(Volume.Flags.RESIZE) &&
                    vlm.getVolumeDefinition().getFlags().isSet(VolumeDefinition.Flags.RESIZE_SHRINK))
                {
                    String identifier = getIdentifier(vlmData);

                    boolean isOpen = cryptSetup.isOpen(identifier);

                    boolean alreadyLuks = cryptSetup.hasLuksFormat(vlmData);

                    if (isOpen && alreadyLuks)
                    {
                        if (vlmData.getDevicePath() == null)
                        { // we need a devicePath for LayerVlmSizeUtils.updateUsableSizeAndSizeState
                            vlmData.setDevicePath(cryptSetup.getLuksVolumePath(identifier));
                        }
                        LayerVlmSizeUtils.updateUsableSizeAndSizeState(extCmdFactory, vlmData);
                        if (vlmData.getSizeState().equals(Size.TOO_LARGE))
                        {
                            if (decryptedPassphrase != null)
                            {
                                cryptSetup.shrink(vlmData, vlmData.getDecryptedPassword());
                                // do not set Size.AS_EXPECTED as we will need to grow as much as we can
                                // once the layers below us are done shrinking
                                // vlmData.setSizeState(Size.AS_EXPECTED);
                            }
                            else
                            {
                                failedMissingDecryptedPassphrase = true;
                                vlmData.setFailed(true);
                            }
                        }
                    }
                }
            }
        }

        resourceProcessorProvider.get().processResource(rscData.getSingleChild(), apiCallRc);

        List<Volume> vlmsWithCorruptKey = new ArrayList<>();
        for (LuksVlmData<Resource> vlmData : luksRscData.getVlmLayerObjects().values())
        {
            Volume vlm = (Volume) vlmData.getVolume();
            boolean deleteVlm = deleteRsc ||
                vlm.getFlags()
                    .isSomeSet(
                        Volume.Flags.DELETE,
                        Volume.Flags.CLONING
                    );
            byte[] decryptedPassphrase = vlmData.getDecryptedPassword();

            // re-set the devicePath in case we just created the child-layer
            // or the child-layer did not provide a dataDevice until now...
            vlmData.setDataDevice(vlmData.getSingleChild().getDevicePath());

            if (!deleteVlm && !deactivateRsc)
            {
                String identifier = getIdentifier(vlmData);

                boolean isOpen = cryptSetup.isOpen(identifier);

                boolean alreadyLuks = cryptSetup.hasLuksFormat(vlmData);

                if (!alreadyLuks)
                {
                    if (decryptedPassphrase != null)
                    {
                        List<String> additionalOptions = getCreateOptions(vlmData);

                        String providedDev = cryptSetup.createLuksDevice(
                            vlmData.getDataDevice(),
                            decryptedPassphrase,
                            identifier,
                            additionalOptions
                        );
                        vlmData.setDevicePath(providedDev);

                        // prevent unnecessary resize when we just created the device
                        vlmData.setSizeState(Size.AS_EXPECTED);
                    }
                    else
                    {
                        failedMissingDecryptedPassphrase = true;
                        vlmData.setFailed(true);
                    }
                }
                else
                {
                    /*
                     * TODO: this step should not be necessary
                     * currently it is, because LayeredResourceHelper re-creates the LuksVlmData
                     * in every iteration. Once those data live longer (or are restored from props)
                     * the next command can be removed
                     */
                    vlmData.setDevicePath(cryptSetup.getLuksVolumePath(identifier));
                }

                if (!isOpen)
                {
                    if (decryptedPassphrase != null)
                    {
                        List<String> additionalOptions = getOpenOptions(vlmData);

                        cryptSetup.openLuksDevice(
                            vlmData.getDataDevice(),
                            identifier,
                            decryptedPassphrase,
                            false,
                            additionalOptions
                        );
                        // Invalidate cached discGran so DeviceHandlerImpl re-runs lsblk and the
                        // controller's auto-rs-discard-granularity sees the new state.
                        vlmData.setDiscGran(VlmProviderObject.UNINITIALIZED_SIZE);
                    }
                    else
                    {
                        failedMissingDecryptedPassphrase = true;
                        vlmData.setFailed(true);
                    }
                }
                else
                {
                    warnOnAllowDiscardsMismatch(vlmData, identifier, apiCallRc);
                }

                @Nullable byte[] expectedEncrPw = getExpectedEncryptedLuksPassword(vlmData);
                if (expectedEncrPw != null && !Arrays.equals(expectedEncrPw, vlmData.getEncryptedKey()))
                {
                    // if modify password is set, we are supposed to change the luks password to it.
                    byte[] masterKey = secObjs.getCryptKey();
                    try
                    {
                        byte[] plainModifyPassword = decryptionHelper.decrypt(masterKey, expectedEncrPw);
                        cryptSetup.changeKey(
                            vlmData.getDataDevice(), vlmData.getDecryptedPassword(), plainModifyPassword
                        );

                        vlmData.setEncryptedKey(expectedEncrPw);
                        vlmData.setDecryptedPassword(plainModifyPassword);
                    }
                    catch (LinStorException exc)
                    {
                        throw new StorageException("Unable to decrypt modify password key.", exc);
                    }
                }

                if (((Volume) vlmData.getVolume()).getFlags().isSet(Volume.Flags.RESIZE))
                {
                    LayerVlmSizeUtils.updateUsableSizeAndSizeState(extCmdFactory, vlmData);
                    // even if we just shrunk, expected size should be the same as usableSize (due to the shrinking)
                    // however, for the case we miscalculated something, we always try to grow. growing is idempotent
                    // so if we are already at 100% of the device, the command should be a noop
                    if (decryptedPassphrase != null)
                    {
                        cryptSetup.grow(vlmData, vlmData.getDecryptedPassword());
                    }
                    else
                    {
                        failedMissingDecryptedPassphrase = true;
                        vlmData.setFailed(true);
                    }
                }

                vlmData.setAllocatedSize(
                    Commands.getBlockSizeInKib(
                        extCmdFactory.create(),
                        vlmData.getDataDevice()
                    )
                );
                vlmData.setUsableSize(
                    Commands.getBlockSizeInKib(
                        extCmdFactory.create(),
                        vlmData.getDevicePath()
                    )
                );
                vlmData.setSizeState(Size.AS_EXPECTED);

                vlmData.setOpened(true);
                vlmData.setExists(true);
                vlmData.setFailed(false);
            }
            if (!deleteVlm && vlmData.hasCorruptedKey())
            {
                vlmsWithCorruptKey.add(vlm);
            }
        }
        if (failedMissingDecryptedPassphrase)
        {
            throw new AbortLayerProcessingException(
                rscData,
                String.format(
                    "Luks layer cannot process resource '%s' because some volumes " +
                        "are missing the decrypted key. Is the master key set?",
                    rscData.getSuffixedResourceName()
                )
            );
        }
        if (!vlmsWithCorruptKey.isEmpty())
        {
            boolean plural = vlmsWithCorruptKey.size() > 1;
            String msg = "Volume" + (plural ? "s " : " ") + "of resource " + rscData.getResourceName().displayValue +
                (plural ? " have " : " has ") + "corrupted LUKS key. Resource is still usable but cannot be re-opened!";
            apiCallRc.add(ApiCallRcImpl.simpleEntry(ApiConsts.WARN_CORRUPT_CRYPT_KEY, msg));
        }
    }

    /**
     * Returns the base64-decoded value of the volume-definition's "Encryption/Passphrase" property,
     * or {@code null} if the property is not set. If the returned (non-null) value differs from
     * {@link LuksVlmData#getEncryptedKey()}, the LUKS key on disk needs to be updated to match.
     */
    private @Nullable byte[] getExpectedEncryptedLuksPassword(LuksVlmData<Resource> vlmDataRef)
    {
        @Nullable byte[] ret = null;
        try
        {
            @Nullable String propVal = vlmDataRef.getVolume().getVolumeDefinition().getProps()
                .getProp(ApiConsts.KEY_PASSPHRASE, ApiConsts.NAMESPC_ENCRYPTION);
            if (propVal != null)
            {
                ret = Base64.decode(propVal);
            }
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
        return ret;
    }

    @Override
    public boolean isDeleteFlagSet(AbsRscLayerObject<?> rscDataRef)
    {
        return false; // no layer specific DELETE flag
    }

    /**
     * Returns the name of the dm-crypt mapping of the given resource volume.
     */
    private String getIdentifier(LuksVlmData<Resource> vlmData)
    {
        return getIdentifier(vlmData, null);
    }

    /**
     * Returns the name of the dm-crypt mapping of the given volume data. Without an opener, this is the mapping of the
     * resource volume, which is also stored in the volume data. With an opener, it is the read-only mapping of the
     * snapshot the opener opens: the name of the resource volume's mapping plus {@link ReadOnlyOpener#mappingSuffix}.
     * That one is not stored in the volume data, since it differs per opener and snapshot volume data has no mapping
     * of its own.
     */
    private String getIdentifier(LuksVlmData<?> vlmData, @Nullable ReadOnlyOpener<?> opener)
    {
        String identifier;
        if (opener == null)
        {
            identifier = vlmData.getIdentifier();
            if (identifier == null)
            {
                identifier = getRscMappingName(vlmData);
                vlmData.setIdentifier(identifier);
            }
        }
        else
        {
            identifier = getRscMappingName(vlmData) + opener.mappingSuffix();
        }
        return identifier;
    }

    private String getRscMappingName(LuksVlmData<?> vlmData)
    {
        return String.format(
            "%s_%05d",
            vlmData.getRscLayerObject().getSuffixedResourceName(),
            vlmData.getVlmNr().value
        );
    }

    private void warnOnAllowDiscardsMismatch(
        LuksVlmData<Resource> vlmData,
        String identifier,
        ApiCallRcImpl apiCallRc
    )
        throws StorageException
    {
        boolean wanted = isAllowDiscardsEnabled(vlmData);
        boolean live = cryptSetup.getActiveFlags(identifier).contains("discards");
        if (wanted != live)
        {
            String msg = String.format(
                "LUKS device '%s' is already open with a different discard setting " +
                    "(wanted: %s, active: %s). Deactivate and reactivate the resource " +
                    "for %s/%s to take effect.",
                vlmData.getDevicePath(),
                wanted,
                live,
                ApiConsts.NAMESPC_LUKS,
                ApiConsts.KEY_LUKS_ALLOW_DISCARDS
            );
            errorReporter.logWarning(msg);
            apiCallRc.addEntry(ApiCallRcImpl.simpleEntry(ApiConsts.MASK_WARN | ApiConsts.MASK_VLM, msg));
        }
    }

    @Override
    public CloneSupportResult getCloneSupport(
        AbsRscLayerObject<?> sourceRscLayerObjectRef,
        AbsRscLayerObject<?> targetRscLayerObjectRef
    )
    {
        // unconditionally. Does not matter if LUKS -> LUKS, LUKS -> non-LUKS or non-LUKS -> LUKS. All cases need to be
        // read and/or written through the LUKS layer.
        return CloneSupportResult.TRUE;
    }

    @Override
    public Set<CloneStrategy> getCloneStrategy(VlmProviderObject<?> vlm) throws StorageException
    {
        return SUPPORTED_CLONE_STRATS;
    }

    @Override
    public void openCloneTarget(VlmProviderObject<Resource> vlm)
        throws StorageException, DatabaseException
    {
        LuksVlmData<Resource> luksVlmData = (LuksVlmData<Resource>) vlm;
        String identifier = getIdentifier(luksVlmData);
        if (!cryptSetup.isOpen(identifier))
        {
            VlmProviderObject<Resource> childVlm = luksVlmData.getSingleChild();
            resourceProcessorProvider.get().openCloneTarget(childVlm);
            try
            {
                // initialize luks device
                cryptSetup.createLuksDevice(
                    childVlm.getCloneDevicePath(),
                    luksVlmData.getDecryptedPassword(),
                    identifier,
                    getCreateOptions(luksVlmData)
                );
                cryptSetup.openLuksDevice(
                    childVlm.getCloneDevicePath(),
                    identifier,
                    luksVlmData.getDecryptedPassword(),
                    false,
                    getOpenOptions(luksVlmData)
                );
            }
            catch (StorageException | RuntimeException exc)
            {
                try
                {
                    resourceProcessorProvider.get().closeCloneTarget(childVlm);
                }
                catch (StorageException | RuntimeException closeExc)
                {
                    exc.addSuppressed(closeExc);
                }
                throw exc;
            }
        }
        else
        {
            // A clone of this volume is only started if none is running, so this is not a concurrent opener but a
            // mapping left over from an earlier clone attempt that was never closed (e.g. the satellite restarted
            // during the clone). It is reused and closed by closeCloneTarget when this clone is done.
            errorReporter.logWarning(
                "LuksLayer:openCloneTarget: reusing leftover mapping %s",
                cryptSetup.getLuksVolumePath(identifier)
            );
        }
        vlm.setCloneDevicePath(cryptSetup.getLuksVolumePath(identifier));
    }

    @Override
    public void closeCloneTarget(VlmProviderObject<Resource> vlm) throws StorageException
    {
        LuksVlmData<Resource> luksVlmData = (LuksVlmData<Resource>) vlm;
        String identifier = getIdentifier(luksVlmData);
        if (cryptSetup.isOpen(identifier))
        {
            cryptSetup.closeLuksDevice(identifier);
        }
        resourceProcessorProvider.get().closeCloneTarget(luksVlmData.getSingleChild());
        vlm.setCloneDevicePath(null);
    }

    /**
     * Opens the snapshot below read-only and maps it with {@code cryptsetup open --readonly} under the identifier of
     * this volume plus {@link ReadOnlyOpener#mappingSuffix}. The snapshot below is opened even if the mapping
     * already exists, so that the returned handle can always close it.
     */
    @Override
    public <RSC extends AbsResource<RSC>> ReadOnlySnapshotHandle openSnapshotReadOnly(ReadOnlyOpener<RSC> opener)
        throws StorageException, DatabaseException
    {
        LuksVlmData<RSC> luksVlmData = (LuksVlmData<RSC>) opener.vlmData();
        String identifier = getIdentifier(luksVlmData, opener);
        VlmProviderObject<RSC> childVlm = luksVlmData.getSingleChild();
        ReadOnlySnapshotHandle childHandle = resourceProcessorProvider.get().openSnapshotReadOnly(
            opener.withVlmData(childVlm)
        );
        try
        {
            if (!cryptSetup.isOpen(identifier))
            {
                cryptSetup.openLuksDevice(
                    childVlm.getCloneDevicePath(),
                    identifier,
                    getKeyForReadOnlyOpen(luksVlmData, opener),
                    true,
                    getOpenOptionsForReadOnlyOpen(opener)
                );
            }
            else
            {
                // The mapping name is unique per opener (the opener suffix must be unique among the openers of a
                // snapshot, and a clone of a volume is only started if none is running), so this is not a concurrent
                // opener but a mapping left over from an earlier opener that was never closed (e.g. the satellite
                // restarted in between). It is reused and closed by the returned handle.
                errorReporter.logWarning(
                    "LuksLayer:openSnapshotReadOnly: reusing leftover mapping %s",
                    cryptSetup.getLuksVolumePath(identifier)
                );
            }
        }
        catch (StorageException | RuntimeException exc)
        {
            childHandle.closeAfterFailure(exc);
            throw exc;
        }
        luksVlmData.setCloneDevicePath(cryptSetup.getLuksVolumePath(identifier));
        return () ->
        {
            try
            {
                if (cryptSetup.isOpen(identifier))
                {
                    cryptSetup.closeLuksDevice(identifier);
                }
            }
            catch (StorageException | RuntimeException exc)
            {
                // the handle is closed only once, so the snapshot below would otherwise never be closed
                childHandle.closeAfterFailure(exc);
                throw exc;
            }
            finally
            {
                luksVlmData.setCloneDevicePath(null);
            }
            childHandle.close();
        };
    }

    /**
     * The key of snapshot volume data is not decrypted when the master key arrives (only resources are), and it can
     * differ from the current key of the resource: it is decrypted here.
     */
    private byte[] getKeyForReadOnlyOpen(LuksVlmData<?> luksVlmData, ReadOnlyOpener<?> opener)
        throws StorageException
    {
        @Nullable byte[] key = luksVlmData.getDecryptedPassword();
        if (key == null)
        {
            @Nullable byte[] masterKey = secObjs.getCryptKey();
            if (masterKey == null)
            {
                throw new StorageException(
                    "Cannot open the LUKS snapshot " + getIdentifier(luksVlmData, opener) + " without the master key"
                );
            }
            try
            {
                key = LuksKeyUtils.decryptKey(decryptionHelper, masterKey, luksVlmData);
            }
            catch (LinStorException exc)
            {
                throw new StorageException(
                    "Failed to decrypt the key of the LUKS snapshot " + getIdentifier(luksVlmData, opener),
                    exc
                );
            }
        }
        if (key == null)
        {
            throw new StorageException("No decrypted key for LUKS volume " + getIdentifier(luksVlmData, opener));
        }
        return key;
    }

    private List<String> getOpenOptionsForReadOnlyOpen(ReadOnlyOpener<?> opener)
    {
        return switch (opener)
        {
            case ReadOnlyOpener.ForSnapshot forSnapshot ->
                getSnapshotOpenOptions((LuksVlmData<Snapshot>) forSnapshot.vlmData());
        };
    }

    @Override
    public DeviceLayerKind getKind()
    {
        return DeviceLayerKind.LUKS;
    }
    public List<String> getCreateOptions(final LuksVlmData<Resource> vlmData)
    {
        return getOptions(vlmData, ApiConsts.KEY_STOR_DRIVER_LUKS_FORMAT_OPTIONS);
    }

    public List<String> getOpenOptions(final LuksVlmData<Resource> vlmData)
    {
        return getOpenOptions(buildPriorityProps(vlmData));
    }

    /**
     * The open options of snapshot volume data: those of the resource the snapshot was taken of, from the copies of its
     * properties the snapshot keeps.
     */
    public List<String> getSnapshotOpenOptions(final LuksVlmData<Snapshot> vlmData)
    {
        return getOpenOptions(buildPriorityPropsSnap(vlmData));
    }

    private List<String> getOpenOptions(final PriorityProps prioProps)
    {
        List<String> opts = getOptions(prioProps, ApiConsts.KEY_STOR_DRIVER_LUKS_OPEN_OPTIONS);
        if (isAllowDiscardsEnabled(prioProps) && !opts.contains("--allow-discards"))
        {
            opts.add("--allow-discards");
        }
        return opts;
    }

    public List<String> getOptions(final LuksVlmData<Resource> vlmData, final String optionsKey)
    {
        return getOptions(buildPriorityProps(vlmData), optionsKey);
    }

    private List<String> getOptions(final PriorityProps prioProps, final String optionsKey)
    {
        try
        {
            final @Nullable String userOptProp = prioProps.getProp(optionsKey, STOR_DRIVER_NAMESPACE);
            return userOptProp != null ? ShellUtils.shellSplit(userOptProp) : new ArrayList<>();
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    public boolean isAllowDiscardsEnabled(final LuksVlmData<Resource> vlmData)
    {
        return isAllowDiscardsEnabled(buildPriorityProps(vlmData));
    }

    private boolean isAllowDiscardsEnabled(final PriorityProps prioProps)
    {
        try
        {
            final @Nullable String val = prioProps.getProp(
                ApiConsts.KEY_LUKS_ALLOW_DISCARDS,
                ApiConsts.NAMESPC_LUKS
            );
            return ApiConsts.VAL_TRUE.equalsIgnoreCase(val);
        }
        catch (InvalidKeyException exc)
        {
            throw new ImplementationError(exc);
        }
    }

    private PriorityProps buildPriorityProps(final LuksVlmData<Resource> vlmData)
    {
        Volume vlm = (Volume) vlmData.getVolume();
        Resource rsc = vlm.getAbsResource();
        ResourceDefinition rscDfn = vlm.getResourceDefinition();
        ResourceGroup rscGrp = rscDfn.getResourceGroup();
        VolumeDefinition vlmDfn = vlm.getVolumeDefinition();

        PriorityProps prioProps = new PriorityProps(
            vlm.getProps(),
            rsc.getProps()
        );
        for (StorPool storPool : LayerVlmUtils.getStorPoolSet(vlmData))
        {
            prioProps.addProps(storPool.getProps());
        }
        prioProps.addProps(
            rsc.getNode().getProps(),
            vlmDfn.getProps(),
            rscDfn.getProps(),
            rscGrp.getVolumeGroupProps(vlmDfn.getVolumeNumber()),
            rscGrp.getProps(),
            stltConfigAccessor.getReadonlyProps()
        );
        return prioProps;
    }

    /**
     * As {@link #buildPriorityProps}, with the snapshot's own properties and the copies of the volume and resource
     * (definition) properties taken with the snapshot (as in LvmProvider#getPrioPropsSnap).
     */
    private PriorityProps buildPriorityPropsSnap(final LuksVlmData<Snapshot> vlmData)
    {
        SnapshotVolume snapVlm = (SnapshotVolume) vlmData.getVolume();
        Snapshot snap = snapVlm.getAbsResource();
        ResourceDefinition rscDfn = snapVlm.getResourceDefinition();
        ResourceGroup rscGrp = rscDfn.getResourceGroup();
        SnapshotVolumeDefinition snapVlmDfn = snapVlm.getSnapshotVolumeDefinition();
        SnapshotDefinition snapDfn = snap.getSnapshotDefinition();

        PriorityProps prioProps = new PriorityProps(
            snapVlm.getSnapVlmProps(),
            snapVlm.getVlmProps(),
            snap.getSnapProps(),
            snap.getRscProps()
        );
        for (StorPool storPool : LayerVlmUtils.getStorPoolSet(vlmData))
        {
            prioProps.addProps(storPool.getProps());
        }
        prioProps.addProps(
            snap.getNode().getProps(),
            snapVlmDfn.getSnapVlmDfnProps(),
            snapVlmDfn.getVlmDfnProps(),
            snapDfn.getSnapDfnProps(),
            snapDfn.getRscDfnProps(),
            // not the volume definition, which might have been deleted since. The resource definition cannot be deleted
            // while it has snapshots
            rscDfn.getProps(),
            rscGrp.getVolumeGroupProps(snapVlmDfn.getVolumeNumber()),
            rscGrp.getProps(),
            stltConfigAccessor.getReadonlyProps()
        );
        return prioProps;
    }

    private boolean allStorageChildrenZfs(LuksRscData<Resource> luksRscDataRef)
    {
        boolean allZfs = true;
        List<AbsRscLayerObject<Resource>> storageRscList =
            LayerUtils.getChildLayerDataByKind(luksRscDataRef, DeviceLayerKind.STORAGE);
        for (AbsRscLayerObject<Resource> storageRsc : storageRscList)
        {
            for (VlmProviderObject<Resource> vlm : storageRsc.getVlmLayerObjects().values())
            {
                DeviceProviderKind kind = vlm.getProviderKind();
                if (kind != DeviceProviderKind.ZFS && kind != DeviceProviderKind.ZFS_THIN)
                {
                    allZfs = false;
                }
            }
        }
        return allZfs;
    }
}
