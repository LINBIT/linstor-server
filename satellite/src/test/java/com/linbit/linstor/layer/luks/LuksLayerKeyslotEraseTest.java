package com.linbit.linstor.layer.luks;

import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiCallRcImpl;
import com.linbit.linstor.api.DecryptionHelper;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.StltSecurityObjects;
import com.linbit.linstor.core.devmgr.DeviceHandler;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.stateflags.Flags;
import com.linbit.linstor.stateflags.StateFlags;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.luks.LuksRscData;
import com.linbit.linstor.storage.data.adapter.luks.LuksVlmData;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Before;
import org.junit.Test;
import org.mockito.Answers;
import org.mockito.InOrder;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * When and when not {@link LuksLayer#processResource} erases the keyslots of a LUKS volume's backing device.
 */
@SuppressWarnings("unchecked")
public class LuksLayerKeyslotEraseTest
{
    private static final String LUKS_ID = "rsc_00000";
    private static final String BACKING_DEV = "/dev/vg/rsc_00000";

    private final Set<Flags> rscFlags = new HashSet<>();
    private final Set<Flags> vlmFlags = new HashSet<>();
    private DeviceProviderKind providerKind = DeviceProviderKind.LVM_THIN;
    private @Nullable String backingDevice = BACKING_DEV;

    private CryptSetupCommands cryptSetup;
    private DeviceHandler deviceHandler;
    private LuksLayer luksLayer;
    private LuksRscData<Resource> rscData;
    private LuksVlmData<Resource> vlmData;
    private AbsRscLayerObject<Resource> storageRscData;

    @Before
    public void setUp() throws Exception
    {
        cryptSetup = mock(CryptSetupCommands.class);
        deviceHandler = mock(DeviceHandler.class);
        luksLayer = new LuksLayer(
            cryptSetup,
            mock(ExtCmdFactory.class),
            () -> deviceHandler,
            mock(ErrorReporter.class),
            mock(StltSecurityObjects.class),
            mock(DecryptionHelper.class),
            mock(StltConfigAccessor.class)
        );

        Resource rsc = mock(Resource.class);
        doReturn(stateFlags(rscFlags)).when(rsc).getStateFlags();
        Volume vlm = mock(Volume.class);
        doReturn(stateFlags(vlmFlags)).when(vlm).getFlags();

        VlmProviderObject<Resource> storageVlmData = mock(VlmProviderObject.class);
        when(storageVlmData.getDevicePath()).thenAnswer(ignored -> backingDevice);
        when(storageVlmData.getProviderKind()).thenAnswer(ignored -> providerKind);
        storageRscData = mock(AbsRscLayerObject.class);
        when(storageRscData.getLayerKind()).thenReturn(DeviceLayerKind.STORAGE);
        doReturn(Map.of(new VolumeNumber(0), storageVlmData)).when(storageRscData).getVlmLayerObjects();

        vlmData = mock(LuksVlmData.class);
        doReturn(vlm).when(vlmData).getVolume();
        doReturn(storageVlmData).when(vlmData).getSingleChild();
        when(vlmData.getIdentifier()).thenReturn(LUKS_ID);
        when(vlmData.getDataDevice()).thenAnswer(ignored -> backingDevice);

        rscData = mock(LuksRscData.class);
        when(rscData.getAbsResource()).thenReturn(rsc);
        when(rscData.getLayerKind()).thenReturn(DeviceLayerKind.LUKS);
        doReturn(Set.of(storageRscData)).when(rscData).getChildren();
        doReturn(storageRscData).when(rscData).getSingleChild();
        doReturn(Map.of(new VolumeNumber(0), vlmData)).when(rscData).getVlmLayerObjects();

        // defaults: the LUKS device is open and its backing device has a LUKS header
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(true);
        when(cryptSetup.hasLuksFormat(BACKING_DEV)).thenReturn(true);
    }

    /** State flags answering the "is set" queries from the given (modifiable) set */
    private static <T extends Flags> StateFlags<T> stateFlags(Set<Flags> setFlags)
    {
        return mock(
            StateFlags.class,
            invocation ->
            {
                List<Object> queried = new ArrayList<>();
                for (Object arg : invocation.getRawArguments())
                {
                    queried.addAll(arg instanceof Object[] arr ? Arrays.asList(arr) : List.of(arg));
                }
                return switch (invocation.getMethod().getName())
                {
                    case "isSet" -> setFlags.containsAll(queried);
                    case "isSomeSet" -> queried.stream().anyMatch(setFlags::contains);
                    case "isUnset" -> queried.stream().noneMatch(setFlags::contains);
                    case "isSomeUnset" -> !setFlags.containsAll(queried);
                    default -> Answers.RETURNS_DEFAULTS.answer(invocation);
                };
            }
        );
    }

    private void process() throws Exception
    {
        luksLayer.processResource(rscData, new ApiCallRcImpl());
    }

    @Test
    public void deletedResourceIsClosedAndErasedBeforeItsBackingDeviceIsDeleted() throws Exception
    {
        rscFlags.add(Resource.Flags.DELETE);

        process();

        InOrder order = inOrder(cryptSetup, deviceHandler);
        order.verify(cryptSetup).closeLuksDevice(LUKS_ID);
        order.verify(cryptSetup).eraseKeyslots(BACKING_DEV);
        order.verify(deviceHandler).processResource(any(), any());
    }

    @Test
    public void deletedVolumeIsErased() throws Exception
    {
        vlmFlags.add(Volume.Flags.DELETE);

        process();

        verify(cryptSetup).eraseKeyslots(BACKING_DEV);
    }

    @Test
    public void removedDiskIsErased() throws Exception
    {
        rscFlags.add(Resource.Flags.DISK_REMOVING);

        process();

        verify(cryptSetup).eraseKeyslots(BACKING_DEV);
    }

    @Test
    public void failedEraseIsRepeatedOnRetry() throws Exception
    {
        rscFlags.add(Resource.Flags.DELETE);
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(true, false);
        doThrow(new StorageException("erase failed")).doNothing().when(cryptSetup).eraseKeyslots(BACKING_DEV);

        assertThatThrownBy(this::process).isInstanceOf(StorageException.class);
        // the backing device must not be deleted as long as its keyslots are intact
        verify(deviceHandler, never()).processResource(any(), any());

        // the retry finds the LUKS device already closed
        process();

        verify(cryptSetup, times(1)).closeLuksDevice(LUKS_ID);
        verify(cryptSetup, times(2)).eraseKeyslots(BACKING_DEV);
        verify(deviceHandler, times(1)).processResource(any(), any());
    }

    @Test
    public void backingDeviceWithoutLuksHeaderIsNotErased() throws Exception
    {
        // "cryptsetup luksErase" fails on such a device, which must not block the deletion
        rscFlags.add(Resource.Flags.DELETE);
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(false);
        when(cryptSetup.hasLuksFormat(BACKING_DEV)).thenReturn(false);

        process();

        verify(cryptSetup, never()).eraseKeyslots(any());
        verify(deviceHandler).processResource(any(), any());
    }

    @Test
    public void alreadyDeletedBackingDeviceIsNotErased() throws Exception
    {
        rscFlags.add(Resource.Flags.DELETE);
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(false);
        backingDevice = null;

        process();

        verify(cryptSetup, never()).hasLuksFormat((String) any());
        verify(cryptSetup, never()).eraseKeyslots(any());
        verify(deviceHandler).processResource(any(), any());
    }

    @Test
    public void cloneTargetKeepsItsKeyslots() throws Exception
    {
        // the backing device already holds the LUKS header that was copied from the clone's source
        vlmFlags.add(Volume.Flags.CLONING);
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(false);

        process();

        verify(cryptSetup, never()).eraseKeyslots(any());
    }

    @Test
    public void openCloneTargetIsOnlyClosed() throws Exception
    {
        vlmFlags.add(Volume.Flags.CLONING);

        process();

        verify(cryptSetup).closeLuksDevice(LUKS_ID);
        verify(cryptSetup, never()).eraseKeyslots(any());
    }

    @Test
    public void deletedInactiveResourceIsNotErased() throws Exception
    {
        // with a shared storage pool the backing device might be in use by another node
        rscFlags.add(Resource.Flags.DELETE);
        rscFlags.add(Resource.Flags.INACTIVE);
        when(cryptSetup.isOpen(LUKS_ID)).thenReturn(false);

        process();

        verify(cryptSetup, never()).eraseKeyslots(any());
    }

    @Test
    public void deactivatedResourceIsOnlyClosed() throws Exception
    {
        rscFlags.add(Resource.Flags.INACTIVE);

        process();

        verify(cryptSetup).closeLuksDevice(LUKS_ID);
        verify(cryptSetup, never()).eraseKeyslots(any());
        verify(vlmData).setDevicePath(null);
    }

    @Test
    public void zfsBackedVolumeIsNotErased() throws Exception
    {
        rscFlags.add(Resource.Flags.DELETE);
        providerKind = DeviceProviderKind.ZFS_THIN;

        process();

        verify(cryptSetup).closeLuksDevice(LUKS_ID);
        verify(cryptSetup, never()).eraseKeyslots(any());
        verify(vlmData).setDevicePath(null);
    }
}
