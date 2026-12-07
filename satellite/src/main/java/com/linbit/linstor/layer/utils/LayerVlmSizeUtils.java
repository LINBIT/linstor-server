package com.linbit.linstor.layer.utils;

import com.linbit.ImplementationError;
import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject.Size;
import com.linbit.linstor.storage.utils.Commands;

public class LayerVlmSizeUtils
{
    public static void updateUsableSizeAndSizeState(
        ExtCmdFactory extCmdFactoryRef,
        VlmProviderObject<Resource> vlmDataRef
    )
        throws DatabaseException, StorageException
    {
        vlmDataRef.setUsableSize(
            Commands.getBlockSizeInKib(
                extCmdFactoryRef.create(),
                vlmDataRef.getDevicePath()
            )
        );
        long expectedUsableSize = vlmDataRef.getExpectedSize();
        if (expectedUsableSize == VlmProviderObject.UNINITIALIZED_SIZE)
        {
            throw new ImplementationError(
                "Cannot update sizeState with an uninitialized size. Vlm: " + vlmDataRef.getVolumeKey() + ", Layer: " +
                    vlmDataRef.getLayerKind()
            );
        }
        Size sizeState;
        if (vlmDataRef.getUsableSize() == expectedUsableSize)
        {
            sizeState = Size.AS_EXPECTED;
        }
        else if (vlmDataRef.getUsableSize() > expectedUsableSize)
        {
            sizeState = Size.TOO_LARGE;
        }
        else
        {
            sizeState = Size.TOO_SMALL;
        }
        vlmDataRef.setSizeState(sizeState);
    }

    private LayerVlmSizeUtils()
    {
    }
}
