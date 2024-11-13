package com.linbit.linstor.storage.data;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.objects.AbsResource;
import com.linbit.linstor.core.objects.AbsVolume;
import com.linbit.linstor.core.objects.SnapshotVolume;
import com.linbit.linstor.core.objects.Volume;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.transaction.BaseTransactionObject;
import com.linbit.linstor.transaction.TransactionObjectFactory;
import com.linbit.linstor.transaction.TransactionSimpleObject;
import com.linbit.linstor.transaction.manager.TransactionMgr;

import jakarta.inject.Provider;

import java.util.Objects;

public abstract class AbsVlmData<RSC extends AbsResource<RSC>, RSC_DATA extends AbsRscLayerObject<RSC>> extends
    BaseTransactionObject
    implements VlmProviderObject<RSC>
{
    // unmodifiable data, once initialized
    protected final AbsVolume<RSC> vlm;
    protected final RSC_DATA rscData;

    // not persisted, serialized, ctrl and stlt
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, @Nullable String> devicePath;
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, Long> allocatedSize;
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, Long> usableSize;
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, Boolean> exists;
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, Boolean> failed;
    protected final TransactionSimpleObject<AbsVlmData<RSC, RSC_DATA>, Long> discGran;

    // not persisted, not serialized, stlt only
    protected transient long originalSize = UNINITIALIZED_SIZE;
    private boolean checkFileSystem = true;

    // holds the clone device path while cloning in process
    // not serializable, not persisted, stlt only
    protected @Nullable String cloneDevicePath;
    protected transient long expectedSize;
    protected transient Size sizeState = Size.AS_EXPECTED;

    public AbsVlmData(
        AbsVolume<RSC> vlmRef,
        RSC_DATA rscDataRef,
        TransactionObjectFactory transObjFactory,
        Provider<? extends TransactionMgr> transMgrProviderRef
    )
    {
        super(transMgrProviderRef);
        devicePath = transObjFactory.createTransactionSimpleObject(this, null, null);
        exists = transObjFactory.createTransactionSimpleObject(this, false, null);
        failed = transObjFactory.createTransactionSimpleObject(this, false, null);
        allocatedSize = transObjFactory.createTransactionSimpleObject(this, UNINITIALIZED_SIZE, null);
        usableSize = transObjFactory.createTransactionSimpleObject(this, UNINITIALIZED_SIZE, null);
        discGran = transObjFactory.createTransactionSimpleObject(this, UNINITIALIZED_SIZE, null);
        vlm = Objects.requireNonNull(vlmRef);
        rscData = Objects.requireNonNull(rscDataRef);

        expectedSize = UNINITIALIZED_SIZE;
    }

    @Override
    public AbsVolume<RSC> getVolume()
    {
        return vlm;
    }

    // can be null if the layer cannot provide that device even in non-error states
    // e.g: VG / LV inactivate, DRBD secondary, missing crypt password, ...
    @Override
    public @Nullable String getDevicePath()
    {
        return devicePath.get();
    }

    public void setDevicePath(@Nullable String devicePathRef) throws DatabaseException
    {
        devicePath.set(devicePathRef);
    }

    @Override
    public RSC_DATA getRscLayerObject()
    {
        return rscData;
    }

    @Override
    public boolean exists()
    {
        return exists.get();
    }

    @Override
    public void setExists(boolean existsRef) throws DatabaseException
    {
        exists.set(existsRef);
    }

    @Override
    public boolean hasFailed()
    {
        return failed.get();
    }

    public void setFailed(boolean failedRef) throws DatabaseException
    {
        failed.set(failedRef);
    }

    @Override
    public long getAllocatedSize()
    {
        return allocatedSize.get();
    }

    @Override
    public void setAllocatedSize(long allocatedSizeRef) throws DatabaseException
    {
        allocatedSize.set(allocatedSizeRef);
    }

    @Override
    public long getUsableSize()
    {
        return usableSize.get();
    }

    @Override
    public void setUsableSize(long usableSizeRef) throws DatabaseException
    {
        usableSize.set(usableSizeRef);
    }

    @Override
    public long getDiscGran()
    {
        return discGran.get();
    }

    @Override
    public void setDiscGran(long discGranRef) throws DatabaseException
    {
        discGran.set(discGranRef);
    }

    @Override
    public void setExpectedSize(long expectedSizeRef)
    {
        expectedSize = expectedSizeRef;
    }

    @Override
    public long getExpectedSize()
    {
        return expectedSize;
    }

    @Override
    public @Nullable String getCloneDevicePath()
    {
        return cloneDevicePath;
    }

    @Override
    public void setCloneDevicePath(@Nullable String cloneDevicePathRef)
    {
        cloneDevicePath = cloneDevicePathRef;
    }

    @Override
    public boolean checkFileSystem()
    {
        return checkFileSystem;
    }

    @Override
    public void disableCheckFileSystem()
    {
        checkFileSystem = false;
    }

    @Override
    public Size getSizeState()
    {
        return sizeState;
    }

    @Override
    public void setSizeState(Size sizeStateRef)
    {
        sizeState = sizeStateRef;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(rscData.getRscLayerId(), vlm.getVolumeNumber());
    }

    @Override
    public boolean equals(Object obj)
    {
        boolean ret = false;
        if (this == obj)
        {
            ret = true;
        }
        else if (obj instanceof AbsVlmData<?, ?> other)
        {
            ret = rscData.getRscLayerId() == other.rscData.getRscLayerId() &&
                Objects.equals(vlm.getVolumeNumber(), other.vlm.getVolumeNumber());
        }
        return ret;
    }

    @Override
    public int compareTo(VlmProviderObject<RSC> other)
    {
        int compareTo = 0;
        AbsVolume<RSC> otherVolume = other.getVolume();
        if (vlm instanceof Volume volume && otherVolume instanceof Volume otherVol)
        {
            compareTo = volume.compareTo(otherVol);
        }
        else if (vlm instanceof SnapshotVolume snapshotVolume && otherVolume instanceof SnapshotVolume otherSnapVol)
        {
            compareTo = snapshotVolume.compareTo(otherSnapVol);
        }
        else
        {
            // sort volumes before snapshotVolumes
            if (vlm instanceof Volume)
            {
                compareTo = -1;
            }
            else
            {
                compareTo = 1;
            }
        }
        if (compareTo == 0)
        {
            compareTo = rscData.getRscLayerId() - other.getRscLayerObject().getRscLayerId();
        }
        return compareTo;
    }
}
