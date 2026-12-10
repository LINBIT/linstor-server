package com.linbit.linstor.layer.drbd.helper;

import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdConnection;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;
import com.linbit.linstor.layer.drbd.drbdstate.ResourceObserver;

public class ReadyForPrimaryNotifier implements ResourceObserver
{
    private final String rscName;
    private final Object syncObj;
    private final boolean localDiskful;

    /**
     * @param localDiskfulRef whether the local resource is diskful. A diskful volume reports DISKLESS before its
     *     backing device is attached, so for a diskful resource DISKLESS does not count as ready.
     */
    public ReadyForPrimaryNotifier(String rscNameRef, Object syncObjRef, boolean localDiskfulRef)
    {
        rscName = rscNameRef;
        syncObj = syncObjRef;
        localDiskful = localDiskfulRef;
    }

    @Override
    public void diskStateChanged(
        DrbdResource drbdResource,
        DrbdConnection connection,
        DrbdVolume volume,
        DiskState previous,
        DiskState current
    )
    {
        if (drbdResource.getNameString().equals(rscName) &&
            hasValidStateForPrimary(drbdResource))
        {
            synchronized (syncObj)
            {
                syncObj.notify();
            }
        }
    }

    public boolean hasValidStateForPrimary(DrbdResource drbdResource)
    {
        return
            drbdResource.getVolumesMap().values().stream().allMatch(
                drbdVlm ->
                    drbdVlm.getDiskState().oneOf(
                        DiskState.CONSISTENT,
                        DiskState.FAILED,
                        DiskState.INCONSISTENT,
                        DiskState.OUTDATED,
                        DiskState.UP_TO_DATE
                    ) ||
                    (!localDiskful && drbdVlm.getDiskState() == DiskState.DISKLESS)
        );
    }

}
