package com.linbit.linstor.layer.drbd.helper;

import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdResource;
import com.linbit.linstor.layer.drbd.drbdstate.DrbdVolume;

import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ReadyForPrimaryNotifierTest
{
    private static DrbdResource drbdResource(DiskState... diskStates) throws Exception
    {
        Map<VolumeNumber, DrbdVolume> vlmMap = new TreeMap<>();
        for (int vlmNr = 0; vlmNr < diskStates.length; vlmNr++)
        {
            DrbdVolume vlm = Mockito.mock(DrbdVolume.class);
            Mockito.when(vlm.getDiskState()).thenReturn(diskStates[vlmNr]);
            vlmMap.put(new VolumeNumber(vlmNr), vlm);
        }
        DrbdResource rsc = Mockito.mock(DrbdResource.class);
        Mockito.when(rsc.getVolumesMap()).thenReturn(vlmMap);
        return rsc;
    }

    private static boolean ready(boolean localDiskful, DiskState... diskStates) throws Exception
    {
        return new ReadyForPrimaryNotifier("rsc", new Object(), localDiskful)
            .hasValidStateForPrimary(drbdResource(diskStates));
    }

    @Test
    public void diskfulIsNotReadyBeforeAttach() throws Exception
    {
        assertFalse(ready(true, DiskState.DISKLESS));
        assertFalse(ready(true, DiskState.ATTACHING));
        assertFalse(ready(true, DiskState.UP_TO_DATE, DiskState.DISKLESS));
    }

    @Test
    public void diskfulIsReadyOnceAttached() throws Exception
    {
        assertTrue(ready(true, DiskState.INCONSISTENT));
        assertTrue(ready(true, DiskState.UP_TO_DATE, DiskState.UP_TO_DATE));
    }

    @Test
    public void disklessIsReadyWhenDiskless() throws Exception
    {
        assertTrue(ready(false, DiskState.DISKLESS));
        assertFalse(ready(false, DiskState.ATTACHING));
    }
}
