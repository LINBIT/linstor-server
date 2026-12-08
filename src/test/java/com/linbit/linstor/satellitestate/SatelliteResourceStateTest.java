package com.linbit.linstor.satellitestate;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.layer.drbd.drbdstate.DiskState;
import com.linbit.linstor.layer.drbd.drbdstate.ReplState;
import com.linbit.utils.PairNonNull;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class SatelliteResourceStateTest
{
    private static @Nullable Boolean inUseOrOpen(@Nullable Boolean inUse, @Nullable Boolean open)
    {
        SatelliteResourceState state = new SatelliteResourceState();
        state.setInUse(inUse);
        state.setOpen(open);
        return state.isInUseOrOpen();
    }

    @Test
    public void openSecondaryIsInUseOrOpen()
    {
        assertThat(inUseOrOpen(false, true)).isTrue();
        assertThat(inUseOrOpen(null, true)).isTrue();
    }

    @Test
    public void primaryIsInUseOrOpen()
    {
        assertThat(inUseOrOpen(true, false)).isTrue();
        assertThat(inUseOrOpen(true, null)).isTrue();
    }

    @Test
    public void unknownOpenFallsBackToInUse()
    {
        assertThat(inUseOrOpen(false, null)).isFalse();
        assertThat(inUseOrOpen(null, null)).isNull();
    }

    @Test
    public void closedSecondaryIsNotInUseOrOpen()
    {
        assertThat(inUseOrOpen(false, false)).isFalse();
    }

    @Test
    public void copyKeepsOpen()
    {
        SatelliteResourceState state = new SatelliteResourceState();
        state.setOpen(true);
        assertThat(new SatelliteResourceState(state).isOpen()).isTrue();
    }

    @Test
    public void volumeWithoutDiskStateIsNotUpToDate() throws Exception
    {
        SatelliteResourceState state = new SatelliteResourceState();
        state.setOnVolume(
            new VolumeNumber(0),
            SatelliteVolumeState::setReplicationState,
            new PairNonNull<>("peer", ReplState.ESTABLISHED)
        );
        assertThat(state.allVolumesUpToDate()).isFalse();

        state.setOnVolume(new VolumeNumber(0), SatelliteVolumeState::setDiskState, DiskState.UP_TO_DATE.toString());
        assertThat(state.allVolumesUpToDate()).isTrue();
    }
}
