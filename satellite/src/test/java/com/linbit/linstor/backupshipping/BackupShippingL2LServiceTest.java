package com.linbit.linstor.backupshipping;

import com.linbit.extproc.ExtCmdFactory;
import com.linbit.linstor.api.interfaces.serializer.CtrlStltSerializer;
import com.linbit.linstor.core.ControllerPeerConnector;
import com.linbit.linstor.core.CoreModule.RemoteMap;
import com.linbit.linstor.core.StltConfigAccessor;
import com.linbit.linstor.core.StltConnTracker;
import com.linbit.linstor.core.StltSecurityObjects;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Snapshot;
import com.linbit.linstor.core.objects.remotes.StltRemote;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.storage.data.provider.AbsStorageVlmData;
import com.linbit.linstor.storage.data.provider.StorageRscData;
import com.linbit.locks.LockGuardFactory;

import java.util.Map;

import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Checks the socat part of the commands the satellites run for a linstor-to-linstor shipment.
 * <p>
 * The receiving socat has to listen on the address family of the net interface the destination controller selected,
 * and the sending socat only accepts an IPv6 address in brackets.
 * </p>
 */
public class BackupShippingL2LServiceTest
{
    private static final String SEND_CMD = "thin_send vg/snap";
    private static final String RECV_CMD = "thin_recv vg/snap";
    private static final int PORT = 12000;
    private static final String IPV4_ADDR = "10.0.0.2";
    private static final String IPV6_ADDR = "FD00:6C62::2";

    private BackupShippingL2LService service;
    private StltRemote stltRemote;
    private AbsStorageVlmData<Snapshot> snapVlmData;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception
    {
        service = new BackupShippingL2LService(
            mock(ErrorReporter.class),
            mock(ExtCmdFactory.class),
            mock(ControllerPeerConnector.class),
            mock(CtrlStltSerializer.class),
            mock(StltSecurityObjects.class),
            mock(StltConfigAccessor.class),
            mock(StltConnTracker.class),
            mock(RemoteMap.class),
            mock(LockGuardFactory.class)
        );

        VolumeNumber vlmNr = new VolumeNumber(0);
        StorageRscData<Snapshot> rscData = mock(StorageRscData.class);
        when(rscData.getResourceNameSuffix()).thenReturn("");
        snapVlmData = mock(AbsStorageVlmData.class);
        when(snapVlmData.getVlmNr()).thenReturn(vlmNr);
        when(snapVlmData.getRscLayerObject()).thenReturn(rscData);

        stltRemote = mock(StltRemote.class);
        when(stltRemote.getPorts()).thenReturn(Map.of(vlmNr + "", PORT));
        when(stltRemote.useZstd()).thenReturn(false);
    }

    @Test
    public void sendingToIpv4AddressUsesPlainAddress()
    {
        when(stltRemote.getIp()).thenReturn(IPV4_ADDR);
        when(stltRemote.getUseIPv6()).thenReturn(false);

        assertThat(service.getCommandSending(SEND_CMD, stltRemote, snapVlmData))
            .isEqualTo("set -o pipefail; " + SEND_CMD + " | socat STDIN TCP:" + IPV4_ADDR + ":" + PORT);
    }

    @Test
    public void sendingToIpv6AddressUsesBrackets()
    {
        when(stltRemote.getIp()).thenReturn(IPV6_ADDR);
        when(stltRemote.getUseIPv6()).thenReturn(true);

        assertThat(service.getCommandSending(SEND_CMD, stltRemote, snapVlmData))
            .isEqualTo("set -o pipefail; " + SEND_CMD + " | socat STDIN TCP:[" + IPV6_ADDR + "]:" + PORT);
    }

    @Test
    public void sendingWithZstdKeepsIpv6Brackets()
    {
        when(stltRemote.getIp()).thenReturn(IPV6_ADDR);
        when(stltRemote.getUseIPv6()).thenReturn(true);
        when(stltRemote.useZstd()).thenReturn(true);

        assertThat(service.getCommandSending(SEND_CMD, stltRemote, snapVlmData))
            .isEqualTo("set -o pipefail; " + SEND_CMD + " | zstd | socat STDIN TCP:[" + IPV6_ADDR + "]:" + PORT);
    }

    @Test
    public void receivingViaIpv4ListensOnIpv4()
    {
        when(stltRemote.getUseIPv6()).thenReturn(false);

        assertThat(service.getCommandReceiving(RECV_CMD, stltRemote, snapVlmData))
            .isEqualTo("set -o pipefail; socat -dd TCP-LISTEN:" + PORT + " STDOUT | " + RECV_CMD);
    }

    @Test
    public void receivingViaIpv6ListensOnIpv6()
    {
        when(stltRemote.getUseIPv6()).thenReturn(true);

        assertThat(service.getCommandReceiving(RECV_CMD, stltRemote, snapVlmData))
            .isEqualTo("set -o pipefail; socat -dd TCP6-LISTEN:" + PORT + " STDOUT | " + RECV_CMD);
    }
}
