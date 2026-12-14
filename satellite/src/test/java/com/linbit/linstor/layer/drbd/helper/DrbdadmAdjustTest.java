package com.linbit.linstor.layer.drbd.helper;

import com.linbit.extproc.ExtCmd.OutputData;
import com.linbit.extproc.ExtCmdFailedException;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.layer.drbd.resfiles.DrbdResourceFileUtils;
import com.linbit.linstor.layer.drbd.utils.DrbdAdm;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.storage.StorageException;
import com.linbit.linstor.storage.data.adapter.drbd.DrbdRscData;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Set;

import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class DrbdadmAdjustTest
{
    private static final String RSC_NAME = "rsc";
    private static final int UNKNOWN_NODE_ID = 2;
    private static final String REJECTED_CONTENT = """
        resource "rsc"
        {
            net
            {
                cram-hmac-alg     no-such-algorithm;
            }
        }
        """;

    private ErrorReporter errorReporter;
    private DrbdAdm drbdAdm;
    private DrbdForgetUnknownPeers drbdForgetUnknownPeers;
    private DrbdResourceFileUtils resFileUtils;
    private DrbdRscData<Resource> rscData;

    @Before
    @SuppressWarnings("unchecked")
    public void setUp() throws Exception
    {
        errorReporter = Mockito.mock(ErrorReporter.class);
        drbdAdm = Mockito.mock(DrbdAdm.class);
        drbdForgetUnknownPeers = Mockito.mock(DrbdForgetUnknownPeers.class);
        resFileUtils = Mockito.mock(DrbdResourceFileUtils.class);
        rscData = Mockito.mock(DrbdRscData.class);

        Mockito.when(rscData.getSuffixedResourceName()).thenReturn(RSC_NAME);
        Mockito.when(resFileUtils.getResFilePath(rscData)).thenReturn(Paths.get("/var/lib/linstor.d/rsc.res"));
        Mockito.when(resFileUtils.readChangedResFileContent(rscData)).thenReturn(REJECTED_CONTENT);

        String[] cmd = {"drbdadm", "-vvv", "adjust", RSC_NAME};
        OutputData out = new OutputData(
            cmd,
            new byte[0],
            "rsc.res:5: parse error".getBytes(StandardCharsets.UTF_8),
            1
        );
        Mockito.doThrow(new ExtCmdFailedException(cmd, out))
            .when(drbdAdm).adjust(rscData, false, false, false);
    }

    private DrbdadmAdjust adjuster()
    {
        return new DrbdadmAdjust(errorReporter, drbdAdm, resFileUtils, drbdForgetUnknownPeers, rscData);
    }

    private ExtCmdFailedException runExpectingFailure(DrbdadmAdjust adjust) throws StorageException
    {
        ExtCmdFailedException ret = null;
        try
        {
            adjust.adjust();
            fail("adjust must rethrow the drbdadm failure");
        }
        catch (ExtCmdFailedException exc)
        {
            ret = exc;
        }
        assertNotNull(ret);
        return ret;
    }

    @Test
    public void changedResFileIsAttachedBeforeTheBackupIsRestored() throws Exception
    {
        ExtCmdFailedException exc = runExpectingFailure(adjuster().withRestoreResFileOnFailure(true));

        Throwable[] suppressed = exc.getSuppressed();
        assertEquals(1, suppressed.length);
        assertTrue(suppressed[0] instanceof StorageException);
        StorageException attached = (StorageException) suppressed[0];
        assertTrue(attached.getMessage().contains(RSC_NAME));
        String details = attached.getDetailsText();
        assertNotNull(details);
        assertTrue(details.contains("/var/lib/linstor.d/rsc.res"));
        assertTrue(details.contains(REJECTED_CONTENT));

        // the content must be read while the rejected file is still on disk
        InOrder inOrder = Mockito.inOrder(resFileUtils);
        inOrder.verify(resFileUtils).readChangedResFileContent(rscData);
        inOrder.verify(resFileUtils).restoreBackupResFile(rscData);
    }

    @Test
    public void attachedResFileHidesTheSharedSecret() throws Exception
    {
        String secret = "Xq3vR7pLm2Zt9wKs";
        Mockito.when(resFileUtils.readChangedResFileContent(rscData)).thenReturn(
            REJECTED_CONTENT.replace("no-such-algorithm;", "sha1;\n        shared-secret     \"" + secret + "\";")
        );

        ExtCmdFailedException exc = runExpectingFailure(adjuster().withRestoreResFileOnFailure(true));

        String details = ((StorageException) exc.getSuppressed()[0]).getDetailsText();
        assertNotNull(details);
        assertFalse(details.contains(secret));
        assertTrue(details.contains("shared-secret     \"***\";"));
    }

    @Test
    public void nothingIsAttachedOrRestoredWithoutRestoreOnFailure() throws Exception
    {
        ExtCmdFailedException exc = runExpectingFailure(adjuster().withRestoreResFileOnFailure(false));

        assertEquals(0, exc.getSuppressed().length);
        Mockito.verify(resFileUtils, Mockito.never()).readChangedResFileContent(rscData);
        Mockito.verify(resFileUtils, Mockito.never()).restoreBackupResFile(rscData);
    }

    @Test
    public void unchangedOrUnreadableResFileStillRestoresTheBackup() throws Exception
    {
        Mockito.when(resFileUtils.readChangedResFileContent(rscData)).thenReturn(null);

        ExtCmdFailedException exc = runExpectingFailure(adjuster().withRestoreResFileOnFailure(true));

        assertEquals(0, exc.getSuppressed().length);
        Mockito.verify(resFileUtils).restoreBackupResFile(rscData);
    }

    @Test
    public void unknownPeerIsDeletedAndForgottenBeforeTheRetry() throws Exception
    {
        failAdjustOnlyOnce();
        Mockito.when(drbdForgetUnknownPeers.getUnknownConnectedNodeIds(rscData)).thenReturn(Set.of(UNKNOWN_NODE_ID));

        adjuster().withRestoreResFileOnFailure(true).adjust();

        InOrder inOrder = Mockito.inOrder(drbdAdm, rscData, drbdForgetUnknownPeers);
        inOrder.verify(drbdAdm).adjust(rscData, false, false, false);
        inOrder.verify(drbdAdm).deletePeer(RSC_NAME, UNKNOWN_NODE_ID);
        inOrder.verify(rscData).setRunForgetPeers(true);
        inOrder.verify(drbdForgetUnknownPeers).forgetUnknownPeersIfNeeded(rscData);
        inOrder.verify(drbdAdm).adjust(rscData, false, false, false);
        inOrder.verify(drbdForgetUnknownPeers).forgetUnknownPeersIfNeeded(rscData);
        Mockito.verify(resFileUtils, Mockito.never()).restoreBackupResFile(rscData);
    }

    @Test
    public void adjustIsRetriedOnlyOnceAfterDeletingUnknownPeers() throws Exception
    {
        Mockito.when(drbdForgetUnknownPeers.getUnknownConnectedNodeIds(rscData)).thenReturn(Set.of(UNKNOWN_NODE_ID));

        runExpectingFailure(adjuster().withRestoreResFileOnFailure(true));

        Mockito.verify(drbdAdm, Mockito.times(2)).adjust(rscData, false, false, false);
        Mockito.verify(drbdAdm).deletePeer(RSC_NAME, UNKNOWN_NODE_ID);
        Mockito.verify(resFileUtils).restoreBackupResFile(rscData);
    }

    @Test
    public void adjustIsNotRetriedIfNoPeerCouldBeDeleted() throws Exception
    {
        Mockito.when(drbdForgetUnknownPeers.getUnknownConnectedNodeIds(rscData)).thenReturn(Set.of(UNKNOWN_NODE_ID));
        String[] cmd = {"drbdsetup", "del-peer", RSC_NAME, Integer.toString(UNKNOWN_NODE_ID)};
        Mockito.doThrow(new ExtCmdFailedException(cmd, new OutputData(cmd, new byte[0], new byte[0], 17)))
            .when(drbdAdm).deletePeer(RSC_NAME, UNKNOWN_NODE_ID);

        runExpectingFailure(adjuster());

        Mockito.verify(drbdAdm).adjust(rscData, false, false, false);
        Mockito.verify(rscData, Mockito.never()).setRunForgetPeers(Mockito.anyBoolean());
        Mockito.verify(drbdForgetUnknownPeers, Mockito.never()).forgetUnknownPeersIfNeeded(rscData);
    }

    @Test
    public void connectionsAreNotTouchedWithSkipNet() throws Exception
    {
        String[] cmd = {"drbdadm", "-vvv", "adjust", "--skip-net", RSC_NAME};
        Mockito.doThrow(new ExtCmdFailedException(cmd, new OutputData(cmd, new byte[0], new byte[0], 1)))
            .when(drbdAdm).adjust(rscData, true, false, false);
        Mockito.when(drbdForgetUnknownPeers.getUnknownConnectedNodeIds(rscData)).thenReturn(Set.of(UNKNOWN_NODE_ID));

        runExpectingFailure(adjuster().withSkipNet(true));

        Mockito.verify(drbdAdm, Mockito.never()).deletePeer(Mockito.anyString(), Mockito.anyInt());
    }

    private void failAdjustOnlyOnce() throws Exception
    {
        String[] cmd = {"drbdadm", "-vvv", "adjust", RSC_NAME};
        OutputData out = new OutputData(
            cmd,
            new byte[0],
            "State change failed: (-25) No quorum".getBytes(StandardCharsets.UTF_8),
            1
        );
        Mockito.doThrow(new ExtCmdFailedException(cmd, out))
            .doNothing()
            .when(drbdAdm).adjust(rscData, false, false, false);
    }
}
