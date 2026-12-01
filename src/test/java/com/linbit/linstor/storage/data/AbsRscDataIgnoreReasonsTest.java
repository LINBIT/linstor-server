package com.linbit.linstor.storage.data;

import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.dbdrivers.interfaces.LayerResourceIdDatabaseDriver;
import com.linbit.linstor.dbdrivers.interfaces.LayerStorageRscDatabaseDriver;
import com.linbit.linstor.dbdrivers.interfaces.LayerStorageVlmDatabaseDriver;
import com.linbit.linstor.layer.LayerIgnoreReason;
import com.linbit.linstor.storage.data.provider.StorageRscData;
import com.linbit.linstor.transaction.DummyTxMgr;
import com.linbit.linstor.transaction.TransactionObjectFactory;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;
import java.util.TreeMap;

import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class AbsRscDataIgnoreReasonsTest
{
    private DummyTxMgr dummyTxMgr;
    private StorageRscData<Resource> rscData;

    @Before
    public void setUp()
    {
        dummyTxMgr = new DummyTxMgr();
        LayerStorageRscDatabaseDriver rscDriver = mock(LayerStorageRscDatabaseDriver.class);
        when(rscDriver.getIdDriver()).thenReturn(mock(LayerResourceIdDatabaseDriver.class));
        TransactionObjectFactory transObjFactory = new TransactionObjectFactory(() -> dummyTxMgr);
        rscData = new StorageRscData<>(
            1,
            null,
            mock(Resource.class),
            "",
            new TreeMap<>(),
            rscDriver,
            mock(LayerStorageVlmDatabaseDriver.class),
            transObjFactory,
            () -> dummyTxMgr
        );
    }

    @Test
    public void addIgnoreReasonsRollsBack() throws Exception
    {
        assertThat(rscData.addIgnoreReasons(LayerIgnoreReason.DRBD_SKIP_DISK)).isTrue();
        assertThat(rscData.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);

        dummyTxMgr.rollback();
        assertThat(rscData.getIgnoreReasons()).isEmpty();
    }

    @Test
    public void clearIgnoreReasonsRollsBackToCommittedState() throws Exception
    {
        rscData.addAllIgnoreReasons(EnumSet.of(LayerIgnoreReason.DRBD_SKIP_DISK, LayerIgnoreReason.RSC_INACTIVE));
        dummyTxMgr.commit();

        rscData.clearIgnoreReasons();
        assertThat(rscData.getIgnoreReasons()).isEmpty();

        dummyTxMgr.rollback();
        assertThat(rscData.getIgnoreReasons())
            .containsExactlyInAnyOrder(LayerIgnoreReason.DRBD_SKIP_DISK, LayerIgnoreReason.RSC_INACTIVE);
    }

    @Test
    public void resetIgnoreReasonsToRollsBack() throws Exception
    {
        rscData.addIgnoreReasons(LayerIgnoreReason.DRBD_SKIP_DISK);
        dummyTxMgr.commit();

        rscData.resetIgnoreReasonsTo(Collections.singleton(LayerIgnoreReason.RSC_CLONING));
        assertThat(rscData.getIgnoreReasons()).containsExactly(LayerIgnoreReason.RSC_CLONING);

        dummyTxMgr.rollback();
        assertThat(rscData.getIgnoreReasons()).containsExactly(LayerIgnoreReason.DRBD_SKIP_DISK);
    }

    @Test
    public void getIgnoreReasonsIsUnmodifiable() throws Exception
    {
        rscData.addIgnoreReasons(LayerIgnoreReason.DRBD_SKIP_DISK);
        Set<LayerIgnoreReason> reasons = rscData.getIgnoreReasons();
        assertThatThrownBy(() -> reasons.add(LayerIgnoreReason.DRBD_DISKLESS))
            .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(reasons::clear)
            .isInstanceOf(UnsupportedOperationException.class);
    }
}
