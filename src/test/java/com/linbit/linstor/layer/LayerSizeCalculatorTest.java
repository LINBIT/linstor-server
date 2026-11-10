package com.linbit.linstor.layer;

import com.linbit.ImplementationError;
import com.linbit.ValueOutOfRangeException;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.apicallhandler.controller.helpers.EncryptionHelper;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.StorPool;
import com.linbit.linstor.layer.bcache.BCacheLayerSizeCalculator;
import com.linbit.linstor.propscon.ReadOnlyProps;
import com.linbit.linstor.security.GenericDbBase;
import com.linbit.linstor.storage.StorageConstants;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.storage.kinds.DeviceProviderKind;
import com.linbit.linstor.test.factories.ResourceTestFactory;
import com.linbit.linstor.test.factories.StorPoolTestFactory;
import com.linbit.linstor.test.factories.VolumeTestFactory;
import com.linbit.linstor.utils.layer.LayerRscUtils;

import jakarta.inject.Inject;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class LayerSizeCalculatorTest extends GenericDbBase
{
    private static final String ALLOC_GRAN_KEY = StorageConstants.NAMESPACE_INTERNAL + "/" +
        InternalApiConsts.ALLOCATION_GRANULARITY;

    @Inject LayerSizeHelper layerSizeHelper;

    @Inject ResourceTestFactory rscFactory;
    @Inject VolumeTestFactory vlmFactory;
    @Inject StorPoolTestFactory spFactory;

    @Inject EncryptionHelper encrHelper;

    @Before
    public void setup() throws Exception
    {
        setUpAndEnterScope();
        byte[] testMasterKey = encrHelper.generateSecret();
        encrHelper.setPassphraseImpl("testPassphrase".getBytes(), testMasterKey);
        @Nullable ReadOnlyProps encryptedNamespace = encrHelper.getEncryptedNamespace();
        if (encryptedNamespace == null)
        {
            throw new ImplementationError(
                "encryption namespace must not be null after encrHelper.setPassphraseImpl was called"
            );
        }
        encrHelper.setCryptKey(testMasterKey, encryptedNamespace, false);
    }

    @Test
    public void genericSizeTest() throws Exception
    {
        Resource rsc = new Builder().build();
        // assertVlmSize(rsc, DeviceLayerKind.DRBD, 12 * 1024, 12 * 1024);
        // STORAGE layer does not override allocated size to not screw up satellite's tracking of that field
        assertVlmSize(rsc, DeviceLayerKind.STORAGE, 12 * 1024, -1);
    }

    /**
     * The storage layer rounds up to the extent size of the storage pool. A writecache layer between DRBD and
     * the storage has to hand that additional space up, otherwise DRBD calculates a smaller usable size than the
     * DRBD device has on the node (and passes it to "create-md --effective-size").
     */
    @Test
    public void writecacheHandsRoundedUpSizeToDrbd() throws Exception
    {
        assertDrbdUsableSizeAsOnPlainStorage(
            DeviceLayerKind.WRITECACHE,
            0,
            ApiConsts.NAMESPC_WRITECACHE + "/" + ApiConsts.KEY_WRITECACHE_POOL_NAME
        );
    }

    @Test
    public void cacheHandsRoundedUpSizeToDrbd() throws Exception
    {
        assertDrbdUsableSizeAsOnPlainStorage(
            DeviceLayerKind.CACHE,
            0,
            ApiConsts.NAMESPC_CACHE + "/" + ApiConsts.KEY_CACHE_CACHE_POOL_NAME,
            ApiConsts.NAMESPC_CACHE + "/" + ApiConsts.KEY_CACHE_META_POOL_NAME
        );
    }

    @Test
    public void bcacheHandsRoundedUpSizeToDrbd() throws Exception
    {
        assertDrbdUsableSizeAsOnPlainStorage(
            DeviceLayerKind.BCACHE,
            BCacheLayerSizeCalculator.BCACHE_METADATA_SIZE_IN_KIB,
            ApiConsts.NAMESPC_BCACHE + "/" + ApiConsts.KEY_BCACHE_POOL_NAME
        );
    }

    @Test
    public void nvmeHandsRoundedUpSizeToDrbd() throws Exception
    {
        assertDrbdUsableSizeAsOnPlainStorage(DeviceLayerKind.NVME, 0);
    }

    /**
     * Builds "DRBD,STORAGE" and "DRBD,[middleLayer],STORAGE" with a size that does not fit the extent size once
     * the DRBD meta data is added. Every layer has to end up with the usable size of its data child minus its own
     * meta data on the data device, so DRBD only loses that meta data compared to DRBD directly on the storage.
     */
    private void assertDrbdUsableSizeAsOnPlainStorage(
        DeviceLayerKind middleLayerRef,
        long middleLayerMdSizeRef,
        String... poolPropKeysRef
    )
        throws Exception
    {
        final long vlmDfnSize = 100 * 1024;
        final long extentSize = 4 * 1024;

        Resource plainRsc = new Builder()
            .withNodeName("plainNode")
            .withRscName("plain")
            .withSize(vlmDfnSize)
            .withSpProp(ALLOC_GRAN_KEY, Long.toString(extentSize))
            .build();
        long plainStorageUsable = getVlmData(plainRsc, DeviceLayerKind.STORAGE).getUsableSize();
        long plainDrbdUsable = getVlmData(plainRsc, DeviceLayerKind.DRBD).getUsableSize();
        // sanity checks, otherwise this test would not test anything
        assertEquals(0, plainStorageUsable % extentSize);
        assertTrue(
            "storage did not round up, DRBD usable size: " + plainDrbdUsable,
            plainDrbdUsable > vlmDfnSize
        );

        Builder builder = new Builder()
            .withRscName("stacked")
            .withSize(vlmDfnSize)
            .withSpProp(ALLOC_GRAN_KEY, Long.toString(extentSize))
            .withLayerStack(DeviceLayerKind.DRBD, middleLayerRef, DeviceLayerKind.STORAGE);
        for (String poolPropKey : poolPropKeysRef)
        {
            builder.withRscProp(poolPropKey, builder.spName);
        }
        Resource stackedRsc = builder.build();

        VlmProviderObject<Resource> storageVlmData = getVlmData(stackedRsc, DeviceLayerKind.STORAGE);
        VlmProviderObject<Resource> middleVlmData = getVlmData(stackedRsc, middleLayerRef);
        VlmProviderObject<Resource> drbdVlmData = getVlmData(stackedRsc, DeviceLayerKind.DRBD);

        assertEquals(plainStorageUsable, storageVlmData.getUsableSize());
        assertEquals(
            middleLayerRef + " does not hand the usable size of its data child up",
            storageVlmData.getUsableSize() - middleLayerMdSizeRef,
            middleVlmData.getUsableSize()
        );
        assertEquals(
            "DRBD above " + middleLayerRef + " does not use the usable size of " + middleLayerRef,
            plainDrbdUsable - middleLayerMdSizeRef,
            drbdVlmData.getUsableSize()
        );
    }

    private VlmProviderObject<Resource> getVlmData(Resource rscRef, DeviceLayerKind layerRef)
        throws ValueOutOfRangeException
    {
        @Nullable VlmProviderObject<Resource> ret = null;
        for (AbsRscLayerObject<Resource> rscData : LayerRscUtils.getRscDataByLayer(rscRef.getLayerData(), layerRef))
        {
            if (rscData.getResourceNameSuffix().isEmpty())
            {
                ret = rscData.getVlmProviderObject(new VolumeNumber(0));
            }
        }
        assertNotNull(ret);
        return ret;
    }

    private void assertVlmSize(
        Resource rscRef,
        DeviceLayerKind layerRef,
        long expUsableSizeRef,
        long expAllocatedSizeRef
    )
        throws ValueOutOfRangeException
    {
        assertVlmSize(rscRef, 0, "", layerRef, expUsableSizeRef, expAllocatedSizeRef);
    }

    private void assertVlmSize(
        Resource rscRef,
        int vlmNrRef,
        String rscSuffixRef,
        DeviceLayerKind layerRef,
        long expUsableSizeRef,
        long expAllocatedSizeRef
    )
        throws ValueOutOfRangeException
    {
        Set<AbsRscLayerObject<Resource>> rscDataByLayerSet = LayerRscUtils.getRscDataByLayer(
            rscRef.getLayerData(),
            layerRef
        );
        @Nullable AbsRscLayerObject<Resource> rscData = null;
        for (AbsRscLayerObject<Resource> elem : rscDataByLayerSet)
        {
            if (elem.getResourceNameSuffix().equals(rscSuffixRef))
            {
                rscData = elem;
                break;
            }
        }
        assertNotNull(rscData);
        @Nullable VlmProviderObject<Resource> vlmData = rscData.getVlmProviderObject(new VolumeNumber(vlmNrRef));
        assertNotNull(vlmData);
        assertEquals(expAllocatedSizeRef, vlmData.getAllocatedSize());
        assertEquals(expUsableSizeRef, vlmData.getUsableSize());
    }

    private class Builder
    {
        String nodeName = "node";
        String rscName = "rsc";
        int vlmNr = 0;
        String spName = "mySp";
        DeviceProviderKind spKind = DeviceProviderKind.LVM;

        long size = 10 * 1024; // 10 MiB
        List<DeviceLayerKind> layerStack = Arrays.asList(
            DeviceLayerKind.DRBD,
            DeviceLayerKind.STORAGE
        );

        LayerPayload layerPayload = new LayerPayload();
        private Map<String, String> spPropsMap = new HashMap<>();
        private Map<String, String> rscPropsMap = new HashMap<>();

        private Resource build() throws Exception
        {
            Resource rsc = rscFactory.builder(nodeName, rscName)
                .setLayerStack(layerStack)
                .build();
            rsc.getProps().map().putAll(rscPropsMap);
            StorPool storPool = spFactory.builder(nodeName, spName)
                .setDriverKind(spKind)
                .build();
            storPool.getProps().map().putAll(spPropsMap);
            layerPayload.putStorageVlmPayload("", vlmNr, storPool);
            vlmFactory.builder(nodeName, rscName, vlmNr)
                .setSize(size)
                .setLayerPayload(layerPayload)
                .build();

            return rsc;
        }

        public Builder withNodeName(String nodeNameRef)
        {
            nodeName = nodeNameRef;
            return this;
        }

        public Builder withRscName(String rscNameRef)
        {
            rscName = rscNameRef;
            return this;
        }

        public Builder withLayerStack(DeviceLayerKind... layerStackRef)
        {
            layerStack = Arrays.asList(layerStackRef);
            return this;
        }

        public Builder withRscProp(String fullKey, String value)
        {
            rscPropsMap.put(fullKey, value);
            return this;
        }

        public Builder withSize(long sizeRef)
        {
            size = sizeRef;
            return this;
        }

        public Builder withLayerPayload(LayerPayload layerPayloadRef)
        {
            layerPayload = layerPayloadRef;
            return this;
        }

        public Builder withSpProp(String fullKey, String value)
        {
            spPropsMap.put(fullKey, value);
            return this;
        }
    }
}
