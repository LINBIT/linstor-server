package com.linbit.linstor.core.apicallhandler.controller;

import com.linbit.ImplementationError;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.PriorityProps;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.api.prop.Property;
import com.linbit.linstor.api.prop.RangeProperty;
import com.linbit.linstor.core.apicallhandler.response.ApiDatabaseException;
import com.linbit.linstor.core.identifier.VolumeNumber;
import com.linbit.linstor.core.objects.Resource;
import com.linbit.linstor.core.objects.ResourceDefinition;
import com.linbit.linstor.core.objects.ResourceGroup;
import com.linbit.linstor.core.objects.VolumeDefinition;
import com.linbit.linstor.core.repository.SystemConfRepository;
import com.linbit.linstor.dbdrivers.DatabaseException;
import com.linbit.linstor.layer.storage.BlockSizeConsts;
import com.linbit.linstor.propscon.InvalidKeyException;
import com.linbit.linstor.propscon.InvalidValueException;
import com.linbit.linstor.propscon.Props;
import com.linbit.linstor.storage.data.RscLayerSuffixes;
import com.linbit.linstor.storage.interfaces.categories.resource.AbsRscLayerObject;
import com.linbit.linstor.storage.interfaces.categories.resource.VlmProviderObject;
import com.linbit.linstor.storage.kinds.DeviceLayerKind;
import com.linbit.linstor.utils.layer.LayerRscUtils;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;

import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

@Singleton
public class CtrlRscDfnApiCallHelper
{
    public static final String KEY_PROP_DRBD_OPT_DISK_RS_DISC_GRAN = "rs-discard-granularity";
    public static final String FULL_KEY_RS_DISC_GRAN = ApiConsts.NAMESPC_DRBD_DISK_OPTIONS + "/" +
        KEY_PROP_DRBD_OPT_DISK_RS_DISC_GRAN;

    public static final String KEY_PROP_DRBD_OPT_DISK_DISC_GRAN = "discard-granularity";
    public static final String FULL_KEY_DISCARD_GRAN = ApiConsts.NAMESPC_DRBD_DISK_OPTIONS + "/" +
        KEY_PROP_DRBD_OPT_DISK_DISC_GRAN;

    public static final int DRBD_RS_DISC_GRAN_MIN = 4 * 1024; // min 4k
    private static final int DRBD_RS_DISC_GRAN_MAX = 1 * 1024 * 1024; // max 1M
    private static final int DRBD_DISCARD_GRAN_MAX = 128 * 1024 * 1024; // max 128M

    private final SystemConfRepository sysConfRepo;

    @Inject
    public CtrlRscDfnApiCallHelper(
        SystemConfRepository sysConfRepoRef
    )
    {
        sysConfRepo = sysConfRepoRef;
    }

    /**
     * Automatically updates the DRBD rs-discard-granularity and discard-granularity properties
     * for all volume definitions of the given resource definition.
     *
     * <p>For each volume definition, this method checks whether automatic management is enabled
     * for the respective property. If enabled, the property is recalculated based on the underlying
     * storage. If disabled, the property is removed unless it was explicitly set by the user
     * (indicated by the auto-flag being set to {@code false} on the volume definition level).
     *
     * @param rscDfnRef the resource definition whose volume definitions should be updated
     *
     * @return {@code true} if any DRBD properties were actually changed, {@code false} otherwise
     */
    public boolean updateDrbdProps(ResourceDefinition rscDfnRef)
    {
        boolean ret = false;
        try
        {
            final Iterator<VolumeDefinition> vlmDfnIt = rscDfnRef.iterateVolumeDfn();
            while (vlmDfnIt.hasNext())
            {
                final VolumeDefinition vlmDfn = vlmDfnIt.next();

                if (isAutoManagingEnabled(
                    vlmDfn,
                    ApiConsts.KEY_DRBD_AUTO_RS_DISCARD_GRANULARITY,
                    ApiConsts.NAMESPC_DRBD_OPTIONS
                ))
                {
                    ret |= updateRsDiscardGranProp(rscDfnRef, vlmDfn);
                }
                else
                {
                    // unset rs-discard-granularity unless explicitly set
                    // we consider the prop to be explicitly set if the auto-* is disabled on vlmDfn level
                    Props vlmDfnProps = vlmDfn.getProps();
                    @Nullable String autoProp = vlmDfnProps
                        .getProp(
                            ApiConsts.KEY_DRBD_AUTO_RS_DISCARD_GRANULARITY,
                            ApiConsts.NAMESPC_DRBD_OPTIONS
                        );
                    // TODO the prop was set on vlmdfn to mark that it is set by Linstor
                    // We still need to rework this, but need Linstor to know who set each property
                    // that is why it is removed here
                    if (!ApiConsts.VAL_FALSE.equalsIgnoreCase(autoProp))
                    {
                        @Nullable String removedProp = vlmDfnProps.removeProp(FULL_KEY_RS_DISC_GRAN);
                        ret |= removedProp != null;
                    }
                }

                if (isAutoManagingEnabled(
                    vlmDfn,
                    ApiConsts.KEY_DRBD_AUTO_DISCARD_GRANULARITY,
                    ApiConsts.NAMESPC_LINSTOR_DRBD
                ))
                {
                    ret |= updateDiscardGranProp(vlmDfn);
                }
                else
                {
                    Props vlmDfnProps = vlmDfn.getProps();
                    @Nullable String autoProp = vlmDfnProps
                        .getProp(
                            ApiConsts.KEY_DRBD_AUTO_DISCARD_GRANULARITY,
                            ApiConsts.NAMESPC_LINSTOR_DRBD
                        );
                    // autoProp == null -> default true
                    // TODO the prop was set on vlmdfn to mark that it is set by Linstor
                    // We still need to rework this, but need Linstor to know who set each property
                    // that is why it is removed here
                    if (!ApiConsts.VAL_FALSE.equalsIgnoreCase(autoProp))
                    {
                        @Nullable String removedProp = vlmDfnProps.removeProp(FULL_KEY_DISCARD_GRAN);
                        ret |= removedProp != null;
                    }
                }
            }

        }
        catch (DatabaseException exc)
        {
            throw new ApiDatabaseException(exc);
        }
        catch (InvalidKeyException | InvalidValueException exc)
        {
            throw new ImplementationError(exc);
        }
        return ret;
    }

    private boolean updateRsDiscardGranProp(
        ResourceDefinition rscDfnRef,
        final VolumeDefinition vlmDfnRef
    )
        throws InvalidValueException, DatabaseException
    {
        boolean propChanged = false;
        final Props vlmDfnProps = vlmDfnRef.getProps();

        final TreeSet<Long> discGrans = getDiscGrans(vlmDfnRef);
        final List<Resource> rscs = rscDfnRef.streamResource().toList();

        switch (chooseRsDiscardGran(discGrans, rscs))
        {
            case ChooseDiscGranResult.Uninitialized ignored -> {
                // noop, keep the property as it is
            }
            case ChooseDiscGranResult.Disable ignored -> {
                String oldProp = vlmDfnProps.removeProp(FULL_KEY_RS_DISC_GRAN);
                propChanged = oldProp != null;
            }
            case ChooseDiscGranResult.Value(long value) -> {
                String newProp = Long.toString(value);
                String oldProp = vlmDfnProps.setProp(FULL_KEY_RS_DISC_GRAN, newProp);
                propChanged = !newProp.equals(oldProp);
            }
        }
        return propChanged;
    }

    private boolean isAutoManagingEnabled(
        VolumeDefinition vlmDfnRef,
        String keyRef,
        String namespcRef
    )
    {
        // TODO after this gets reworked / made public, redirect CtrlRscCrtApiHelper's setInitialRsDiscGran accordingly.
        final @Nullable String setBy = getVlmDfnPrioProps(vlmDfnRef).getProp(keyRef, namespcRef);
        return setBy == null || setBy.equalsIgnoreCase(ApiConsts.VAL_TRUE);
    }

    /**
     * Uses the same order as the ConfFileBuilder of the satellite for the DRBD disk options of a volume, without the
     * levels of the volume, resource and node, as the properties set here apply to all nodes alike.
     */
    private PriorityProps getVlmDfnPrioProps(VolumeDefinition vlmDfnRef)
    {
        ResourceDefinition rscDfn = vlmDfnRef.getResourceDefinition();
        ResourceGroup rscGrp = rscDfn.getResourceGroup();
        return new PriorityProps(
            vlmDfnRef.getProps(),
            rscGrp.getVolumeGroupProps(vlmDfnRef.getVolumeNumber()),
            rscDfn.getProps(),
            rscGrp.getProps(),
            sysConfRepo.getCtrlConfForView()
        );
    }

    private ChooseDiscGranResult chooseRsDiscardGran(
        TreeSet<Long> discGransRef,
        List<Resource> rscsRef
    )
    {
        long rsDiscGranMax = getSmallestPeerMax(rscsRef, FULL_KEY_RS_DISC_GRAN, DRBD_RS_DISC_GRAN_MAX);
        discGransRef.remove(VlmProviderObject.UNINITIALIZED_SIZE);

        final ChooseDiscGranResult ret;
        if (discGransRef.isEmpty())
        {
            ret = ChooseDiscGranResult.UNINITIALIZED;
        }
        else if (discGransRef.contains(0L))
        {
            ret = ChooseDiscGranResult.DISABLE;
        }
        else
        {
            long selected = discGransRef.last();
            selected = Math.max(DRBD_RS_DISC_GRAN_MIN, selected);
            selected = Math.min(rsDiscGranMax, selected);
            ret = new ChooseDiscGranResult.Value(selected);
        }
        return ret;
    }

    /**
     * Returns the smallest maximum of the given DRBD option reported by the satellites of the given resources, or the
     * given default if none of them reports one.
     */
    private long getSmallestPeerMax(List<Resource> rscsRef, String keyRef, long dfltMaxRef)
    {
        TreeSet<Long> peerMaxs = new TreeSet<>();
        for (Resource rsc : rscsRef)
        {
            Property dynProp = rsc.getNode().getPeer().getDynamicProperty(keyRef);
            if (dynProp instanceof RangeProperty rangeProp)
            {
                peerMaxs.add(rangeProp.getMax());
            }
        }
        long ret;
        if (peerMaxs.isEmpty())
        {
            ret = dfltMaxRef;
        }
        else
        {
            ret = peerMaxs.first();
        }
        return ret;
    }

    private boolean updateDiscardGranProp(
        final VolumeDefinition vlmDfnRef
    )
        throws InvalidValueException, DatabaseException
    {
        boolean propChanged = false;
        final Props vlmDfnProps = vlmDfnRef.getProps();

        TreeSet<Long> discGrans = getDiscGrans(vlmDfnRef);
        long drbdBlockSize = getDrbdBlockSize(vlmDfnRef);
        long smallestPeerMax = getSmallestPeerMax(
            vlmDfnRef.getResourceDefinition().streamResource().toList(),
            FULL_KEY_DISCARD_GRAN,
            DRBD_DISCARD_GRAN_MAX
        );
        @Nullable Long chosenDiscGran = chooseDiscardGran(discGrans, drbdBlockSize, smallestPeerMax);

        if (chosenDiscGran != null)
        {
            String newProp = Long.toString(chosenDiscGran);
            @Nullable String oldProp = vlmDfnProps.setProp(
                FULL_KEY_DISCARD_GRAN,
                newProp
            );
            propChanged = !newProp.equals(oldProp);
        }
        else
        {
            @Nullable String oldProp = vlmDfnProps.removeProp(FULL_KEY_DISCARD_GRAN);
            propChanged = oldProp != null;
        }
        return propChanged;
    }

    static TreeSet<Long> getDiscGrans(final VolumeDefinition vlmDfnRef)
    {
        final VolumeNumber vlmNr = vlmDfnRef.getVolumeNumber();
        final TreeSet<Long> discGrans = new TreeSet<>();
        final Iterator<Resource> rscIt = vlmDfnRef.getResourceDefinition().iterateResource();
        while (rscIt.hasNext())
        {
            final Resource rsc = rscIt.next();
            final Set<AbsRscLayerObject<Resource>> drbdRscDataSet = LayerRscUtils.getRscDataByLayer(
                rsc.getLayerData(),
                DeviceLayerKind.DRBD
            );
            for (AbsRscLayerObject<Resource> drbdRscData : drbdRscDataSet)
            {
                // We need the discard granularity of the block device immediately below DRBD,
                // which may be LUKS / CACHE / BCACHE / NVME / WRITECACHE / STORAGE. The satellite
                // populates getDiscGran() per layer via lsblk against each layer's device path.
                AbsRscLayerObject<Resource> childRscData = drbdRscData.getChildBySuffix(
                    RscLayerSuffixes.SUFFIX_DATA
                );
                VlmProviderObject<Resource> childVlmData = childRscData.getVlmProviderObject(vlmNr);
                discGrans.add(childVlmData.getDiscGran());
            }
        }
        return discGrans;
    }

    /**
     * Aggregation for discard-granularity:
     * - If no values collected: null (don't write)
     * - If any value is 0: return 0 (explicitly disable discards)
     * - Otherwise: return max of all values, rounded up to a multiple of the block size, or 0 if that exceeds the
     *   maximum (see {@link #fitDiscardGran(long, long, long)})
     */
    static @Nullable Long chooseDiscardGran(TreeSet<Long> discGransRef, long blockSizeRef, long maxRef)
    {
        discGransRef.remove(VlmProviderObject.UNINITIALIZED_SIZE);
        @Nullable Long selected;
        if (discGransRef.isEmpty())
        {
            selected = null;
        }
        else if (discGransRef.contains(0L))
        {
            selected = 0L;
        }
        else
        {
            selected = fitDiscardGran(discGransRef.last(), blockSizeRef, maxRef);
        }
        return selected;
    }

    /**
     * DRBD only accepts a discard-granularity of 0 or a multiple of its block size, up to the maximum of the option.
     * The largest discard granularity of the devices below DRBD can be smaller than the block size (an emulated block
     * size, or a larger one of another node) or larger than the maximum (thin pools with large chunks).
     * In the latter case, diskful nodes disable discards anyway: the kernel stacks the larger granularity of the
     * backing device onto the configured one, which then exceeds DRBD's maximum discard size. Only diskless nodes
     * would keep the configured value and announce discards the diskful peers cannot serve.
     *
     * @return the given discard granularity rounded up to a multiple of the block size, or 0 (disable discards on all
     *     nodes) if that exceeds the maximum
     */
    private static long fitDiscardGran(long discGranRef, long blockSizeRef, long maxRef)
    {
        long rounded = Math.ceilDiv(discGranRef, blockSizeRef) * blockSizeRef;
        return rounded <= maxRef ? rounded : 0;
    }

    /**
     * Returns the DRBD block-size of the given volume definition, which the satellites write into the .res file
     */
    private long getDrbdBlockSize(VolumeDefinition vlmDfnRef)
    {
        long blockSize = BlockSizeConsts.DFLT_PHY_IO_SIZE;
        @Nullable String blockSizeStr = getVlmDfnPrioProps(vlmDfnRef).getProp(
            InternalApiConsts.KEY_DRBD_BLOCK_SIZE,
            ApiConsts.NAMESPC_DRBD_DISK_OPTIONS
        );
        if (blockSizeStr != null)
        {
            try
            {
                blockSize = Math.max(BlockSizeConsts.MIN_PHY_IO_SIZE, Long.parseLong(blockSizeStr));
            }
            catch (NumberFormatException ignored)
            {
                // the whitelist does not allow such a value, keep the default
            }
        }
        return blockSize;
    }

    private sealed interface ChooseDiscGranResult
        permits ChooseDiscGranResult.Uninitialized, ChooseDiscGranResult.Disable, ChooseDiscGranResult.Value
    {
        // singleton instances
        Uninitialized UNINITIALIZED = new Uninitialized();
        Disable DISABLE = new Disable();

        /**
         * No satellite has reported a discard granularity yet. An existing property (for
         * example the placeholder set at resource creation) must be kept
         */
        record Uninitialized() implements ChooseDiscGranResult
        {
        }

        /** A peer reported no discard support and the property must be removed */
        record Disable() implements ChooseDiscGranResult
        {
        }

        /** The discard granularity to set */
        record Value(long value) implements ChooseDiscGranResult
        {
        }
    }
}
