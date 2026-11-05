package com.linbit.linstor.layer.drbd.drbdstate;

import com.linbit.linstor.annotation.Nullable;

public enum DiskState
{
    DISKLESS(Consts.DS_LABEL_DISKLESS),
    ATTACHING(Consts.DS_LABEL_ATTACHING),
    DETACHING(Consts.DS_LABEL_DETACHING),
    FAILED(Consts.DS_LABEL_FAILED),
    NEGOTIATING(Consts.DS_LABEL_NEGOTIATING),
    INCONSISTENT(Consts.DS_LABEL_INCONSISTENT),
    OUTDATED(Consts.DS_LABEL_OUTDATED),
    UNKNOWN(Consts.DS_LABEL_UNKNOWN),
    CONSISTENT(Consts.DS_LABEL_CONSISTENT),
    UP_TO_DATE(Consts.DS_LABEL_UP_TO_DATE);

    private final String diskLabel;

    DiskState(String label)
    {
        diskLabel = label;
    }

    public static DiskState parseDiskState(@Nullable String label)
    {
        return switch (label)
        {
            case Consts.DS_LABEL_DISKLESS -> DiskState.DISKLESS;
            case Consts.DS_LABEL_ATTACHING -> DiskState.ATTACHING;
            case Consts.DS_LABEL_DETACHING -> DiskState.DETACHING;
            case Consts.DS_LABEL_FAILED -> DiskState.FAILED;
            case Consts.DS_LABEL_NEGOTIATING -> DiskState.NEGOTIATING;
            case Consts.DS_LABEL_INCONSISTENT -> DiskState.INCONSISTENT;
            case Consts.DS_LABEL_OUTDATED -> DiskState.OUTDATED;
            case Consts.DS_LABEL_CONSISTENT -> DiskState.CONSISTENT;
            case Consts.DS_LABEL_UP_TO_DATE -> DiskState.UP_TO_DATE;
            case Consts.DS_LABEL_UNKNOWN -> DiskState.UNKNOWN;
            case null, default -> DiskState.UNKNOWN;
        };
    }

    @Override
    public String toString()
    {
        return diskLabel;
    }

    public String getLabel()
    {
        return diskLabel;
    }

    public boolean oneOf(DiskState... states)
    {
        boolean oneOf = false;
        for (DiskState state : states)
        {
            if (this.equals(state))
            {
                oneOf = true;
                break;
            }
        }
        return oneOf;
    }

    private static class Consts
    {
        private static final String DS_LABEL_DISKLESS = "Diskless";
        private static final String DS_LABEL_ATTACHING = "Attaching";
        private static final String DS_LABEL_DETACHING = "Detaching";
        private static final String DS_LABEL_FAILED = "Failed";
        private static final String DS_LABEL_NEGOTIATING = "Negotiating";
        private static final String DS_LABEL_INCONSISTENT = "Inconsistent";
        private static final String DS_LABEL_OUTDATED = "Outdated";
        private static final String DS_LABEL_UNKNOWN = "DUnknown";
        private static final String DS_LABEL_CONSISTENT = "Consistent";
        private static final String DS_LABEL_UP_TO_DATE = "UpToDate";
    }
}
