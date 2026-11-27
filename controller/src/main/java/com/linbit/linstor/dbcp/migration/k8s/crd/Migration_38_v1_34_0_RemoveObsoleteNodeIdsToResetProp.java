package com.linbit.linstor.dbcp.migration.k8s.crd;

import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.dbcp.migration.Migration_2026_11_26_RemoveObsoleteNodeIdsToResetProp;
import com.linbit.linstor.dbdrivers.DatabaseTable;
import com.linbit.linstor.dbdrivers.k8s.crd.GenCrdV1_34_0;
import com.linbit.linstor.dbdrivers.k8s.crd.GenCrdV1_34_0.PropsContainers;
import com.linbit.linstor.dbdrivers.k8s.crd.GenCrdV1_34_0.PropsContainersSpec;
import com.linbit.linstor.transaction.K8sCrdTransaction;

import java.util.Collection;

/**
 * See {@link Migration_2026_11_26_RemoveObsoleteNodeIdsToResetProp}
 */
@K8sCrdMigration(
    description = "Delete the no longer needed NodeIdsToReset property",
    version = 38
)
public class Migration_38_v1_34_0_RemoveObsoleteNodeIdsToResetProp extends BaseK8sCrdMigration
{
    private static final DatabaseTable PROPS_CONTAINERS = GenCrdV1_34_0.GeneratedDatabaseTables.PROPS_CONTAINERS;

    public Migration_38_v1_34_0_RemoveObsoleteNodeIdsToResetProp()
    {
        super(GenCrdV1_34_0.createMigrationContext());
    }

    @Override
    public @Nullable MigrationResult migrateImpl(MigrationContext migrationCtxRef) throws Exception
    {
        // same CRD version for from and to, so all changes can go through one transaction
        cleanup(migrationCtxRef.txTo);

        return null;
    }

    static void cleanup(K8sCrdTransaction tx)
    {
        Collection<PropsContainers> propertiesToRemove = tx.<PropsContainers, PropsContainersSpec> getCrd(
            PROPS_CONTAINERS,
            crd ->
            {
                String propKey = crd.getSpec().propKey;
                return propKey.equals(
                    Migration_2026_11_26_RemoveObsoleteNodeIdsToResetProp.PROP_KEY_NODE_IDS_TO_RESET
                ) || propKey.equals(
                    Migration_2026_11_26_RemoveObsoleteNodeIdsToResetProp.PROP_KEY_BACKUP_NODE_IDS_TO_RESET
                );
            }
        ).values();
        for (PropsContainers propToRemove : propertiesToRemove)
        {
            tx.delete(PROPS_CONTAINERS, propToRemove);
        }
    }
}
