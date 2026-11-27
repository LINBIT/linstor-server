package com.linbit.linstor.dbcp.migration;

import com.linbit.linstor.DatabaseInfo.DbProduct;

import java.sql.Connection;
import java.sql.PreparedStatement;

/**
 * The property was used for a scenario where a resource could not run del-peer and forget-peer because it had
 * SkipDisk enabled. Instead the satellite wrote the property "Satellite/Drbd/NodeIdsToReset" which got send to the
 * controller and persisted there.
 *
 * <p>This property is no longer needed due to DrbdForgetUnknownPeer class that checks the metadata itself against
 * known node-ids and issues forget-peer where it is needed.
 */
@Migration(
    version = "2026.11.26.10.00",
    description = "Delete the no longer needed NodeIdsToReset property"
)
public class Migration_2026_11_26_RemoveObsoleteNodeIdsToResetProp extends LinstorMigration
{
    public static final String PROP_KEY_NODE_IDS_TO_RESET = "Satellite/Drbd/NodeIdsToReset";
    public static final String PROP_KEY_BACKUP_NODE_IDS_TO_RESET = "BackupShipping/BackupNodeIdsToReset";

    private static final String SQL_DELETE_PROP = "DELETE FROM PROPS_CONTAINERS WHERE PROP_KEY = ? OR PROP_KEY = ?";

    @Override
    public void migrate(Connection conRef, DbProduct dbProduct) throws Exception
    {
        try (PreparedStatement deleteStmt = conRef.prepareStatement(SQL_DELETE_PROP))
        {
            deleteStmt.setString(1, PROP_KEY_NODE_IDS_TO_RESET);
            deleteStmt.setString(2, PROP_KEY_BACKUP_NODE_IDS_TO_RESET);
            deleteStmt.executeUpdate();
        }
    }
}
