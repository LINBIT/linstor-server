package com.linbit.linstor.core;

import com.linbit.GuiceConfigModule;
import com.linbit.ImplementationError;
import com.linbit.linstor.ControllerDatabase;
import com.linbit.linstor.ControllerK8sCrdDatabase;
import com.linbit.linstor.InternalApiConsts;
import com.linbit.linstor.LinStorRuntimeException;
import com.linbit.linstor.annotation.Nullable;
import com.linbit.linstor.api.ApiConsts;
import com.linbit.linstor.core.cfg.CtrlConfig;
import com.linbit.linstor.core.cfg.CtrlTomlConfig;
import com.linbit.linstor.core.cfg.LinstorConfig;
import com.linbit.linstor.core.cfg.LinstorEnvParser;
import com.linbit.linstor.core.cfg.TomlConfigLoader;
import com.linbit.linstor.dbcp.DbConnectionPool;
import com.linbit.linstor.dbcp.DbConnectionPoolInitializer;
import com.linbit.linstor.dbcp.DbInitializer;
import com.linbit.linstor.dbcp.k8s.crd.DbK8sCrd;
import com.linbit.linstor.dbcp.k8s.crd.DbK8sCrdInitializer;
import com.linbit.linstor.dbcp.migration.AbsMigration;
import com.linbit.linstor.dbdrivers.DatabaseDriverInfo;
import com.linbit.linstor.dbdrivers.SQLUtils;
import com.linbit.linstor.dbdrivers.k8s.crd.GenCrdCurrent;
import com.linbit.linstor.logging.ErrorReporter;
import com.linbit.linstor.logging.LoggingModule;
import com.linbit.linstor.logging.StderrErrorReporter;
import com.linbit.linstor.modularcrypto.ModularCryptoProvider;
import com.linbit.linstor.transaction.ControllerK8sCrdTransactionMgrGenerator;
import com.linbit.utils.PairNonNull;

import static com.linbit.linstor.InternalApiConsts.EXIT_CODE_CMDLINE_ERROR;
import static com.linbit.linstor.InternalApiConsts.EXIT_CODE_CONFIG_PARSE_ERROR;
import static com.linbit.linstor.dbdrivers.derby.DbConstants.DATABASE_SCHEMA_NAME;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Callable;

import com.google.inject.Guice;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.Provider;
import com.moandjiezana.toml.Toml;
import edu.umd.cs.findbugs.annotations.SuppressFBWarnings;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientBuilder;
import org.apache.commons.dbcp2.ConnectionFactory;
import org.apache.commons.dbcp2.DriverManagerConnectionFactory;
import org.apache.commons.dbcp2.PoolableConnection;
import org.apache.commons.dbcp2.PoolableConnectionFactory;
import org.apache.commons.dbcp2.PoolingDataSource;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import picocli.CommandLine;

public class LinstorConfigTool
{
    private static @Nullable CommandLine commandLine;



    @CommandLine.Command(name = "linstor-config", subcommands = {
        CmdSetPlainPort.class,
        CmdSetPlainListen.class,
        CmdCreateDBTomlConfig.class,
        CmdSqlScript.class,
        CmdMigrateDatabaseConfig.class,
        CmdRunMigration.class,
        CmdAllMigrationsApplied.class,
        CmdDisableTokenAuth.class
    })
    private static class LinstorConfigCmd implements Callable<Object>
    {
        @Override
        public Object call()
        {
            commandLine.usage(System.err);
            return null;
        }
    }

    @CommandLine.Command(
        name = "create-db-file",
        description = "Write a database toml configuration file to standard out."
    )
    private static class CmdCreateDBTomlConfig implements Callable<Object>
    {
        @CommandLine.Option(
            names = {"--dbtype"},
            description = "Specify the database type. ['h2', 'postgresql', 'mariadb']"
        )
        private String dbtype = "h2";

        @CommandLine.Parameters(description = "Path to the database")
        private @Nullable String dbpath;

        @Override
        public @Nullable Object call() throws Exception
        {
            OutputStream os = System.out;

            DatabaseDriverInfo dbInfo = DatabaseDriverInfo.createDriverInfo(dbtype);

            String ctrlToml = """
                ## read all *.toml files of this directory after this file, sorted by file name.
                ## values of a later file override the ones set before.
                # includeDir = "controller.d"

                [db]
                user = "linstor"
                password = "linstor"

                ## jdbc connection url
                # connection_url = "jdbc:h2:/var/lib/linstor/linstordb"

                ## only for the file based h2 database, both in milliseconds:
                ## jdbc_write_delay = 0 makes a commit wait until its changes are on stable storage
                ## (the database file is then opened with O_DSYNC). h2's own default is 500.
                ## jdbc_retention_time is how long h2 keeps old versions of changed data in the
                ## database file. h2's own default is 45000, which lets the file grow considerably
                ## in combination with jdbc_write_delay = 0.
                ## a WRITE_DELAY or RETENTION_TIME option in the connection_url takes precedence.
                # jdbc_write_delay = 0
                # jdbc_retention_time = 0

                ## if you use TLS with crd
                # ca_certificate = "ca.pem"
                # client_certificate = "client.pem"
                # client_key_pkcs8_pem = "client-key.pkcs8"
                ## set client_key_password if private key has a password
                # client_key_password = "mysecret"

                ## for k8s crd
                # connection_url = "k8s"
                    [db.k8s]
                    ## how often to retry connecting to k8s crd
                    # request_retries = 5
                    ## how many rollack retries
                    # rollback_retires = 5

                [encrypt]
                ## provide passphrase here to auto unlock Linstor encryption master passphrase
                # passphrase = "mysecret"

                [http]
                # enabled = true
                # listen_addr = "::"
                # port = 3370

                [https]
                # enabled = false
                # listen_addr = "::"
                # port = 3371

                ## keystore containing the https server certificate
                # keystore = "/path/to/valid/file.jks"

                ## keystore password to unlock the server certificate
                # keystore_password = "linstor"

                ## to only allow clients with the correct certificates
                # truststore = "/path/to/valid/truststore.jks
                # truststore_password = "password"

                [ldap]
                # enabled = false

                ## allow_public_access: if no authorization fields are given allow users to work with the public context
                # allow_public_access = false

                ## uri: ldap uri to use e.g.: ldap://hostname
                # uri = ""

                ## distinguished name: {user} can be used as template for the user name
                # dn = "uid={user}"

                ## search base for the search_filter field
                # search_base = ""

                ## search_filter: ldap filter to restrict users on memberships
                # search_filter = ""

                [logging]
                # level = "info" # minimal log level 3rd party libs, can be trace, debug, info, warning, error
                # linstor_level = "info" # minimal log level for Linstor, can be trace, debug, info, warning, error

                ## path to the rest access log, if relative path it will be resolved to the linstor log directory
                # rest_access_log_path = "rest-access.log"

                ## rest_access_log_mode configures the way the log is archived
                ##   - "APPEND" will always append to the same file
                ##   - "ROTATE_HOURLY" will rotate the file on an hourly basis
                ##   - "ROTATE_DAILY"  will rotate the file on a daily basis
                ##   - "NO_LOG" will not write a access log file
                # rest_access_log_mode = "NO_LOG"

                [webUi]
                ## path to the web ui directory
                # directory = "./ui"
                """
                .replaceFirst("# connection_url = \".*\"", "connection_url = \"" + dbInfo.jdbcUrl(dbpath) + "\"");
            os.write(ctrlToml.getBytes(StandardCharsets.UTF_8));
            return null;
        }
    }

    @CommandLine.Command(name = "set-plain-port", description = "Set the controller plain tcp port.")
    private static class CmdSetPlainPort implements Callable<Object>
    {
        @CommandLine.Parameters(index = "0", description = "Database configuration file.")
        private File linstorTomlFile = new File("./linstor.toml");

        @CommandLine.Parameters(index = "1", description = "New Port number.")
        private int controllerPort = ApiConsts.DFLT_CTRL_PORT_PLAIN;

        @Override
        public Object call() throws Exception
        {
            try (PoolingDataSource<PoolableConnection> dataSource =
                     initConnectionProviderFromCfg(linstorTomlFile);
                 Connection con = dataSource.getConnection())
            {
                con.setSchema(DATABASE_SCHEMA_NAME);
                SQLUtils.executeStatement(con, String.format(
                    "UPDATE PROPS_CONTAINERS SET PROP_VALUE='%d' " +
                        "WHERE PROPS_INSTANCE='/CTRL' AND PROP_KEY='netcom/PlainConnector/port'",
                    controllerPort));
                con.commit();
                System.out.println("Controller plain port set to " + controllerPort);
            }
            return null;
        }
    }

    @CommandLine.Command(name = "set-plain-listen", description = "Set the controller plain listen/bind address.")
    private static class CmdSetPlainListen implements Callable<Object>
    {
        @CommandLine.Parameters(index = "0", description = "Database configuration file.")
        private File linstorTomlFile = new File("./linstor.toml");

        @CommandLine.Parameters(index = "1", description = "new Port number.")
        private String listenAddress = "::0";

        @Override
        public Object call() throws Exception
        {
            try (PoolingDataSource<PoolableConnection> dataSource =
                     initConnectionProviderFromCfg(linstorTomlFile);
                 Connection con = dataSource.getConnection())
            {
                con.setSchema(DATABASE_SCHEMA_NAME);
                SQLUtils.executeStatement(con, String.format(
                    "UPDATE PROPS_CONTAINERS SET PROP_VALUE='%s' " +
                        "WHERE PROPS_INSTANCE='/CTRL' AND PROP_KEY='netcom/PlainConnector/bindaddress'",
                    listenAddress));
                con.commit();

                System.out.println("Controller plain listen address set to " + listenAddress);
            }

            return null;
        }
    }

    @SuppressFBWarnings("UWF_NULL_FIELD")
    @CommandLine.Command(name = "sql-script", description = "Runs a SQL script against the Linstor DB.")
    private static class CmdSqlScript implements Callable<Object>
    {
        @CommandLine.Parameters(index = "0", description = "Database configuration file.")
        private File linstorTomlFile = new File("./linstor.toml");

        @CommandLine.Parameters(index = "1", description = "SQL script.", arity = "0..1")
        private @Nullable File sqlFile = null;

        @Override
        public Object call() throws Exception
        {
            Reader input = sqlFile != null ? new FileReader(sqlFile, StandardCharsets.UTF_8) : new InputStreamReader(System.in, StandardCharsets.UTF_8);

            try (PoolingDataSource<PoolableConnection> dataSource =
                     initConnectionProviderFromCfg(linstorTomlFile);
                 Connection con = dataSource.getConnection())
            {
                con.setAutoCommit(false);
                try
                {
                    SQLUtils.runSql(con, new BufferedReader(input));
                    con.commit();
                }
                catch (IOException ioExc)
                {
                    System.err.println(String.format("Error reading sql script '%s'", sqlFile.toString()));
                    System.exit(EXIT_CODE_CMDLINE_ERROR);
                }
                catch (SQLException sqlExc)
                {
                    System.err.println(sqlExc.getMessage());
                    System.exit(EXIT_CODE_CMDLINE_ERROR);
                }
            }

            return null;
        }
    }

    @CommandLine.Command(name = "migrate-database-config", description = "migrate old database.cfg to linstor.toml")
    private static class CmdMigrateDatabaseConfig implements Callable<Object>
    {
        @CommandLine.Parameters(index = "0", description = "Old Database configuration file.")
        private File linstorTomlFile = new File("./datbase.cfg");

        @CommandLine.Parameters(index = "1", description = "Linstor toml configuration file.")
        private File tomlFile = new File("./linstor.toml");

        @Override
        public Object call() throws Exception
        {
            Properties dbProps = new Properties();

            if (!linstorTomlFile.exists())
            {
                System.err.println(String.format("Old database config file does not exist: '%s'.", linstorTomlFile));
                System.exit(EXIT_CODE_CONFIG_PARSE_ERROR);
            }

            try (FileInputStream fis = new FileInputStream(linstorTomlFile))
            {
                dbProps.loadFromXML(fis);
            }

            final String tomlDBEntry = String.format("""
                [db]
                  user = "%s"
                  password = "%s"
                  connection_url = "%s"
                """,
                dbProps.getProperty("user"),
                dbProps.getProperty("password"),
                dbProps.getProperty("connection-url")
            );

            if (tomlFile.exists())
            {
                try
                {
                    Toml linstorToml = new Toml().read(tomlFile);
                    if (linstorToml.containsTable("db"))
                    {
                        System.out.println(
                            String.format("'%s' already contains [db] section, skipping operation.",
                                tomlFile.toString()
                            )
                        );
                    }
                    else
                    {
                        FileWriter fileWriter = new FileWriter(tomlFile, StandardCharsets.UTF_8, true);
                        fileWriter.write(tomlDBEntry);
                        fileWriter.close();

                        System.out.println(
                            String.format("Appended [db] section to '%s'.", tomlFile.toString())
                        );
                    }
                }
                catch (RuntimeException tomlExc)
                {
                    System.err.println(
                        String.format("Error parsing '%s': %s", tomlFile.toString(), tomlExc.getMessage())
                    );
                    System.exit(InternalApiConsts.EXIT_CODE_CONFIG_PARSE_ERROR);
                }
            }
            else
            {
                FileWriter fileWriter = new FileWriter(tomlFile, StandardCharsets.UTF_8);
                fileWriter.write(tomlDBEntry);
                fileWriter.close();

                System.out.println(
                    String.format("Successfully wrote '%s'.", tomlFile.toString())
                );
            }

            return null;
        }
    }

    @CommandLine.Command(name = "run-migration", description = "migrate configured database to the latest version")
    private static class CmdRunMigration implements Callable<Object>
    {
        @CommandLine.Option(
            names = {"--to-version"},
            description = "Specify the database version to migrate to. " +
                "Migrates to the latest version if this option is omitted"
        ) private @Nullable String toVersion;

        @CommandLine.Unmatched
        private String[] args = new String[0];
        @Override
        public Object call() throws Exception
        {
            CtrlConfig cfg = new CtrlConfig(args);
            ErrorReporter reporter = new StderrErrorReporter("linstor-config");
            PairNonNull<DbInitializer, ControllerDatabase> databasePair = dbFromConfig(reporter, cfg);

            if (toVersion == null)
            {
                databasePair.objA.initialize();
            }
            else
            {
                databasePair.objA.migrateTo(toVersion);
            }
            databasePair.objB.shutdown(true);
            return null;
        }
    }

    @CommandLine.Command(name = "all-migrations-applied", description = "checks whether the database needs migrating")
    private static class CmdAllMigrationsApplied implements Callable<Integer>
    {
        @CommandLine.Unmatched
        private String[] args = new String[0];

        @Override
        public Integer call() throws Exception
        {
            CtrlConfig cfg = new CtrlConfig(args);
            ErrorReporter reporter = new StderrErrorReporter("linstor-config");
            PairNonNull<DbInitializer, ControllerDatabase> databasePair = dbFromConfig(reporter, cfg);

            int result = 0;
            if (databasePair.objA.needsMigration())
            {
                System.out.println("needs migration");
                result = 1;
                System.exit(1);
            }
            else
            {
                System.out.println("no migration needed");
            }
            databasePair.objB.shutdown(true);

            return result;
        }
    }

    @CommandLine.Command(
        name = "disable-token-auth",
        description = "Disable token authentication in the LINSTOR database."
    )
    private static class CmdDisableTokenAuth implements Callable<Object>
    {
        @CommandLine.Option(names = {"-c", "--config-directory"},
            description = "Configuration directory for the controller"
        )
        private String configurationDirectory = "/etc/linstor";

        @Override
        public Object call() throws Exception
        {
            CtrlConfig cfg = new CtrlConfig(new String[]{"-c", configurationDirectory});
            ErrorReporter reporter = new StderrErrorReporter("linstor-config");
            DatabaseDriverInfo.DatabaseType dbType = Controller.checkDatabaseConfig(reporter, cfg);

            switch (dbType)
            {
                case SQL -> disableTokenAuthSql(cfg);
                case K8S_CRD -> disableTokenAuthK8s();
                default -> throw new ImplementationError(
                    String.format("Unrecognized database type '%s'", dbType));
            }

            System.out.println(
                "Token authentication disabled.\n" +
                    "Please restart the linstor-controller for this to take effect."
            );
            return null;
        }
    }

    private static void disableTokenAuthSql(CtrlConfig cfg) throws Exception
    {
        try (PoolingDataSource<PoolableConnection> dataSource =
                 initConnectionProvider(
                     cfg.getDbConnectionUrl(),
                     cfg.getDbUser(),
                     cfg.getDbPassword());
             Connection con = dataSource.getConnection())
        {
            con.setSchema(DATABASE_SCHEMA_NAME);
            SQLUtils.executeStatement(con,
                "DELETE FROM PROPS_CONTAINERS " +
                    "WHERE PROPS_INSTANCE='/CTRL' AND PROP_KEY='Auth/TokenAuthenticationEnabled'");
            con.commit();
        }
    }

    private static void disableTokenAuthK8s()
    {
        String propKey = "Auth/TokenAuthenticationEnabled";

        String k8sResourceName = GenCrdCurrent.deriveKey("/CTRL:" + propKey);

        try (KubernetesClient k8sClient = new KubernetesClientBuilder().build())
        {
            k8sClient.resources(GenCrdCurrent.PropsContainers.class)
                .withName(k8sResourceName)
                .delete();
        }
    }

    public static void main(String[] args)
    {
        commandLine = new CommandLine(new LinstorConfigCmd());

        commandLine.parseWithHandler(new CommandLine.RunLast(), args);
    }

    private static PoolingDataSource<PoolableConnection> initConnectionProvider(
        final String connUrl,
        final String user,
        final String password)
    {
        Properties dbProps = new Properties();
        if (user != null)
        {
            dbProps.setProperty("user", user);
        }
        if (password != null)
        {
            dbProps.setProperty("password", password);
        }
        ConnectionFactory connFactory = new DriverManagerConnectionFactory(
            connUrl,
            dbProps
        );
        PoolableConnectionFactory poolConnFactory = new PoolableConnectionFactory(connFactory, null);

        GenericObjectPoolConfig<PoolableConnection> poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setFairness(true);

        GenericObjectPool<PoolableConnection> connPool = new GenericObjectPool<>(poolConnFactory, poolConfig);

        poolConnFactory.setPool(connPool);

        return new PoolingDataSource<>(connPool);
    }

    private static PoolingDataSource<PoolableConnection> initConnectionProviderFromCfg(final File tomlFile)
    {
        PoolingDataSource<PoolableConnection> dataSource = null;
        if (!tomlFile.exists())
        {
            // the file is given explicitly, so a path that does not exist is a typo and not an empty configuration
            System.err.println(String.format("Configuration file '%s' does not exist", tomlFile));
            System.exit(EXIT_CODE_CONFIG_PARSE_ERROR);
        }
        try
        {
            // unmodified connection-url. H2 will shutdown automatically
            @Nullable String connectionUrl = null;
            @Nullable String user = null;
            @Nullable String password = null;
            for (CtrlTomlConfig linstorToml :
                TomlConfigLoader.loadAll(
                    tomlFile.toPath(),
                    CtrlTomlConfig.class,
                    null,
                    System.getenv(LinstorEnvParser.LS_INCLUDE_DIRECTORY),
                    LinstorConfig.LINSTOR_CTRL_INCLUDE_DIR
                ).configs())
            {
                CtrlTomlConfig.DB db = linstorToml.getDB();
                connectionUrl = db.getConnectionUrl() != null ? db.getConnectionUrl() : connectionUrl;
                user = db.getUser() != null ? db.getUser() : user;
                password = db.getPassword() != null ? db.getPassword() : password;
            }

            dataSource = initConnectionProvider(connectionUrl, user, password);
        }
        catch (LinStorRuntimeException exc)
        {
            System.err.println(String.format("Unable to parse configuration file: %s", exc.getMessage()));
            System.exit(EXIT_CODE_CONFIG_PARSE_ERROR);
        }
        return dataSource;
    }


    private static PairNonNull<DbInitializer, ControllerDatabase> dbFromConfig(ErrorReporter reporter, CtrlConfig cfg)
        throws Exception
    {
        DatabaseDriverInfo.DatabaseType dbType = Controller.checkDatabaseConfig(reporter, cfg);
        List<Module> injModList = new ArrayList<>(Arrays.asList(
            new GuiceConfigModule(),
            new LoggingModule(reporter)
        ));

        final boolean haveFipsInit = LinStor.initializeFips(reporter);
        LinStor.loadModularCrypto(injModList, reporter, haveFipsInit);
        final Injector injector = Guice.createInjector(injModList);
        ModularCryptoProvider cryptoProvider = injector.getInstance(ModularCryptoProvider.class);
        AbsMigration.setModularCryptoProvider(cryptoProvider);
        reporter.logInfo("Cryptography provider: Using %s", cryptoProvider.getModuleIdentifier());


        // We load our DBInitializer manually here, as using dependency injection is complicated :/
        DbInitializer initializer = null;
        ControllerDatabase database = null;
        switch (dbType)
        {
            case SQL ->
            {
                database = new DbConnectionPool(cfg, reporter);
                initializer = new DbConnectionPoolInitializer(
                    reporter,
                    database,
                    cfg
                );
            }
            case K8S_CRD ->
            {
                Provider<ControllerK8sCrdDatabase> k8sCrdProvider = new Provider<>()
                {
                    private final DbK8sCrd dbK8sCrd = new DbK8sCrd(
                        reporter,
                        cfg,
                        new ControllerK8sCrdTransactionMgrGenerator(this),
                        this
                    );
                    @Override
                    public ControllerK8sCrdDatabase get()
                    {
                        return dbK8sCrd;
                    }
                };

                database = k8sCrdProvider.get();
                initializer = new DbK8sCrdInitializer(reporter, database, cfg);
            }
            default -> throw new ImplementationError(String.format("Unrecognized database type '%s'", dbType));
        }
        return new PairNonNull<>(initializer, database);
    }
}
