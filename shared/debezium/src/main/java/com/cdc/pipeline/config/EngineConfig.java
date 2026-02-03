package com.cdc.pipeline.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

/**
 * Configuration manager for Debezium Solace Engine.
 */
public class EngineConfig {

    private static final Logger logger = LoggerFactory.getLogger(EngineConfig.class);

    // Oracle connection
    private String oracleHostname;
    private int oraclePort;
    private String oracleUser;
    private String oraclePassword;
    private String oracleDbName;
    private String oraclePdbName;

    // Debezium settings
    private String serverName;
    private String tableIncludeList;
    private String snapshotMode;
    private int maxBatchSize;
    private int maxQueueSize;
    private int pollIntervalMs;
    private String offsetStorageDir;

    // Solace settings
    private SolaceConfig solaceConfig;

    // Server settings
    private int healthPort;

    private EngineConfig() {
        this.solaceConfig = new SolaceConfig();
    }

    /**
     * Load configuration from environment variables and optional config file.
     */
    public static EngineConfig load() {
        EngineConfig config = new EngineConfig();

        // Try to load from config file first
        String configFile = System.getenv("CONFIG_FILE");
        if (configFile != null && Files.exists(Path.of(configFile))) {
            config.loadFromFile(configFile);
        }

        // Override with environment variables
        config.loadFromEnvironment();

        return config;
    }

    private void loadFromFile(String filePath) {
        try (InputStream input = new FileInputStream(filePath)) {
            Properties props = new Properties();
            props.load(input);

            // Map properties to fields
            oracleHostname = props.getProperty("oracle.hostname", oracleHostname);
            oraclePort = Integer.parseInt(props.getProperty("oracle.port", String.valueOf(oraclePort)));
            oracleUser = props.getProperty("oracle.user", oracleUser);
            oraclePassword = props.getProperty("oracle.password", oraclePassword);
            oracleDbName = props.getProperty("oracle.dbname", oracleDbName);
            oraclePdbName = props.getProperty("oracle.pdb.name", oraclePdbName);

            serverName = props.getProperty("server.name", serverName);
            tableIncludeList = props.getProperty("table.include.list", tableIncludeList);
            snapshotMode = props.getProperty("snapshot.mode", snapshotMode);

            logger.info("Loaded configuration from: {}", filePath);

        } catch (IOException e) {
            logger.warn("Could not load config file: {}", filePath);
        }
    }

    private void loadFromEnvironment() {
        // Oracle connection
        oracleHostname = getEnv("ORACLE_HOSTNAME", "localhost");
        oraclePort = getEnvInt("ORACLE_PORT", 1521);
        oracleUser = getEnv("ORACLE_USER", "c##cdc_user");
        oraclePassword = getEnv("ORACLE_PASSWORD", "");
        oracleDbName = getEnv("ORACLE_DBNAME", "ORCLCDB");
        oraclePdbName = getEnv("ORACLE_PDB", "ORCLPDB1");

        // Debezium settings
        serverName = getEnv("DEBEZIUM_SERVER_NAME", "oracle-cdc-server");
        tableIncludeList = getEnv("ORACLE_TABLE_INCLUDE_LIST", "");
        snapshotMode = getEnv("DEBEZIUM_SNAPSHOT_MODE", "initial");
        maxBatchSize = getEnvInt("DEBEZIUM_MAX_BATCH_SIZE", 2048);
        maxQueueSize = getEnvInt("DEBEZIUM_MAX_QUEUE_SIZE", 8192);
        pollIntervalMs = getEnvInt("DEBEZIUM_POLL_INTERVAL_MS", 100);
        offsetStorageDir = getEnv("DEBEZIUM_OFFSET_DIR", "/app/offsets");

        // Solace settings
        solaceConfig.setHost(getEnv("SOLACE_HOST", "localhost"));
        solaceConfig.setPort(getEnvInt("SOLACE_PORT", 55555));
        solaceConfig.setVpn(getEnv("SOLACE_VPN", "default"));
        solaceConfig.setUsername(getEnv("SOLACE_USERNAME", "admin"));
        solaceConfig.setPassword(getEnv("SOLACE_PASSWORD", "admin"));
        solaceConfig.setQueueName(getEnv("SOLACE_QUEUE_NAME", "cdc/oracle/events"));

        // Server settings
        healthPort = getEnvInt("HEALTH_PORT", 8083);
    }

    private String getEnv(String key, String defaultValue) {
        String value = System.getenv(key);
        return value != null ? value : defaultValue;
    }

    private int getEnvInt(String key, int defaultValue) {
        String value = System.getenv(key);
        if (value != null) {
            try {
                return Integer.parseInt(value);
            } catch (NumberFormatException e) {
                logger.warn("Invalid integer for {}: {}", key, value);
            }
        }
        return defaultValue;
    }

    /**
     * Validate required configuration.
     */
    public void validate() {
        StringBuilder errors = new StringBuilder();

        if (oraclePassword == null || oraclePassword.isEmpty()) {
            errors.append("ORACLE_PASSWORD is required\n");
        }

        if (tableIncludeList == null || tableIncludeList.isEmpty()) {
            errors.append("ORACLE_TABLE_INCLUDE_LIST is required (e.g., SCHEMA.TABLE)\n");
        }

        if (solaceConfig.getPassword() == null || solaceConfig.getPassword().isEmpty()) {
            errors.append("SOLACE_PASSWORD is required\n");
        }

        if (errors.length() > 0) {
            throw new IllegalStateException("Configuration validation failed:\n" + errors);
        }

        logger.info("Configuration validated successfully");
    }

    /**
     * Build Debezium connector properties.
     */
    public Properties getDebeziumProperties() {
        Properties props = new Properties();

        // Engine properties
        props.setProperty("name", serverName);
        props.setProperty("connector.class", "io.debezium.connector.oracle.OracleConnector");

        // Offset storage
        props.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        props.setProperty("offset.storage.file.filename", offsetStorageDir + "/offsets.dat");
        props.setProperty("offset.flush.interval.ms", "10000");

        // Database history
        props.setProperty("database.history", "io.debezium.relational.history.FileDatabaseHistory");
        props.setProperty("database.history.file.filename", offsetStorageDir + "/dbhistory.dat");

        // Oracle connection
        props.setProperty("database.hostname", oracleHostname);
        props.setProperty("database.port", String.valueOf(oraclePort));
        props.setProperty("database.user", oracleUser);
        props.setProperty("database.password", oraclePassword);
        props.setProperty("database.dbname", oracleDbName);
        props.setProperty("database.pdb.name", oraclePdbName);
        props.setProperty("database.server.name", serverName);

        // Table filtering
        if (tableIncludeList != null && !tableIncludeList.isEmpty()) {
            props.setProperty("table.include.list", tableIncludeList);
        }

        // Snapshot
        props.setProperty("snapshot.mode", snapshotMode);

        // Performance tuning
        props.setProperty("max.batch.size", String.valueOf(maxBatchSize));
        props.setProperty("max.queue.size", String.valueOf(maxQueueSize));
        props.setProperty("poll.interval.ms", String.valueOf(pollIntervalMs));

        // Converters (JSON without schema for Solace)
        props.setProperty("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        props.setProperty("key.converter.schemas.enable", "false");
        props.setProperty("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        props.setProperty("value.converter.schemas.enable", "false");

        // Oracle specific
        props.setProperty("database.connection.adapter", "logminer");
        props.setProperty("log.mining.strategy", "online_catalog");
        props.setProperty("log.mining.continuous.mine", "true");

        return props;
    }

    // Getters
    public String getOracleHostname() { return oracleHostname; }
    public int getOraclePort() { return oraclePort; }
    public String getOracleUser() { return oracleUser; }
    public String getOraclePassword() { return oraclePassword; }
    public String getOracleDbName() { return oracleDbName; }
    public String getOraclePdbName() { return oraclePdbName; }
    public String getServerName() { return serverName; }
    public String getTableIncludeList() { return tableIncludeList; }
    public String getSnapshotMode() { return snapshotMode; }
    public int getMaxBatchSize() { return maxBatchSize; }
    public int getMaxQueueSize() { return maxQueueSize; }
    public int getPollIntervalMs() { return pollIntervalMs; }
    public String getOffsetStorageDir() { return offsetStorageDir; }
    public SolaceConfig getSolaceConfig() { return solaceConfig; }
    public int getHealthPort() { return healthPort; }
}
