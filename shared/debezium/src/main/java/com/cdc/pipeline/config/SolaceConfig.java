package com.cdc.pipeline.config;

/**
 * Solace connection configuration.
 */
public class SolaceConfig {

    private String host;
    private int port;
    private String vpn;
    private String username;
    private String password;
    private String queueName;

    // Publisher settings
    private int publishTimeoutMs = 5000;
    private int reconnectRetries = 10;
    private int reconnectRetryWaitMs = 3000;

    public SolaceConfig() {
        // Default values
        this.host = "localhost";
        this.port = 55555;
        this.vpn = "default";
        this.username = "admin";
        this.password = "admin";
        this.queueName = "cdc/oracle/events";
    }

    /**
     * Get Solace connection URL.
     */
    public String getConnectionUrl() {
        return String.format("tcp://%s:%d", host, port);
    }

    // Getters and Setters
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }

    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }

    public String getVpn() { return vpn; }
    public void setVpn(String vpn) { this.vpn = vpn; }

    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }

    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }

    public String getQueueName() { return queueName; }
    public void setQueueName(String queueName) { this.queueName = queueName; }

    public int getPublishTimeoutMs() { return publishTimeoutMs; }
    public void setPublishTimeoutMs(int publishTimeoutMs) { this.publishTimeoutMs = publishTimeoutMs; }

    public int getReconnectRetries() { return reconnectRetries; }
    public void setReconnectRetries(int reconnectRetries) { this.reconnectRetries = reconnectRetries; }

    public int getReconnectRetryWaitMs() { return reconnectRetryWaitMs; }
    public void setReconnectRetryWaitMs(int reconnectRetryWaitMs) { this.reconnectRetryWaitMs = reconnectRetryWaitMs; }

    @Override
    public String toString() {
        return String.format("SolaceConfig{host='%s', port=%d, vpn='%s', username='%s', queue='%s'}",
                host, port, vpn, username, queueName);
    }
}
