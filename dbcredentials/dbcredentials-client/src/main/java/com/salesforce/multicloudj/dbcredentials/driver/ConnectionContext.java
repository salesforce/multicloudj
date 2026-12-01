package com.salesforce.multicloudj.dbcredentials.driver;

import java.util.List;
import java.util.Objects;
import java.util.Properties;

/** Immutable credential inputs supplied by a connection wrapper; never parses a JDBC URL. */
public final class ConnectionContext {
  public record Host(String hostname, int port) {
    public Host {
      Objects.requireNonNull(hostname);
      if (hostname.isBlank() || port < 1 || port > 65535) {
        throw new com.salesforce.multicloudj.common.exceptions.InvalidArgumentException(
            "Invalid authentication endpoint");
      }
    }
  }

  private final String engine;
  private final String database;
  private final List<Host> hosts;
  private final Properties properties;
  private final Deadline deadline;
  private final long cacheTtlMillis;
  private final int retryBackoffMillis;
  private final DbCredentials previous;

  public ConnectionContext(
      String engine,
      String database,
      List<Host> hosts,
      Properties properties,
      Deadline deadline,
      long cacheTtlMillis,
      int retryBackoffMillis) {
    this(engine, database, hosts, properties, deadline, cacheTtlMillis, retryBackoffMillis, null);
  }

  private ConnectionContext(
      String engine,
      String database,
      List<Host> hosts,
      Properties properties,
      Deadline deadline,
      long cacheTtlMillis,
      int retryBackoffMillis,
      DbCredentials previous) {
    this.engine = Objects.requireNonNull(engine);
    this.database = database;
    this.hosts = List.copyOf(hosts);
    this.properties = copy(properties);
    this.deadline = Objects.requireNonNull(deadline);
    if (cacheTtlMillis < 0
        || cacheTtlMillis > 300000
        || retryBackoffMillis < 0
        || retryBackoffMillis > 5000) {
      throw new com.salesforce.multicloudj.common.exceptions.InvalidArgumentException(
          "Invalid credential cache or retry settings");
    }
    this.cacheTtlMillis = cacheTtlMillis;
    this.retryBackoffMillis = retryBackoffMillis;
    this.previous = previous;
  }

  public static ConnectionContext forRequest(
      GetDbCredentialsRequest request,
      java.util.Map<String, String> clientOptions,
      DbCredentials previous) {
    Properties options = new Properties();
    clientOptions.forEach((key, value) -> options.setProperty("multicloudj.jdbc." + key, value));
    request
        .getAuthenticationOptions()
        .forEach(
            (key, value) ->
                options.setProperty(
                    key.startsWith("multicloudj.jdbc.") ? key : "multicloudj.jdbc." + key, value));
    if (request.getUsername() != null) {
      options.setProperty("user", request.getUsername());
    }
    List<Host> endpoints = request.getHosts();
    if (endpoints.isEmpty()) {
      if (request.getHost() == null || request.getHost().isBlank()) {
        throw new com.salesforce.multicloudj.common.exceptions.InvalidArgumentException(
            "A database host is required");
      }
      endpoints = List.of(new Host(request.getHost(), request.getPort()));
    }
    return new ConnectionContext(
            request.getDatabaseEngine(),
            request.getDatabase(),
            endpoints,
            options,
            request.getDeadline() == null ? Deadline.afterMillis(30000) : request.getDeadline(),
            request.getCacheTtlMillis(),
            request.getRetryBackoffMillis())
        .withPrevious(previous);
  }

  ConnectionContext withDefaultRegion(String region) {
    if (region == null || option("region") != null) {
      return this;
    }
    Properties effective = copy(properties);
    effective.setProperty("multicloudj.jdbc.region", region);
    return new ConnectionContext(
        engine, database, hosts, effective, deadline, cacheTtlMillis, retryBackoffMillis, previous);
  }

  public String databaseEngine() {
    return engine;
  }

  public String database() {
    return database;
  }

  public List<Host> hosts() {
    return hosts;
  }

  public String username() {
    return properties.getProperty("user");
  }

  public String password() {
    return properties.getProperty("password");
  }

  public Properties properties() {
    return copy(properties);
  }

  public String option(String key) {
    return properties.getProperty("multicloudj.jdbc." + key);
  }

  public Deadline deadline() {
    return deadline;
  }

  public long cacheTtlMillis() {
    return cacheTtlMillis;
  }

  public int retryBackoffMillis() {
    return retryBackoffMillis;
  }

  public DbCredentials previousCredentials() {
    return previous;
  }

  public ConnectionContext withPrevious(DbCredentials credentials) {
    return new ConnectionContext(
        engine,
        database,
        hosts,
        properties,
        deadline,
        cacheTtlMillis,
        retryBackoffMillis,
        credentials);
  }

  private static Properties copy(Properties input) {
    Properties result = new Properties();
    if (input != null) {
      result.putAll(input);
      for (String key : input.stringPropertyNames()) {
        result.setProperty(key, input.getProperty(key));
      }
    }
    return result;
  }

  @Override
  public String toString() {
    return "ConnectionContext[redacted]";
  }
}
