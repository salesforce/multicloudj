package com.salesforce.multicloudj.dbcredentials.driver;

import com.salesforce.multicloudj.common.observability.OperationContext;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import lombok.Builder;
import lombok.Getter;

/** Database authentication target, independent of JDBC URLs and native drivers. */
@Getter
public final class GetDbCredentialsRequest {
  private final String host;
  private final int port;
  private final String username;
  private final String database;
  private final String databaseEngine;
  private final List<ConnectionContext.Host> hosts;
  private final Map<String, String> authenticationOptions;
  private final Deadline deadline;
  private final long cacheTtlMillis;
  private final int retryBackoffMillis;
  private final OperationContext operationContext;

  @Builder(toBuilder = true)
  private GetDbCredentialsRequest(
      String host,
      Integer port,
      String username,
      String database,
      String databaseEngine,
      List<ConnectionContext.Host> hosts,
      Map<String, String> authenticationOptions,
      Deadline deadline,
      Long cacheTtlMillis,
      Integer retryBackoffMillis,
      OperationContext operationContext) {
    this.host = host;
    this.databaseEngine = databaseEngine == null ? "postgresql" : databaseEngine;
    this.port = port == null ? defaultPort(this.databaseEngine) : port;
    this.username = username;
    this.database = database;
    this.hosts = hosts == null ? List.of() : List.copyOf(hosts);
    this.authenticationOptions =
        authenticationOptions == null ? Map.of() : Map.copyOf(authenticationOptions);
    this.deadline = deadline;
    this.cacheTtlMillis = cacheTtlMillis == null ? 30000 : cacheTtlMillis;
    this.retryBackoffMillis = retryBackoffMillis == null ? 100 : retryBackoffMillis;
    this.operationContext = operationContext;
  }

  // The port is part of signed IAM tokens, so an omitted port must match the engine's listener.
  // Unrecognized engines keep the PostgreSQL port.
  private static int defaultPort(String databaseEngine) {
    return switch (databaseEngine.toLowerCase(Locale.ROOT)) {
      case "mysql", "mariadb" -> 3306;
      default -> 5432;
    };
  }

  @Override
  public String toString() {
    return "GetDbCredentialsRequest[redacted]";
  }
}
