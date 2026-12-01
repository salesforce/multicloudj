package com.salesforce.multicloudj.dbcredentials.driver;

import java.time.Instant;
import lombok.Builder;

/** A database account and secret, with optional expiry, generation and correlation metadata. */
@Builder(toBuilder = true)
public record DbCredentials(
    String username, String password, Instant expiresAt, String version, String correlationId) {
  public DbCredentials(String username, String password, Instant expiresAt, String version) {
    this(username, password, expiresAt, version, null);
  }

  public DbCredentials(String username, String password) {
    this(username, password, null, null, null);
  }

  public String getUsername() {
    return username;
  }

  public String getPassword() {
    return password;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public String getVersion() {
    return version;
  }

  public String getCorrelationId() {
    return correlationId;
  }

  @Override
  public String toString() {
    return "DbCredentials[redacted]";
  }
}
