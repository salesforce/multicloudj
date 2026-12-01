package com.salesforce.multicloudj.dbcredentials.client;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.observability.MultiCloudJLogger;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.util.Locale;
import java.util.Map;
import java.util.ServiceLoader;

/** Cloud-neutral client for database credentials and recovery from rejected credentials. */
public class DbCredentialsClient {
  private final AbstractDbCredentials credentials;
  private final MultiCloudJLogger multiCloudJLogger;

  protected DbCredentialsClient(AbstractDbCredentials credentials, TracingPolicy tracingPolicy) {
    this.credentials = java.util.Objects.requireNonNull(credentials);
    this.multiCloudJLogger =
        new MultiCloudJLogger(tracingPolicy, "dbcredentials", credentials.getProviderId());
  }

  public static Builder builder(String providerId) {
    return new Builder(providerId);
  }

  public DbCredentials getCredentials(GetDbCredentialsRequest request) {
    return multiCloudJLogger.traceOperation(
        "dbcredentials.getCredentials",
        Map.of(),
        request == null ? null : request.getOperationContext(),
        context -> {
          try {
            if (request == null) {
              throw new InvalidArgumentException("A credential request is required");
            }
            var target = ConnectionContext.forRequest(request, Map.of(), null);
            target.deadline().remainingNanos();
            var result = credentials.resolve(target, RefreshMode.CACHED);
            target.deadline().remainingNanos();
            return result.toBuilder().correlationId(context.getCorrelationId()).build();
          } catch (Throwable failure) {
            throw mapException(failure);
          }
        });
  }

  public DbCredentials refreshCredentials(GetDbCredentialsRequest request, DbCredentials rejected) {
    return multiCloudJLogger.traceOperation(
        "dbcredentials.refreshCredentials",
        Map.of(),
        request == null ? null : request.getOperationContext(),
        context -> {
          try {
            if (request == null || rejected == null) {
              throw new InvalidArgumentException("A request and rejected credentials are required");
            }
            var target = ConnectionContext.forRequest(request, Map.of(), rejected);
            target.deadline().remainingNanos();
            var result = credentials.resolve(target, RefreshMode.FORCE_REFRESH);
            target.deadline().remainingNanos();
            return result.toBuilder().correlationId(context.getCorrelationId()).build();
          } catch (Throwable failure) {
            throw mapException(failure);
          }
        });
  }

  private SubstrateSdkException mapException(Throwable failure) {
    if (failure instanceof com.salesforce.multicloudj.common.exceptions.DeadlineExceededException) {
      return new com.salesforce.multicloudj.common.exceptions.DeadlineExceededException(
          "Credential deadline exceeded");
    }
    if (failure instanceof InvalidArgumentException) {
      return new InvalidArgumentException("Invalid database authentication configuration");
    }
    if (failure
        instanceof com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException) {
      return new com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException(
          "Credential service capacity exceeded");
    }
    return credentials.mapException(failure);
  }

  public static class Builder {
    private final AbstractDbCredentials.Builder<?, ?> providerBuilder;

    protected Builder(String providerId) {
      if (providerId == null || providerId.isBlank()) {
        throw new InvalidArgumentException("A credentials provider is required");
      }
      String id = providerId.toLowerCase(Locale.ROOT);
      AbstractDbCredentials selected = null;
      for (var provider : ServiceLoader.load(AbstractDbCredentials.class)) {
        if (id.equals(provider.getProviderId())) {
          if (selected != null) {
            throw new InvalidArgumentException("Duplicate credentials provider");
          }
          selected = provider;
        }
      }
      if (selected == null) {
        throw new InvalidArgumentException("Configured credentials provider is not installed");
      }
      providerBuilder = selected.builder().providerId(id);
    }

    public Builder withRegion(String region) {
      providerBuilder.withRegion(region);
      return this;
    }

    public Builder withTracingPolicy(TracingPolicy tracingPolicy) {
      providerBuilder.withTracingPolicy(tracingPolicy);
      return this;
    }

    public DbCredentialsClient build() {
      return new DbCredentialsClient(providerBuilder.build(), providerBuilder.getTracingPolicy());
    }
  }
}
