package com.salesforce.multicloudj.dbcredentials.driver;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.common.provider.Provider;

/** Provider contract for database credentials. Instances own refreshable identities and caches. */
public abstract class AbstractDbCredentials implements Provider {
  private final String region;

  protected AbstractDbCredentials(Builder<?, ?> builder) {
    this.region = builder.region;
  }

  protected abstract DbCredentials doResolve(ConnectionContext target, RefreshMode mode);

  public final DbCredentials resolve(ConnectionContext target, RefreshMode mode) {
    return doResolve(target.withDefaultRegion(region), mode);
  }

  @Override
  public abstract Builder<?, ?> builder();

  public abstract static class Builder<A extends AbstractDbCredentials, T extends Builder<A, T>>
      implements Provider.Builder {
    protected String providerId;
    protected String region;
    protected TracingPolicy tracingPolicy;

    @Override
    public T providerId(String providerId) {
      if (providerId == null || providerId.isBlank()) {
        throw new InvalidArgumentException("A credential provider is required");
      }
      this.providerId = providerId;
      return self();
    }

    public T withRegion(String region) {
      this.region = region;
      return self();
    }

    public T withTracingPolicy(TracingPolicy tracingPolicy) {
      this.tracingPolicy = tracingPolicy;
      return self();
    }

    public TracingPolicy getTracingPolicy() {
      return tracingPolicy;
    }

    public abstract T self();

    public abstract A build();
  }
}
