package com.salesforce.multicloudj.sts.client;

import com.google.common.collect.ImmutableSet;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.observability.MultiCloudJLogger;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.driver.StsSpanNames;
import com.salesforce.multicloudj.sts.model.AssumeRoleWebIdentityRequest;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.CallerIdentity;
import com.salesforce.multicloudj.sts.model.GetAccessTokenRequest;
import com.salesforce.multicloudj.sts.model.GetCallerIdentityRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.util.ServiceLoader;
import java.util.function.Supplier;

/**
 * StsClient class in the Portable Client for interacting with Security Token Service (STS) in a
 * substrate agnostic way.
 */
public class StsClient {
  protected AbstractSts sts;
  private final MultiCloudJLogger multiCloudJLogger;

  /**
   * Constructor for StsClient with StsBuilder.
   *
   * @param sts The abstract used to back this client for implementation.
   */
  protected StsClient(AbstractSts sts) {
    this(sts, null);
  }

  /**
   * Constructor for StsClient with a tracing policy.
   *
   * @param sts The abstract used to back this client for implementation.
   * @param tracingPolicy The per-client tracing policy, or null to use the global default.
   */
  protected StsClient(AbstractSts sts, TracingPolicy tracingPolicy) {
    this.sts = sts;
    this.multiCloudJLogger =
        new MultiCloudJLogger(
            tracingPolicy, StsSpanNames.SDK_SERVICE, sts != null ? sts.getProviderId() : null);
  }

  /**
   * Creates a new StsBuilder for the specified provider.
   *
   * @param providerId The ID of the provider/substrate such as aws.
   * @return A new StsBuilder instance.
   */
  public static StsBuilder builder(String providerId) {
    return new StsBuilder(providerId);
  }

  /**
   * Returns an Iterable of all available AbstractSts implementations.
   *
   * @return An Iterable of AbstractSts instances.
   */
  private static Iterable<AbstractSts> all() {
    ServiceLoader<AbstractSts> services = ServiceLoader.load(AbstractSts.class);
    ImmutableSet.Builder<AbstractSts> builder = ImmutableSet.builder();
    for (AbstractSts service : services) {
      builder.add(service);
    }
    return builder.build();
  }

  /**
   * Finds the builder for the specified provider.
   *
   * @param providerId The ID of the provider.
   * @return The AbstractSts.Builder for the specified provider.
   * @throws IllegalArgumentException if no provider is found for the given ID.
   */
  private static AbstractSts.Builder<?, ?> findProviderBuilder(String providerId) {
    for (AbstractSts provider : all()) {
      if (provider.getProviderId().equals(providerId)) {
        return createBuilderInstance(provider);
      }
    }
    throw new IllegalArgumentException(
        "No cloud storage provider found for providerId: " + providerId);
  }

  /**
   * Creates a builder instance for the given provider.
   *
   * @param provider The AbstractSts provider.
   * @return The AbstractSts.Builder for the provider.
   * @throws RuntimeException if the builder creation fails.
   */
  private static AbstractSts.Builder<?, ?> createBuilderInstance(AbstractSts provider) {
    try {
      return (AbstractSts.Builder<?, ?>) provider.getClass().getMethod("builder").invoke(provider);
    } catch (Exception e) {
      throw new RuntimeException(
          "Failed to create builder for provider: " + provider.getClass().getName(), e);
    }
  }

  /**
   * Assumes a role and returns the temporary credentialsOverrider for that role.
   *
   * @param request The AssumedRoleRequest.
   * @return The StsCredentials for the assumed role.
   */
  public StsCredentials getAssumeRoleCredentials(AssumedRoleRequest request) {
    return trace(StsSpanNames.ASSUME_ROLE, () -> this.sts.assumeRole(request));
  }

  /**
   * Gets the caller identity for the default credentialsOverrider.
   *
   * @return The CallerIdentity.
   */
  public CallerIdentity getCallerIdentity() {
    return getCallerIdentity(GetCallerIdentityRequest.builder().build());
  }

  /**
   * Gets the caller identity for the default credentialsOverrider.
   *
   * @return The CallerIdentity.
   */
  public CallerIdentity getCallerIdentity(GetCallerIdentityRequest request) {
    return trace(StsSpanNames.GET_CALLER_IDENTITY, () -> this.sts.getCallerIdentity(request));
  }

  /**
   * Gets an access token for the default credentialsOverrider.
   *
   * @param request The GetAccessTokenRequest.
   * @return The StsCredentials containing the access token.
   */
  public StsCredentials getAccessToken(GetAccessTokenRequest request) {
    return trace(StsSpanNames.GET_ACCESS_TOKEN, () -> this.sts.getAccessToken(request));
  }

  /**
   * Assumes a role with web identity and returns the temporary credentials for that role.
   *
   * @param request The AssumeRoleWithWebIdentityRequest.
   * @return The StsCredentials for the assumed role with web identity.
   */
  public StsCredentials getAssumeRoleWithWebIdentityCredentials(
      AssumeRoleWebIdentityRequest request) {
    return trace(
        StsSpanNames.ASSUME_ROLE_WITH_WEB_IDENTITY,
        () -> this.sts.assumeRoleWithWebIdentity(request));
  }

  /**
   * Runs an operation inside its operation span. Provider exceptions are mapped inside the span so
   * the span records the exception the caller receives.
   */
  private <T> T trace(String operationName, Supplier<T> operation) {
    return multiCloudJLogger.traceOperation(
        operationName,
        null,
        null,
        ctx -> {
          try {
            return operation.get();
          } catch (Throwable t) {
            throw this.sts.mapException(t);
          }
        });
  }

  /** Builder class for StsClient. */
  public static class StsBuilder {
    protected String region;
    protected URI endpoint;
    protected AbstractSts sts;
    protected AbstractSts.Builder<?, ?> stsBuilder;

    /**
     * Constructor for StsBuilder.
     *
     * @param providerId The ID of the provider such as aws.
     */
    public StsBuilder(String providerId) {
      this.stsBuilder = findProviderBuilder(providerId);
    }

    /**
     * Sets the region for the STS client.
     *
     * @param region The region to set.
     * @return This StsBuilder instance.
     */
    public StsBuilder withRegion(String region) {
      this.region = region;
      this.stsBuilder.withRegion(region);
      return this;
    }

    /**
     * Sets the endpoint to override for the STS client.
     *
     * @param endpoint The endpoint to set.
     * @return This StsBuilder instance.
     */
    public StsBuilder withEndpoint(URI endpoint) {
      this.endpoint = endpoint;
      this.stsBuilder.withEndpoint(endpoint);
      return this;
    }

    /**
     * Sets the proxy endpoint to override for the STS client.
     *
     * @param proxyEndpoint The proxy endpoint to set.
     * @return This StsBuilder instance.
     */
    public StsBuilder withProxyEndpoint(URI proxyEndpoint) {
      this.stsBuilder.withProxyEndpoint(proxyEndpoint);
      return this;
    }

    /**
     * Sets whether to use system property values for proxy configuration.
     *
     * @param useSystemPropertyProxyValues Whether to use system property values for proxy
     *     configuration
     * @return This StsBuilder instance.
     */
    public StsBuilder withUseSystemPropertyProxyValues(Boolean useSystemPropertyProxyValues) {
      this.stsBuilder.withUseSystemPropertyProxyValues(useSystemPropertyProxyValues);
      return this;
    }

    /**
     * Sets whether to use environment variable values for proxy configuration.
     *
     * @param useEnvironmentVariableProxyValues Whether to use environment variable values for proxy
     *     configuration
     * @return This StsBuilder instance.
     */
    public StsBuilder withUseEnvironmentVariableProxyValues(
        Boolean useEnvironmentVariableProxyValues) {
      this.stsBuilder.withUseEnvironmentVariableProxyValues(useEnvironmentVariableProxyValues);
      return this;
    }

    /**
     * Sets the retry configuration applied to every request the STS client makes.
     *
     * @param retryConfig The retry configuration, or null to use the provider's defaults.
     * @return This StsBuilder instance.
     */
    public StsBuilder withRetryConfig(RetryConfig retryConfig) {
      this.stsBuilder.withRetryConfig(retryConfig);
      return this;
    }

    /**
     * Sets the per-client tracing policy. It controls the operation span around each public call
     * and the telemetry recorded for every network request the provider SDK sends. Resolution
     * order is per-client &gt; global default &gt; {@link TracingPolicy#DISABLED}.
     *
     * @param tracingPolicy The tracing policy, or null to use the global default.
     * @return This StsBuilder instance.
     */
    public StsBuilder withTracingPolicy(TracingPolicy tracingPolicy) {
      this.stsBuilder.withTracingPolicy(tracingPolicy);
      return this;
    }

    /**
     * Builds and returns an StsClient instance.
     *
     * @return A new StsClient instance.
     */
    public StsClient build() {
      this.sts = this.stsBuilder.build();
      return new StsClient(this.sts, this.stsBuilder.getTracingPolicy());
    }
  }
}
