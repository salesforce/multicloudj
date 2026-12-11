package com.salesforce.multicloudj.sts.client;

import com.google.common.collect.ImmutableSet;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.driver.StsOperationNames;
import com.salesforce.multicloudj.sts.model.AssumeRoleWebIdentityRequest;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.CallerIdentity;
import com.salesforce.multicloudj.sts.model.GetAccessTokenRequest;
import com.salesforce.multicloudj.sts.model.GetCallerIdentityRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import io.opentelemetry.api.OpenTelemetry;
import java.net.URI;
import java.util.ServiceLoader;
import java.util.function.Supplier;

/**
 * StsClient class in the Portable Client for interacting with Security Token Service (STS) in a
 * substrate agnostic way.
 */
public class StsClient {
  protected AbstractSts sts;
  private final ClientMetrics metrics;

  /**
   * Constructor for StsClient with StsBuilder.
   *
   * @param sts The abstract used to back this client for implementation.
   */
  protected StsClient(AbstractSts sts) {
    this.sts = sts;
    ClientMetrics providerMetrics = sts != null ? sts.getClientMetrics() : null;
    this.metrics = providerMetrics != null ? providerMetrics : ClientMetrics.disabled();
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
    return record(StsOperationNames.ASSUME_ROLE, () -> this.sts.assumeRole(request));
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
    return record(StsOperationNames.GET_CALLER_IDENTITY, () -> this.sts.getCallerIdentity(request));
  }

  /**
   * Gets an access token for the default credentialsOverrider.
   *
   * @param request The GetAccessTokenRequest.
   * @return The StsCredentials containing the access token.
   */
  public StsCredentials getAccessToken(GetAccessTokenRequest request) {
    return record(StsOperationNames.GET_ACCESS_TOKEN, () -> this.sts.getAccessToken(request));
  }

  /**
   * Assumes a role with web identity and returns the temporary credentials for that role.
   *
   * @param request The AssumeRoleWithWebIdentityRequest.
   * @return The StsCredentials for the assumed role with web identity.
   */
  public StsCredentials getAssumeRoleWithWebIdentityCredentials(
      AssumeRoleWebIdentityRequest request) {
    return record(
        StsOperationNames.ASSUME_ROLE_WITH_WEB_IDENTITY,
        () -> this.sts.assumeRoleWithWebIdentity(request));
  }

  /**
   * Runs an operation and records it in the operation metric. Provider exceptions are mapped
   * before they are recorded, so the metric's error category matches the exception the caller
   * receives.
   */
  private <T> T record(String operationName, Supplier<T> operation) {
    return metrics.recordOperation(
        operationName,
        () -> {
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
     * Enables or disables metrics for this client: one measurement per client operation and one
     * per network request the provider SDK sends. When not set, the global default applies (see
     * {@link com.salesforce.multicloudj.common.observability.MultiCloudJObservability}).
     *
     * @param metricsEnabled Whether to record metrics, or null for the global default.
     * @return This StsBuilder instance.
     */
    public StsBuilder withMetricsEnabled(Boolean metricsEnabled) {
      this.stsBuilder.withMetricsEnabled(metricsEnabled);
      return this;
    }

    /**
     * Sets the ID of the calling service, recorded as {@code service_id} on every metric. When not
     * set, metrics carry no {@code service_id}, and the OpenTelemetry resource's {@code
     * service.name} identifies the service.
     *
     * @param serviceId 1 to 50 characters of letters, digits, '.', '_' or '-'.
     * @return This StsBuilder instance.
     */
    public StsBuilder withServiceId(String serviceId) {
      this.stsBuilder.withServiceId(serviceId);
      return this;
    }

    /**
     * Sets the OpenTelemetry instance metrics are recorded to. When not set, metrics go to the
     * globally registered instance once the application registers one; measurements taken
     * before then are dropped, and building the client does not register a global.
     *
     * @param openTelemetry The OpenTelemetry instance.
     * @return This StsBuilder instance.
     */
    public StsBuilder withOpenTelemetry(OpenTelemetry openTelemetry) {
      this.stsBuilder.withOpenTelemetry(openTelemetry);
      return this;
    }

    /**
     * Builds and returns an StsClient instance.
     *
     * @return A new StsClient instance.
     */
    public StsClient build() {
      this.sts = this.stsBuilder.build();
      return new StsClient(this.sts);
    }
  }
}
