package com.salesforce.multicloudj.blob.driver;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.common.provider.SdkProvider;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.common.service.SdkService;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import io.opentelemetry.api.OpenTelemetry;
import java.net.URI;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import lombok.AccessLevel;
import lombok.Getter;

@Getter
public abstract class BlobStoreBuilder<T extends SdkService> implements SdkProvider.Builder<T> {

  private String providerId;
  private String bucket;
  private String region;
  private URI endpoint;
  private URI proxyEndpoint;
  private Integer maxConnections;
  private Duration socketTimeout;
  private Duration connectionAcquisitionTimeout;
  private Duration idleConnectionTimeout;
  private CredentialsOverrider credentialsOverrider;
  private ExecutorService executorService;
  private Properties properties = new Properties();
  private BlobStoreValidator validator = new BlobStoreValidator();
  private Long thresholdBytes;
  private Long partBufferSize;
  private Boolean parallelUploadsEnabled;
  private Boolean parallelDownloadsEnabled;
  private Double targetThroughputInGbps;
  private Long maxNativeMemoryLimitInBytes;
  private Long initialReadBufferSizeInBytes;
  private Integer maxConcurrency;
  private Integer transferManagerThreadPoolSize;
  private Integer transferDirectoryMaxConcurrency;
  private RetryConfig retryConfig;
  private Boolean useSystemPropertyProxyValues;
  private Boolean useEnvironmentVariableProxyValues;
  private String quotaProjectId;
  private TracingPolicy tracingPolicy;
  private Boolean metricsEnabled;
  private String serviceId;
  private OpenTelemetry openTelemetry;

  @Getter(AccessLevel.NONE)
  private ClientMetrics clientMetrics;

  private Boolean grpcEnabled;
  private Boolean singleRequestUploadEnabled;

  public BlobStoreBuilder<T> providerId(String providerId) {
    this.providerId = providerId;
    return this;
  }

  /**
   * Method to supply bucket
   *
   * @param bucket Bucket
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withBucket(String bucket) {
    this.bucket = bucket;
    return this;
  }

  /**
   * Method to supply region
   *
   * @param region Region
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withRegion(String region) {
    this.region = region;
    return this;
  }

  /**
   * Method to supply an endpoint override
   *
   * @param endpoint The endpoint to set.
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withEndpoint(URI endpoint) {
    validator.validateEndpoint(endpoint, false);
    this.endpoint = endpoint;
    return this;
  }

  /**
   * Method to supply a proxy endpoint override
   *
   * @param proxyEndpoint The proxy endpoint to set.
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withProxyEndpoint(URI proxyEndpoint) {
    validator.validateEndpoint(proxyEndpoint, true);
    this.proxyEndpoint = proxyEndpoint;
    return this;
  }

  /**
   * Method to supply a maximum connection count. Value must be a positive integer if specified.
   *
   * @param maxConnections The maximum number of connections allowed in the connection pool
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withMaxConnections(Integer maxConnections) {
    validator.validateMaxConnections(maxConnections);
    this.maxConnections = maxConnections;
    return this;
  }

  /**
   * Method to supply a socket timeout
   *
   * @param socketTimeout The amount of time to wait for data to be transferred over an established,
   *     open connection before the connection is timed out. A duration of 0 means infinity, and is
   *     not recommended.
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withSocketTimeout(Duration socketTimeout) {
    validator.validateSocketTimeout(socketTimeout);
    this.socketTimeout = socketTimeout;
    return this;
  }

  /**
   * Sets how long a request waits to acquire a pooled connection from an SDK-created HTTP
   * transport.
   *
   * <p>Omission preserves native transport defaults. Preconfigured clients and transports without
   * connection-acquisition controls are not affected.
   *
   * @param timeout A duration from 1 to {@link Integer#MAX_VALUE} milliseconds, inclusive.
   * @return An instance of self
   * @throws IllegalArgumentException if the timeout is null or outside the supported range
   */
  public BlobStoreBuilder<T> withConnectionAcquisitionTimeout(Duration timeout) {
    validator.validateConnectionAcquisitionTimeout(timeout);
    this.connectionAcquisitionTimeout = timeout;
    return this;
  }

  /**
   * Method to supply an idle connection timeout
   *
   * @param idleConnectionTimeout The maximum amount of time that a connection should be allowed to
   *     remain open while idle. Value must be a positive duration.
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withIdleConnectionTimeout(Duration idleConnectionTimeout) {
    validator.validateDuration(idleConnectionTimeout);
    this.idleConnectionTimeout = idleConnectionTimeout;
    return this;
  }

  /**
   * Method to supply credentialsOverrider
   *
   * @param credentialsOverrider CredentialsOverrider
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withCredentialsOverrider(CredentialsOverrider credentialsOverrider) {
    this.credentialsOverrider = credentialsOverrider;
    return this;
  }

  /**
   * Method to supply a custom ExecutorService for async operations.
   *
   * @param executorService The ExecutorService to use
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withExecutorService(ExecutorService executorService) {
    this.executorService = executorService;
    return this;
  }

  /**
   * Method to supply a custom validator
   *
   * @param validator the validator to use for input validation
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withValidator(BlobStoreValidator validator) {
    this.validator = validator;
    return this;
  }

  public BlobStoreBuilder<T> withProperties(Properties properties) {
    this.properties = properties;
    return this;
  }

  /**
   * Method to supply multipart threshold in bytes.
   *
   * <p>Provider support: AWS only. GCP does not expose a multipart threshold; parallel composite
   * uploads are controlled by {@link #withParallelUploadsEnabled(Boolean)} and the SDK decides
   * internally when to split.
   *
   * @param thresholdBytes The threshold in bytes above which multipart upload will be used
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withThresholdBytes(Long thresholdBytes) {
    this.thresholdBytes = thresholdBytes;
    return this;
  }

  /**
   * Method to supply multipart part buffer size in bytes
   *
   * @param partBufferSize The buffer size in bytes for each part in a multipart upload
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withPartBufferSize(Long partBufferSize) {
    this.partBufferSize = partBufferSize;
    return this;
  }

  /**
   * Method to enable/disable parallel uploads. Enabling this may incur additional
   * per-part request charges depending on the provider.
   *
   * @param parallelUploadsEnabled Whether to enable parallel uploads
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withParallelUploadsEnabled(Boolean parallelUploadsEnabled) {
    this.parallelUploadsEnabled = parallelUploadsEnabled;
    return this;
  }

  /**
   * Method to enable/disable parallel downloads
   *
   * @param parallelDownloadsEnabled Whether to enable parallel downloads
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withParallelDownloadsEnabled(Boolean parallelDownloadsEnabled) {
    this.parallelDownloadsEnabled = parallelDownloadsEnabled;
    return this;
  }

  /**
   * Method to set target throughput in Gbps.
   *
   * <p>Provider support: AWS only (S3 CRT client). GCP does not have an equivalent setting;
   * this value is ignored when using the GCP provider.
   *
   * @param targetThroughputInGbps The target throughput in Gbps
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withTargetThroughputInGbps(Double targetThroughputInGbps) {
    this.targetThroughputInGbps = targetThroughputInGbps;
    return this;
  }

  /**
   * Method to set maximum native memory limit in bytes.
   *
   * <p>Provider support: AWS only (S3 CRT client). GCP does not use native memory management;
   * this value is ignored when using the GCP provider.
   *
   * @param maxNativeMemoryLimitInBytes The maximum native memory limit in bytes
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withMaxNativeMemoryLimitInBytes(Long maxNativeMemoryLimitInBytes) {
    this.maxNativeMemoryLimitInBytes = maxNativeMemoryLimitInBytes;
    return this;
  }

  /**
   * Method to set initial read buffer size in bytes.
   *
   * <p>Provider support: AWS only (S3 CRT client). GCP does not expose an equivalent read buffer
   * configuration; this value is ignored when using the GCP provider.
   *
   * @param initialReadBufferSizeInBytes The initial read buffer size in bytes
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withInitialReadBufferSizeInBytes(Long initialReadBufferSizeInBytes) {
    this.initialReadBufferSizeInBytes = initialReadBufferSizeInBytes;
    return this;
  }

  /**
   * Method to set maximum concurrency.
   *
   * <p>Provider support: AWS only (S3 CRT client). GCP does not have a separate
   * concurrency setting — under HTTP/1.1, connection count equals concurrency,
   * so {@link #withMaxConnections(Integer)} implicitly controls max concurrency.
   * This value is ignored when using the GCP provider.
   *
   * @param maxConcurrency The maximum number of concurrent operations
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withMaxConcurrency(Integer maxConcurrency) {
    this.maxConcurrency = maxConcurrency;
    return this;
  }

  /**
   * Method to set transfer manager thread pool size
   *
   * @param transferManagerThreadPoolSize The number of threads in the transfer manager thread pool
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withTransferManagerThreadPoolSize(
      Integer transferManagerThreadPoolSize) {
    this.transferManagerThreadPoolSize = transferManagerThreadPoolSize;
    return this;
  }

  /**
   * Method to set maximum concurrency for directory transfers in S3 Transfer Manager.
   *
   * <p>Provider support: AWS only. GCP does not have a separate directory concurrency
   * setting — each GCP TransferManager worker handles one file at a time with no
   * intra-worker concurrency, so directory parallelism equals the worker pool size
   * configured via {@link #withTransferManagerThreadPoolSize(Integer)}.
   * This value is ignored when using the GCP provider.
   *
   * @param transferDirectoryMaxConcurrency The maximum number of concurrent file transfers during
   *     directory operations
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withTransferDirectoryMaxConcurrency(
      Integer transferDirectoryMaxConcurrency) {
    this.transferDirectoryMaxConcurrency = transferDirectoryMaxConcurrency;
    return this;
  }

  /**
   * Method to supply retry configuration
   *
   * @param retryConfig The retry configuration to use for retrying failed requests
   * @return An instance of self
   * @throws InvalidArgumentException if the configuration has invalid values for its mode
   */
  public BlobStoreBuilder<T> withRetryConfig(RetryConfig retryConfig) {
    if (retryConfig != null) {
      retryConfig.validate();
    }
    this.retryConfig = retryConfig;
    return this;
  }

  /**
   * Method to control whether system property values (e.g., http.proxyHost, http.proxyPort,
   * https.proxyHost, https.proxyPort) should be used for proxy configuration. When set to false,
   * these system properties will be ignored.
   *
   * @param useSystemPropertyProxyValues Whether to use system property values for proxy
   *     configuration
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withUseSystemPropertyProxyValues(
      Boolean useSystemPropertyProxyValues) {
    this.useSystemPropertyProxyValues = useSystemPropertyProxyValues;
    return this;
  }

  /**
   * Method to control whether environment variable values (e.g., HTTP_PROXY, HTTPS_PROXY, NO_PROXY)
   * should be used for proxy configuration. When set to false, these environment variables will be
   * ignored.
   *
   * @param useEnvironmentVariableProxyValues Whether to use environment variable values for proxy
   *     configuration
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withUseEnvironmentVariableProxyValues(
      Boolean useEnvironmentVariableProxyValues) {
    this.useEnvironmentVariableProxyValues = useEnvironmentVariableProxyValues;
    return this;
  }

  /**
   * Method to supply a quota project ID. For GCP, this is the project ID used for billing and quota
   * attribution. Other providers may ignore this setting.
   *
   * @param quotaProjectId The project ID to use for quota and billing
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withQuotaProjectId(String quotaProjectId) {
    this.quotaProjectId = quotaProjectId;
    return this;
  }

  /**
   * Method to supply the per-client tracing policy. Resolution order at runtime is per-client
   * &gt; global default &gt; {@link TracingPolicy#DISABLED}. Default behavior (when not set) is no
   * spans created and zero behavior change for existing callers; the correlation ID is still
   * populated in MDC for log correlation.
   *
   * @param tracingPolicy the tracing policy
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withTracingPolicy(TracingPolicy tracingPolicy) {
    this.tracingPolicy = tracingPolicy;
    return this;
  }

  /**
   * Enables or disables metrics for this client: one measurement per client operation and one
   * per network request the provider SDK sends. When not set, the global default applies (see
   * {@link com.salesforce.multicloudj.common.observability.MultiCloudJObservability}).
   *
   * @param metricsEnabled whether to record metrics, or null for the global default
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withMetricsEnabled(Boolean metricsEnabled) {
    this.metricsEnabled = metricsEnabled;
    return this;
  }

  /**
   * Sets the ID of the calling service, recorded as {@code service_id} on every metric. A
   * per-call {@link com.salesforce.multicloudj.common.observability.OperationContext} service ID
   * takes precedence for that call. When neither is set, metrics carry no {@code service_id}, and
   * the OpenTelemetry resource's {@code service.name} identifies the service.
   *
   * @param serviceId 1 to 50 characters of letters, digits, '.', '_' or '-'
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withServiceId(String serviceId) {
    this.serviceId = ClientMetrics.validateServiceId(serviceId);
    return this;
  }

  /**
   * Sets the OpenTelemetry instance metrics are recorded to. When not set, metrics go to the
   * globally registered instance once the application registers one; measurements taken
   * before then are dropped, and building the client does not register a global.
   *
   * @param openTelemetry the OpenTelemetry instance
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withOpenTelemetry(OpenTelemetry openTelemetry) {
    this.openTelemetry = openTelemetry;
    return this;
  }

  /**
   * Returns the metrics for the client this builder builds, creating them on first use. Provider
   * implementations call this while constructing their native clients so the request hooks they
   * install and the store share one instance.
   *
   * @return the client's metrics, disabled unless metrics were enabled
   */
  public ClientMetrics getOrCreateClientMetrics() {
    if (clientMetrics == null) {
      clientMetrics =
          ClientMetrics.builder()
              .enabled(metricsEnabled)
              .sdkService("blob")
              .providerId(providerId)
              .region(region)
              .serviceId(serviceId)
              .openTelemetry(openTelemetry)
              .build();
    }
    return clientMetrics;
  }

  /**
   * Method to request gRPC transport for the storage client. Providers whose underlying SDK
   * supports gRPC will use it instead of the default HTTP/JSON transport; providers without gRPC
   * support ignore this setting.
   *
   * <p>When left unset (the default), the HTTP/JSON transport is used, so existing callers see no
   * behavior change.
   *
   * <p>Transport-specific note: connection knobs that only apply to the HTTP transport
   * ({@link #withProxyEndpoint(URI)}, {@link #withMaxConnections(Integer)},
   * {@link #withSocketTimeout(Duration)}, {@link #withIdleConnectionTimeout(Duration)}) may not
   * apply to a gRPC storage client and can be ignored for it when gRPC is enabled.
   *
   * @param grpcEnabled whether to request gRPC transport for the storage client
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withGrpcEnabled(Boolean grpcEnabled) {
    this.grpcEnabled = grpcEnabled;
    return this;
  }

  /**
   * Method to request that small uploads be sent in a single request. Providers that open an
   * upload session before sending data will send small uploads in one request instead; providers
   * that already upload in a single request ignore this setting.
   *
   * <p>When left unset (the default), uploads behave as before, so existing callers see no
   * behavior change.
   *
   * <p>Retry note: a single-request upload may not be retried on transient failures unless the
   * upload is conditional (for example {@code createIfAbsent}), because the provider SDK treats an
   * unconditional single-request write as non-idempotent.
   *
   * @param singleRequestUploadEnabled whether to send small uploads in a single request
   * @return An instance of self
   */
  public BlobStoreBuilder<T> withSingleRequestUploadEnabled(Boolean singleRequestUploadEnabled) {
    this.singleRequestUploadEnabled = singleRequestUploadEnabled;
    return this;
  }
}
