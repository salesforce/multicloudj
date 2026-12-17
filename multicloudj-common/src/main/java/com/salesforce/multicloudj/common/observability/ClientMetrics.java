package com.salesforce.multicloudj.common.observability;

import com.google.errorprone.annotations.MustBeClosed;
import com.salesforce.multicloudj.common.exceptions.BatchOperationException;
import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.TransactionFailedException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Records the metrics of one SDK client.
 *
 * <p>Two histograms, both in seconds:
 *
 * <ul>
 *   <li>{@value #OPERATION_DURATION}: one measurement per public client call, from the call until
 *       it returns or throws. Includes credential resolution, every retry and back-off, and calls
 *       that fail before any request is sent.
 *   <li>{@value #REQUEST_DURATION}: one measurement per request a provider adapter observes. Where
 *       the provider SDK exposes HTTP attempts, each attempt is a measurement, so retries count
 *       separately and the metric reflects the load a client puts on the cloud service. Where it
 *       exposes only whole calls, each call is one measurement and its duration includes any
 *       retries the SDK makes inside it.
 * </ul>
 *
 * <p>A measurement carries {@code service_id} only when the caller sets one, on the client builder
 * or per call through {@link OperationContext}. Without it, the OpenTelemetry resource attribute
 * {@code service.name}, which the application's OpenTelemetry SDK attaches to everything it
 * exports, identifies the calling service. The per-call value lets one client shared by several
 * logical callers in a process attribute each call to its caller.
 *
 * <p>Nothing is exported unless the application installs an OpenTelemetry SDK; with only the API
 * on the classpath every measurement is a no-op. A disabled instance records nothing and provider
 * adapters skip installing their hooks.
 */
public final class ClientMetrics {

  private static final Logger log = LoggerFactory.getLogger(ClientMetrics.class);

  static final String INSTRUMENTATION_SCOPE = "com.salesforce.multicloudj";
  static final String OPERATION_DURATION = "multicloudj.client.operation.duration";
  static final String REQUEST_DURATION = "multicloudj.client.request.duration";

  // Bucket boundaries OpenTelemetry recommends for client request durations in seconds; the SDK
  // default boundaries are sized for milliseconds and would put every call in the first bucket.
  static final List<Double> DURATION_BUCKETS =
      List.of(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0);

  static final AttributeKey<String> SERVICE_ID = AttributeKey.stringKey("service_id");
  static final AttributeKey<String> SDK_SERVICE = AttributeKey.stringKey("sdk_service");
  static final AttributeKey<String> SDK_PROVIDER = AttributeKey.stringKey("sdk_provider");
  static final AttributeKey<String> CLOUD_REGION = AttributeKey.stringKey("cloud.region");
  static final AttributeKey<String> OPERATION = AttributeKey.stringKey("operation");
  static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");
  static final AttributeKey<String> ERROR_CATEGORY = AttributeKey.stringKey("error_category");
  static final AttributeKey<String> REQUEST_OPERATION =
      AttributeKey.stringKey("sdk_request_operation");
  static final AttributeKey<Long> HTTP_STATUS_CODE =
      AttributeKey.longKey("http.response.status_code");
  static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("error.type");
  static final AttributeKey<String> HTTP_METHOD = AttributeKey.stringKey("http.request.method");
  static final AttributeKey<String> URL_TEMPLATE = AttributeKey.stringKey("url.template");
  static final AttributeKey<String> SERVER_ADDRESS = AttributeKey.stringKey("server.address");

  // The client call a request belongs to. Set for the duration of each operation on the calling
  // thread, so request measurements recorded there carry the operation and per-call service ID.
  private static final ContextKey<CurrentCall> CURRENT_CALL =
      ContextKey.named("multicloudj-client-call");

  // Allowed characters and length fit both a metric attribute value and a User-Agent token.
  private static final Pattern SERVICE_ID_PATTERN = Pattern.compile("^[A-Za-z0-9._-]{1,50}$");

  static final String UNKNOWN_ERROR_CATEGORY = "unknown";

  private static final Map<Class<? extends RuntimeException>, String> ERROR_CATEGORIES =
      errorCategories();

  private static final ClientMetrics DISABLED = new ClientMetrics();

  private final boolean enabled;
  private final String serviceId;
  private final Attributes clientAttributes;
  private volatile Instruments instruments;

  private ClientMetrics() {
    this.enabled = false;
    this.serviceId = null;
    this.clientAttributes = Attributes.empty();
  }

  private ClientMetrics(Builder builder) {
    this.enabled = true;
    this.serviceId = builder.serviceId;
    AttributesBuilder attributes = Attributes.builder();
    putIfPresent(attributes, SERVICE_ID, serviceId);
    putIfPresent(attributes, SDK_SERVICE, builder.sdkService);
    putIfPresent(attributes, SDK_PROVIDER, builder.providerId);
    putIfPresent(attributes, CLOUD_REGION, builder.region);
    this.clientAttributes = attributes.build();
    if (builder.openTelemetry != null) {
      this.instruments = new Instruments(builder.openTelemetry);
    }
  }

  /**
   * Returns the histograms to record to, or {@code null} while no OpenTelemetry instance is
   * available. Without an explicit instance this binds to {@link GlobalOpenTelemetry} on the first
   * measurement after the application registers one. {@code GlobalOpenTelemetry.get()} is not
   * called before then, because with nothing registered it installs a no-op global and the
   * application's own later {@code GlobalOpenTelemetry.set} would throw.
   */
  private Instruments instruments() {
    Instruments current = instruments;
    if (current != null || !GlobalOpenTelemetry.isSet()) {
      return current;
    }
    synchronized (this) {
      if (instruments == null) {
        instruments = new Instruments(GlobalOpenTelemetry.get());
      }
      return instruments;
    }
  }

  /**
   * Returns an instance that records nothing.
   *
   * @return the shared disabled instance
   */
  public static ClientMetrics disabled() {
    return DISABLED;
  }

  /**
   * Returns a new builder.
   *
   * @return a builder for a client's metrics
   */
  public static Builder builder() {
    return new Builder();
  }

  /**
   * Validates a caller-supplied service ID.
   *
   * @param serviceId the service ID, or {@code null}
   * @return the service ID unchanged
   * @throws InvalidArgumentException if it is not 1 to 50 characters of letters, digits, '.', '_'
   *     or '-'
   */
  public static String validateServiceId(String serviceId) {
    if (serviceId != null && !SERVICE_ID_PATTERN.matcher(serviceId).matches()) {
      throw new InvalidArgumentException(
          "serviceId must be 1 to 50 characters of letters, digits, '.', '_' or '-'. Found: "
              + serviceId);
    }
    return serviceId;
  }

  /**
   * Returns whether this instance records metrics.
   *
   * @return {@code false} for a disabled instance
   */
  public boolean isEnabled() {
    return enabled;
  }

  /**
   * Returns the service ID set on the client builder.
   *
   * @return the service ID, or {@code null} when none is set
   */
  public String getServiceId() {
    return serviceId;
  }

  /**
   * Runs a client operation and records its duration and outcome.
   *
   * <p>A runtime exception thrown by {@code call} is recorded as a failure, categorized by its
   * MultiCloudJ exception type, and rethrown unchanged.
   *
   * @param operation the client operation name, e.g. {@code "assumeRole"}
   * @param call the operation to run
   * @param <T> the result type
   * @return whatever {@code call} returns
   */
  public <T> T recordOperation(String operation, Supplier<T> call) {
    return recordOperation(operation, null, call);
  }

  /**
   * Runs a client operation and records its duration and outcome under a per-call service ID.
   *
   * @param operation the client operation name, e.g. {@code "upload"}
   * @param serviceIdOverride the caller's service ID for this call; when {@code null} or invalid,
   *     the client's service ID, if any, is recorded
   * @param call the operation to run
   * @param <T> the result type
   * @return whatever {@code call} returns
   */
  public <T> T recordOperation(String operation, String serviceIdOverride, Supplier<T> call) {
    if (!enabled) {
      return call.get();
    }
    OperationTimer timer = startOperation(operation, serviceIdOverride);
    try (Scope ignored = enterCall(operation, serviceIdOverride)) {
      T result = call.get();
      timer.end(null);
      return result;
    } catch (RuntimeException | Error e) {
      timer.end(e);
      throw e;
    }
  }

  /**
   * Makes an operation current on this thread, so request measurements recorded until the scope
   * closes carry its operation name and service ID. {@link #recordOperation} does this itself;
   * asynchronous operations call it around the synchronous part that issues their requests.
   *
   * @param operation the client operation name, e.g. {@code "upload"}
   * @param serviceIdOverride the caller's service ID for this call, or {@code null}
   * @return the scope to close when the synchronous part of the operation ends
   */
  @MustBeClosed
  public Scope enterCall(String operation, String serviceIdOverride) {
    if (!enabled) {
      return Scope.noop();
    }
    CurrentCall call = new CurrentCall(this, operation, effectiveServiceId(serviceIdOverride));
    return Context.current().with(CURRENT_CALL, call).makeCurrent();
  }

  /**
   * Starts timing a client operation, for operations that complete asynchronously.
   *
   * @param operation the client operation name, e.g. {@code "upload"}
   * @param serviceIdOverride the caller's service ID for this call; when {@code null} or invalid,
   *     the client's service ID, if any, is recorded
   * @return a timer that records the operation when ended; only its first {@code end} call counts
   */
  public OperationTimer startOperation(String operation, String serviceIdOverride) {
    if (!enabled) {
      return failure -> {};
    }
    long start = System.nanoTime();
    String callServiceId = effectiveServiceId(serviceIdOverride);
    AtomicBoolean ended = new AtomicBoolean();
    return failure -> {
      if (ended.compareAndSet(false, true)) {
        String category = null;
        if (failure != null) {
          category =
              failure instanceof RuntimeException
                  ? errorCategory(failure)
                  : UNKNOWN_ERROR_CATEGORY;
        }
        recordOperationEnd(operation, callServiceId, start, category);
      }
    };
  }

  /**
   * Records one request whose duration the provider SDK measured: an HTTP attempt, or a whole
   * provider SDK call when the SDK does not expose attempts.
   *
   * @param requestOperation the native API operation, e.g. {@code "STS.AssumeRole"}
   * @param duration how long the request took
   * @param httpStatusCode the HTTP status code, or {@code null} when no response was received or
   *     the SDK does not report it
   * @param outcome the request's classification
   */
  public void recordRequest(
      String requestOperation, Duration duration, Integer httpStatusCode, RequestOutcome outcome) {
    recordRequest(RequestInfo.of(requestOperation), duration, httpStatusCode, outcome, null);
  }

  /**
   * Records one request: an HTTP attempt, or a whole provider SDK call when the SDK does not
   * expose attempts.
   *
   * <p>When the request is recorded on the thread running one of this client's operations, it
   * also carries that operation's name as {@code operation} and its service ID.
   *
   * @param request what was requested
   * @param duration how long the request took
   * @param httpStatusCode the HTTP status code, or {@code null} when no response was received or
   *     the SDK does not report it
   * @param outcome the request's classification
   * @param errorType a low-cardinality error type such as an SDK error code or exception class
   *     name, or {@code null} to use the HTTP status code, or the outcome when there is none
   */
  public void recordRequest(
      RequestInfo request,
      Duration duration,
      Integer httpStatusCode,
      RequestOutcome outcome,
      String errorType) {
    if (!enabled) {
      return;
    }
    AttributesBuilder attributes =
        clientAttributes.toBuilder()
            .put(REQUEST_OPERATION, request.operation)
            .put(OUTCOME, outcome.label());
    CurrentCall call = Context.current().get(CURRENT_CALL);
    if (call != null && call.owner == this) {
      attributes.put(OPERATION, call.operation);
      putIfPresent(attributes, SERVICE_ID, call.serviceId);
    }
    if (httpStatusCode != null) {
      attributes.put(HTTP_STATUS_CODE, (long) httpStatusCode);
    }
    String resolvedErrorType = resolveErrorType(errorType, httpStatusCode, outcome);
    if (resolvedErrorType != null) {
      attributes.put(ERROR_TYPE, resolvedErrorType);
    }
    putIfPresent(attributes, HTTP_METHOD, request.httpMethod);
    putIfPresent(attributes, URL_TEMPLATE, request.urlTemplate);
    putIfPresent(attributes, SERVER_ADDRESS, request.serverAddress);
    Instruments target = instruments();
    if (target != null) {
      target.requestDuration.record(duration.toNanos() / 1_000_000_000.0, attributes.build());
    }
  }

  /**
   * Starts timing one network request, for adapters that measure the request themselves.
   *
   * @param requestOperation the native API operation, e.g. {@code "Sts.AssumeRole"}
   * @return a timer that records the request when ended; only its first {@code end} call counts
   */
  public RequestTimer startRequest(String requestOperation) {
    return startRequest(RequestInfo.of(requestOperation));
  }

  /**
   * Starts timing one network request, for adapters that measure the request themselves.
   *
   * @param request what is being requested
   * @return a timer that records the request when ended; only its first {@code end} call counts
   */
  public RequestTimer startRequest(RequestInfo request) {
    if (!enabled) {
      return (statusCode, outcome, errorType) -> {};
    }
    long start = System.nanoTime();
    AtomicBoolean ended = new AtomicBoolean();
    return (statusCode, outcome, errorType) -> {
      if (ended.compareAndSet(false, true)) {
        recordRequest(
            request, Duration.ofNanos(System.nanoTime() - start), statusCode, outcome, errorType);
      }
    };
  }

  // error.type follows the OpenTelemetry convention: the status code for HTTP errors, otherwise a
  // low-cardinality description of the failure; absent on success.
  private static String resolveErrorType(
      String errorType, Integer httpStatusCode, RequestOutcome outcome) {
    if (outcome == RequestOutcome.SUCCESS) {
      return null;
    }
    if (errorType != null) {
      return errorType;
    }
    if (httpStatusCode != null && httpStatusCode >= 400) {
      return String.valueOf(httpStatusCode);
    }
    return outcome.label();
  }

  private String effectiveServiceId(String serviceIdOverride) {
    if (serviceIdOverride == null || serviceIdOverride.isEmpty()) {
      return serviceId;
    }
    if (!SERVICE_ID_PATTERN.matcher(serviceIdOverride).matches()) {
      log.debug("Ignoring invalid per-call service_id '{}'", serviceIdOverride);
      return serviceId;
    }
    return serviceIdOverride;
  }

  private void recordOperationEnd(
      String operation, String callServiceId, long startNanos, String errorCategory) {
    AttributesBuilder attributes =
        clientAttributes.toBuilder()
            .put(OPERATION, operation)
            .put(OUTCOME, errorCategory == null ? "success" : "failure");
    putIfPresent(attributes, SERVICE_ID, callServiceId);
    if (errorCategory != null) {
      attributes.put(ERROR_CATEGORY, errorCategory);
    }
    Instruments target = instruments();
    if (target != null) {
      target.operationDuration.record(
          (System.nanoTime() - startNanos) / 1_000_000_000.0, attributes.build());
    }
  }

  static String errorCategory(Throwable failure) {
    for (Map.Entry<Class<? extends RuntimeException>, String> entry :
        ERROR_CATEGORIES.entrySet()) {
      if (entry.getKey().isInstance(failure)) {
        return entry.getValue();
      }
    }
    return UNKNOWN_ERROR_CATEGORY;
  }

  private static Map<Class<? extends RuntimeException>, String> errorCategories() {
    Map<Class<? extends RuntimeException>, String> categories = new LinkedHashMap<>();
    categories.put(ResourceExhaustedException.class, "resource_exhausted");
    categories.put(UnAuthorizedException.class, "unauthorized");
    categories.put(ResourceNotFoundException.class, "not_found");
    categories.put(InvalidArgumentException.class, "invalid_argument");
    categories.put(ResourceAlreadyExistsException.class, "already_exists");
    categories.put(ResourceConflictException.class, "conflict");
    categories.put(FailedPreconditionException.class, "failed_precondition");
    categories.put(DeadlineExceededException.class, "deadline_exceeded");
    categories.put(UnSupportedOperationException.class, "unsupported");
    categories.put(TransactionFailedException.class, "transaction_failed");
    categories.put(BatchOperationException.class, "partial_failure");
    return categories;
  }

  private static void putIfPresent(
      AttributesBuilder attributes, AttributeKey<String> key, String value) {
    if (value != null) {
      attributes.put(key, value);
    }
  }

  /** Times one client operation; see {@link #startOperation(String, String)}. */
  @FunctionalInterface
  public interface OperationTimer {
    /**
     * Records the operation. Only the first call has an effect.
     *
     * @param failure the exception the operation failed with, or {@code null} on success
     */
    void end(Throwable failure);
  }

  /** Times one network request; see {@link #startRequest(String)}. */
  @FunctionalInterface
  public interface RequestTimer {
    /**
     * Records the request. Only the first call has an effect.
     *
     * @param httpStatusCode the HTTP status code, or {@code null} when no response was received
     * @param outcome the request's classification
     */
    default void end(Integer httpStatusCode, RequestOutcome outcome) {
      end(httpStatusCode, outcome, null);
    }

    /**
     * Records the request with an explicit error type. Only the first call has an effect.
     *
     * @param httpStatusCode the HTTP status code, or {@code null} when no response was received
     * @param outcome the request's classification
     * @param errorType a low-cardinality error type, or {@code null} to derive it
     */
    void end(Integer httpStatusCode, RequestOutcome outcome, String errorType);
  }

  /** What a network request asked for: its operation and, when known, HTTP details. */
  public static final class RequestInfo {
    private final String operation;
    private final String httpMethod;
    private final String urlTemplate;
    private final String serverAddress;

    private RequestInfo(
        String operation, String httpMethod, String urlTemplate, String serverAddress) {
      this.operation = operation;
      this.httpMethod = httpMethod;
      this.urlTemplate = urlTemplate;
      this.serverAddress = serverAddress;
    }

    /**
     * Describes a request by its native API operation.
     *
     * @param operation the native API operation, e.g. {@code "STS.AssumeRole"}
     * @return the description
     */
    public static RequestInfo of(String operation) {
      return new RequestInfo(operation, null, null, null);
    }

    /**
     * Returns a copy with the HTTP method, recorded as {@code http.request.method}.
     *
     * @param httpMethod the HTTP method, e.g. {@code "GET"}
     * @return the updated description
     */
    public RequestInfo withHttpMethod(String httpMethod) {
      return new RequestInfo(operation, httpMethod, urlTemplate, serverAddress);
    }

    /**
     * Returns a copy with the URL template, recorded as {@code url.template}. The template must
     * replace identifiers such as bucket names and object keys with placeholders.
     *
     * @param urlTemplate the template, e.g. {@code "/storage/v1/b/{bucket}/o/{object}"}
     * @return the updated description
     */
    public RequestInfo withUrlTemplate(String urlTemplate) {
      return new RequestInfo(operation, httpMethod, urlTemplate, serverAddress);
    }

    /**
     * Returns a copy with the target host, recorded as {@code server.address}.
     *
     * @param serverAddress the host, e.g. {@code "storage.googleapis.com"}
     * @return the updated description
     */
    public RequestInfo withServerAddress(String serverAddress) {
      return new RequestInfo(operation, httpMethod, urlTemplate, serverAddress);
    }
  }

  private static final class Instruments {
    private final DoubleHistogram operationDuration;
    private final DoubleHistogram requestDuration;

    private Instruments(OpenTelemetry openTelemetry) {
      Meter meter = openTelemetry.getMeter(INSTRUMENTATION_SCOPE);
      this.operationDuration =
          meter
              .histogramBuilder(OPERATION_DURATION)
              .setUnit("s")
              .setDescription("Duration of each SDK client operation.")
              .setExplicitBucketBoundariesAdvice(DURATION_BUCKETS)
              .build();
      this.requestDuration =
          meter
              .histogramBuilder(REQUEST_DURATION)
              .setUnit("s")
              .setDescription("Duration of each network request sent by the provider SDK.")
              .setExplicitBucketBoundariesAdvice(DURATION_BUCKETS)
              .build();
    }
  }

  private static final class CurrentCall {
    private final ClientMetrics owner;
    private final String operation;
    private final String serviceId;

    private CurrentCall(ClientMetrics owner, String operation, String serviceId) {
      this.owner = owner;
      this.operation = operation;
      this.serviceId = serviceId;
    }
  }

  /** Builder for {@link ClientMetrics}. */
  public static final class Builder {
    private Boolean enabled;
    private String sdkService;
    private String providerId;
    private String region;
    private String serviceId;
    private OpenTelemetry openTelemetry;

    private Builder() {}

    /**
     * Enables or disables metrics for this client. When {@code null}, the global default applies
     * (see {@link MultiCloudJObservability#isMetricsEnabledByDefault()}).
     *
     * @param enabled whether to record metrics, or {@code null} for the global default
     * @return this builder
     */
    public Builder enabled(Boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * Sets the SDK service name, e.g. {@code "sts"}.
     *
     * @param sdkService the SDK service name
     * @return this builder
     */
    public Builder sdkService(String sdkService) {
      this.sdkService = sdkService;
      return this;
    }

    /**
     * Sets the provider identifier, e.g. {@code "aws"}.
     *
     * @param providerId the provider identifier
     * @return this builder
     */
    public Builder providerId(String providerId) {
      this.providerId = providerId;
      return this;
    }

    /**
     * Sets the cloud region the client sends requests to.
     *
     * @param region the region, or {@code null} when not configured
     * @return this builder
     */
    public Builder region(String region) {
      this.region = region;
      return this;
    }

    /**
     * Sets the caller's service ID.
     *
     * @param serviceId the service ID, or {@code null} to record none and let the OpenTelemetry
     *     resource's {@code service.name} identify the service
     * @return this builder
     * @throws InvalidArgumentException if the service ID is invalid
     */
    public Builder serviceId(String serviceId) {
      this.serviceId = validateServiceId(serviceId);
      return this;
    }

    /**
     * Sets the OpenTelemetry instance to record to.
     *
     * @param openTelemetry the instance, or {@code null} to use {@link GlobalOpenTelemetry} once
     *     the application registers one; measurements taken before then are dropped
     * @return this builder
     */
    public Builder openTelemetry(OpenTelemetry openTelemetry) {
      this.openTelemetry = openTelemetry;
      return this;
    }

    /**
     * Builds the metrics, or returns {@link #disabled()} when metrics are not enabled.
     *
     * @return the client's metrics
     */
    public ClientMetrics build() {
      boolean resolved =
          enabled != null ? enabled : MultiCloudJObservability.isMetricsEnabledByDefault();
      return resolved ? new ClientMetrics(this) : DISABLED;
    }
  }
}
