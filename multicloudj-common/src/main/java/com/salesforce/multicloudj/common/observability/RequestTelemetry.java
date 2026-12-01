package com.salesforce.multicloudj.common.observability;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Records telemetry for each network request a provider's native SDK sends.
 *
 * <p>Provider adapters (SDK interceptors, tracers, or HTTP transport wrappers) call {@link
 * #startAttempt} when a request goes on the wire and {@link Attempt#end} when it completes. Each
 * attempt produces a {@link SpanKind#CLIENT} span, parented to the caller's context so it nests
 * under the SDK operation span, and a {@value #METRIC_REQUEST_DURATION} histogram measurement.
 *
 * <p>Emission follows the client's {@link TracingPolicy}:
 *
 * <ul>
 *   <li>{@link TracingPolicy#DISABLED}: nothing is emitted. Adapters should not be installed at all
 *       (see {@link #isEnabled()}).
 *   <li>{@link TracingPolicy#JOIN_ONLY}: metrics are always recorded; a span is created only when
 *       the parent context carries a valid span.
 *   <li>{@link TracingPolicy#CHILD_AND_ROOT}: metrics are always recorded and a span is always
 *       created.
 * </ul>
 *
 * <p>Nothing is exported unless the application installs an OpenTelemetry SDK; with only the API on
 * the classpath every call is a no-op.
 */
public final class RequestTelemetry {

  static final String INSTRUMENTATION_SCOPE = "com.salesforce.multicloudj";
  static final String METRIC_REQUEST_DURATION = "multicloudj.client.request.duration";

  static final AttributeKey<String> SDK_SERVICE = AttributeKey.stringKey("sdk_service");
  static final AttributeKey<String> SDK_PROVIDER = AttributeKey.stringKey("sdk_provider");
  static final AttributeKey<String> OPERATION = AttributeKey.stringKey("sdk_request_operation");
  static final AttributeKey<Long> HTTP_STATUS_CODE =
      AttributeKey.longKey("http.response.status_code");
  static final AttributeKey<String> HTTP_METHOD = AttributeKey.stringKey("http.request.method");
  static final AttributeKey<String> SERVER_ADDRESS = AttributeKey.stringKey("server.address");
  static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("error.type");
  static final AttributeKey<Long> RESEND_COUNT = AttributeKey.longKey("http.request.resend_count");

  private static final Attempt NOOP_ATTEMPT = new NoopAttempt();

  private final TracingPolicy policy;
  private final String serviceName;
  private final String providerId;
  private final Tracer tracer;
  private final DoubleHistogram requestDuration;

  /**
   * Creates request telemetry backed by {@link GlobalOpenTelemetry}.
   *
   * @param policy the per-client tracing policy; if {@code null}, the global default is used
   * @param serviceName the SDK service name, e.g. {@code "sts"}
   * @param providerId the provider identifier, e.g. {@code "aws"}
   */
  public RequestTelemetry(TracingPolicy policy, String serviceName, String providerId) {
    this(policy, serviceName, providerId, GlobalOpenTelemetry.get());
  }

  /**
   * Creates request telemetry backed by the given OpenTelemetry instance.
   *
   * @param policy the per-client tracing policy; if {@code null}, the global default is used
   * @param serviceName the SDK service name, e.g. {@code "sts"}
   * @param providerId the provider identifier, e.g. {@code "aws"}
   * @param openTelemetry the OpenTelemetry instance to emit spans and metrics to
   */
  public RequestTelemetry(
      TracingPolicy policy, String serviceName, String providerId, OpenTelemetry openTelemetry) {
    this.policy = policy != null ? policy : MultiCloudJObservability.getDefaultTracingPolicy();
    this.serviceName = serviceName;
    this.providerId = providerId;
    this.tracer = openTelemetry.getTracer(INSTRUMENTATION_SCOPE);
    this.requestDuration =
        openTelemetry
            .getMeter(INSTRUMENTATION_SCOPE)
            .histogramBuilder(METRIC_REQUEST_DURATION)
            .setUnit("s")
            .setDescription("Duration of each network request sent by the provider SDK.")
            .build();
  }

  /**
   * Returns whether any telemetry is emitted. Adapters skip installing their hook when this is
   * {@code false}, so a disabled client keeps the native SDK's default request path unchanged.
   *
   * @return {@code false} when the resolved policy is {@link TracingPolicy#DISABLED}
   */
  public boolean isEnabled() {
    return policy != TracingPolicy.DISABLED;
  }

  /**
   * Starts recording one network request attempt.
   *
   * @param parent the context the request was issued from; its span becomes the parent span
   * @param operation the native operation name, e.g. {@code "Sts.AssumeRole"}
   * @param attemptNumber the 1-based attempt number, or {@code 0} when the SDK does not expose it
   * @param httpMethod the HTTP method, or {@code null} when not applicable
   * @param serverAddress the target host, or {@code null} when unknown
   * @return a handle that must be ended exactly once; further calls to {@code end} are ignored
   */
  public Attempt startAttempt(
      Context parent,
      String operation,
      int attemptNumber,
      String httpMethod,
      String serverAddress) {
    if (!isEnabled()) {
      return NOOP_ATTEMPT;
    }
    Context parentContext = parent != null ? parent : Context.current();
    Span span = null;
    boolean hasParent = Span.fromContext(parentContext).getSpanContext().isValid();
    if (policy == TracingPolicy.CHILD_AND_ROOT || hasParent) {
      span =
          tracer
              .spanBuilder(operation)
              .setParent(parentContext)
              .setSpanKind(SpanKind.CLIENT)
              .setAllAttributes(spanAttributes(operation, attemptNumber, httpMethod, serverAddress))
              .startSpan();
    }
    return new RecordingAttempt(operation, span, System.nanoTime());
  }

  private Attributes spanAttributes(
      String operation, int attemptNumber, String httpMethod, String serverAddress) {
    AttributesBuilder builder = baseAttributes(operation);
    if (attemptNumber > 0) {
      builder.put(RESEND_COUNT, (long) attemptNumber - 1);
    }
    if (httpMethod != null) {
      builder.put(HTTP_METHOD, httpMethod);
    }
    if (serverAddress != null) {
      builder.put(SERVER_ADDRESS, serverAddress);
    }
    return builder.build();
  }

  private AttributesBuilder baseAttributes(String operation) {
    AttributesBuilder builder = Attributes.builder().put(OPERATION, operation);
    if (serviceName != null) {
      builder.put(SDK_SERVICE, serviceName);
    }
    if (providerId != null) {
      builder.put(SDK_PROVIDER, providerId);
    }
    return builder;
  }

  /** One in-flight network request attempt. */
  public interface Attempt {
    /**
     * Ends the attempt. Only the first call has an effect.
     *
     * @param httpStatusCode the HTTP status code, or {@code null} when no response was received or
     *     the transport is not HTTP
     * @param errorType a low-cardinality error classification (for example the HTTP status code,
     *     an SDK error code, or an exception class name), or {@code null} on success
     */
    void end(Integer httpStatusCode, String errorType);
  }

  private static final class NoopAttempt implements Attempt {
    @Override
    public void end(Integer httpStatusCode, String errorType) {}
  }

  private final class RecordingAttempt implements Attempt {
    private final String operation;
    private final Span span;
    private final long startNanos;
    private final AtomicBoolean ended = new AtomicBoolean();

    private RecordingAttempt(String operation, Span span, long startNanos) {
      this.operation = operation;
      this.span = span;
      this.startNanos = startNanos;
    }

    @Override
    public void end(Integer httpStatusCode, String errorType) {
      if (!ended.compareAndSet(false, true)) {
        return;
      }
      double seconds = (System.nanoTime() - startNanos) / 1_000_000_000.0;
      AttributesBuilder metricAttributes = baseAttributes(operation);
      if (httpStatusCode != null) {
        metricAttributes.put(HTTP_STATUS_CODE, (long) httpStatusCode);
      }
      if (errorType != null) {
        metricAttributes.put(ERROR_TYPE, errorType);
      }
      requestDuration.record(seconds, metricAttributes.build());

      if (span != null) {
        if (httpStatusCode != null) {
          span.setAttribute(HTTP_STATUS_CODE, (long) httpStatusCode);
        }
        if (errorType != null) {
          span.setAttribute(ERROR_TYPE, errorType);
          span.setStatus(StatusCode.ERROR);
        }
        span.end();
      }
    }
  }
}
