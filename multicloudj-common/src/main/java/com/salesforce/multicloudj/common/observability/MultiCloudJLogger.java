package com.salesforce.multicloudj.common.observability;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

/**
 * Centralized observability utility for SDK service implementations.
 *
 * <p>Wraps service operations with OpenTelemetry span lifecycle, MDC management, and SLF4J
 * logging subject to the configured {@link TracingPolicy}. Constructed once per service client
 * (e.g. once per {@code AbstractBlobStore}). Provider implementations never interact with this
 * class directly; the abstract layer of each service does the wrapping.
 *
 * <p>Three policies are supported (see {@link TracingPolicy}). Under {@code DISABLED} or {@code
 * JOIN_ONLY}-with-no-parent, no span is created but {@code correlation_id}, {@code sdk_service}
 * and {@code sdk_provider} are still populated in MDC so application logs can be correlated.
 */
public class MultiCloudJLogger {

  private static final Logger log = LoggerFactory.getLogger(MultiCloudJLogger.class);
  private static final String TRACER_NAME = "com.salesforce.multicloudj";

  static final String MDC_TRACE_ID = "trace_id";
  static final String MDC_SPAN_ID = "span_id";
  static final String MDC_CORRELATION_ID = "correlation_id";
  static final String MDC_SDK_SERVICE = "sdk_service";
  static final String MDC_SDK_PROVIDER = "sdk_provider";
  static final String MDC_TENANT_ID = "tenant_id";
  static final String MDC_SERVICE_ID = "service_id";

  static final String ATTR_BUCKET = "bucket";
  static final String ATTR_CORRELATION_ID = "correlation_id";
  static final String ATTR_SDK_SERVICE = "sdk_service";
  static final String ATTR_SDK_PROVIDER = "sdk_provider";
  static final String ATTR_TENANT_ID = "tenant_id";
  static final String ATTR_SERVICE_ID = "service_id";

  private final TracingPolicy policy;
  private final String serviceName;
  private final String providerId;
  private final ClientMetrics metrics;
  private final String defaultServiceId;

  /**
   * Creates a logger for a service client.
   *
   * @param policy the per-client tracing policy; if {@code null}, the global default is used
   * @param serviceName the SDK service name (e.g. {@code "blob"})
   * @param providerId the provider identifier (e.g. {@code "aws"}, {@code "gcp"})
   */
  public MultiCloudJLogger(TracingPolicy policy, String serviceName, String providerId) {
    this(policy, serviceName, providerId, null);
  }

  /**
   * Creates a logger for a service client that also records the operation metric.
   *
   * <p>Every wrapped operation is recorded in {@code metrics} regardless of the tracing policy,
   * with the operation name stripped of its {@code serviceName.} prefix and the per-call {@link
   * OperationContext#getServiceId() service ID} as {@code service_id} when one is supplied.
   *
   * @param policy the per-client tracing policy; if {@code null}, the global default is used
   * @param serviceName the SDK service name (e.g. {@code "blob"})
   * @param providerId the provider identifier (e.g. {@code "aws"}, {@code "gcp"})
   * @param metrics the client's metrics; {@code null} records no metrics
   */
  public MultiCloudJLogger(
      TracingPolicy policy, String serviceName, String providerId, ClientMetrics metrics) {
    this(policy, serviceName, providerId, metrics, null);
  }

  /**
   * Creates a logger for a service client with a client-wide service ID.
   *
   * <p>For calls whose {@link OperationContext} carries no service ID, {@code defaultServiceId} is
   * reported as {@code service_id} in logs, spans and the operation metric, so every channel shows
   * the same caller. The operation itself still receives the caller's context unchanged, so
   * behavior that reads the per-call service ID, such as stamping it into blob metadata, only
   * applies when the caller set one on the call.
   *
   * @param policy the per-client tracing policy; if {@code null}, the global default is used
   * @param serviceName the SDK service name (e.g. {@code "blob"})
   * @param providerId the provider identifier (e.g. {@code "aws"}, {@code "gcp"})
   * @param metrics the client's metrics; {@code null} records no metrics
   * @param defaultServiceId the client's service ID, or {@code null} for none
   */
  public MultiCloudJLogger(
      TracingPolicy policy,
      String serviceName,
      String providerId,
      ClientMetrics metrics,
      String defaultServiceId) {
    this.policy = policy != null ? policy : MultiCloudJObservability.getDefaultTracingPolicy();
    this.serviceName = serviceName;
    this.providerId = providerId;
    this.metrics = metrics != null ? metrics : ClientMetrics.disabled();
    this.defaultServiceId = StringUtils.isNotBlank(defaultServiceId) ? defaultServiceId : null;
  }

  /**
   * Wraps a value-returning operation with the configured tracing/logging policy.
   *
   * <p>The supplied {@code operation} receives the resolved {@link OperationContext} (correlation
   * ID guaranteed non-null) so the result can echo it back to the caller via the response.
   *
   * @param operationName the span name, e.g. {@code blob.upload}
   * @param attributes optional span attributes such as {@code bucket}; may be {@code null}
   * @param operationContext the per-call observability context; may be {@code null}
   * @param operation the work to perform
   * @param <T> the result type
   * @return whatever {@code operation} returns
   */
  public <T> T traceOperation(
      String operationName,
      Map<String, String> attributes,
      OperationContext operationContext,
      Function<OperationContext, T> tracedOperation) {
    OperationContext callContext = resolveContext(operationContext);
    OperationContext effectiveContext = withDefaultServiceId(callContext);
    Function<OperationContext, T> operation =
        withOperationMetric(operationName, ignored -> tracedOperation.apply(callContext));
    String bucket = bucketFrom(attributes);

    // Policy decision matrix (see TracingPolicy):
    //   DISABLED         | (any)        -> no span, quiet MDC only
    //   JOIN_ONLY        | no parent    -> no span, quiet MDC only
    //   JOIN_ONLY        | has parent   -> child span, full MDC
    //   CHILD_AND_ROOT   | no parent    -> root span,  full MDC
    //   CHILD_AND_ROOT   | has parent   -> child span, full MDC
    if (policy == TracingPolicy.DISABLED) {
      return executeQuietly(effectiveContext, bucket, operationName, operation);
    }
    boolean hasParent = Span.current().getSpanContext().isValid();
    if (!hasParent && policy == TracingPolicy.JOIN_ONLY) {
      return executeQuietly(effectiveContext, bucket, operationName, operation);
    }

    Span span = startSpan(operationName, attributes, effectiveContext, hasParent);
    long startTime = System.nanoTime();
    Map<String, String> previousMdc =
        snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());

    try (Scope ignored = span.makeCurrent()) {
      setMdc(span, effectiveContext);
      try {
        log.debug("{} started [bucket={}]", operationName, bucket);
        T result = operation.apply(effectiveContext);
        long durationMs = (System.nanoTime() - startTime) / 1_000_000;
        log.debug("{} completed [bucket={}, duration={}ms]", operationName, bucket, durationMs);
        return result;
      } catch (RuntimeException e) {
        long durationMs = (System.nanoTime() - startTime) / 1_000_000;
        span.recordException(e);
        span.setStatus(StatusCode.ERROR, e.getMessage());
        log.error(
            "{} failed [bucket={}, duration={}ms, correlation_id={}, tenant_id={}, service_id={}]",
            operationName,
            bucket,
            durationMs,
            effectiveContext.getCorrelationId(),
            effectiveContext.getTenantId(),
            effectiveContext.getServiceId(),
            e);
        throw e;
      } finally {
        restoreMdc(previousMdc);
      }
    } finally {
      span.end();
    }
  }

  /**
   * Wraps a void operation. See {@link #traceOperation}.
   *
   * @param operationName the span name
   * @param attributes optional span attributes; may be {@code null}
   * @param operationContext the per-call observability context; may be {@code null}
   * @param operation the work to perform
   */
  public void traceVoidOperation(
      String operationName,
      Map<String, String> attributes,
      OperationContext operationContext,
      Consumer<OperationContext> operation) {
    traceOperation(
        operationName,
        attributes,
        operationContext,
        ctx -> {
          operation.accept(ctx);
          return null;
        });
  }

  /**
   * Wraps an asynchronous operation that returns a {@link CompletableFuture}.
   *
   * <p>The OpenTelemetry context and MDC are populated for the synchronous portion of {@code
   * operation} (i.e. while it is being invoked to obtain the future). The span is ended (and any
   * exception recorded) when the returned future completes.
   *
   * @param operationName the span name
   * @param attributes optional span attributes; may be {@code null}
   * @param operationContext the per-call observability context; may be {@code null}
   * @param operation supplier that produces the future; receives the resolved context
   * @param <T> the eventual result type
   * @return a future that completes when the underlying future completes
   */
  public <T> CompletableFuture<T> traceAsyncOperation(
      String operationName,
      Map<String, String> attributes,
      OperationContext operationContext,
      Function<OperationContext, CompletableFuture<T>> tracedOperation) {
    OperationContext callContext = resolveContext(operationContext);
    OperationContext effectiveContext = withDefaultServiceId(callContext);
    Function<OperationContext, CompletableFuture<T>> operation =
        withAsyncOperationMetric(operationName, ignored -> tracedOperation.apply(callContext));
    String bucket = bucketFrom(attributes);

    if (policy == TracingPolicy.DISABLED) {
      return executeAsyncQuietly(effectiveContext, bucket, operationName, operation);
    }
    boolean hasParent = Span.current().getSpanContext().isValid();
    if (!hasParent && policy == TracingPolicy.JOIN_ONLY) {
      return executeAsyncQuietly(effectiveContext, bucket, operationName, operation);
    }

    Span span = startSpan(operationName, attributes, effectiveContext, hasParent);
    long startTime = System.nanoTime();
    Map<String, String> previousMdc =
        snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());

    CompletableFuture<T> future;
    try (Scope ignored = span.makeCurrent()) {
      setMdc(span, effectiveContext);
      try {
        log.debug("{} started [bucket={}]", operationName, bucket);
        future = operation.apply(effectiveContext);
      } catch (RuntimeException e) {
        long durationMs = (System.nanoTime() - startTime) / 1_000_000;
        span.recordException(e);
        span.setStatus(StatusCode.ERROR, e.getMessage());
        log.error(
            "{} failed [bucket={}, duration={}ms, correlation_id={}, tenant_id={}, service_id={}]",
            operationName,
            bucket,
            durationMs,
            effectiveContext.getCorrelationId(),
            effectiveContext.getTenantId(),
            effectiveContext.getServiceId(),
            e);
        span.end();
        throw e;
      } finally {
        restoreMdc(previousMdc);
      }
    }

    if (future == null) {
      span.end();
      return null;
    }

    return future.whenComplete(
        (result, throwable) -> {
          long durationMs = (System.nanoTime() - startTime) / 1_000_000;
          // Snapshot the completing thread's MDC; whenComplete may run on a different
          // thread than the one that called traceAsyncOperation, so the snapshot taken
          // above is irrelevant here.
          Map<String, String> completionPreviousMdc =
              snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());
          try (Scope ignored = span.makeCurrent()) {
            setMdc(span, effectiveContext);
            try {
              if (throwable != null) {
                Throwable cause = unwrap(throwable);
                span.recordException(cause);
                span.setStatus(StatusCode.ERROR, cause.getMessage());
                log.error(
                    "{} failed [bucket={}, duration={}ms, correlation_id={},"
                        + " tenant_id={}, service_id={}]",
                    operationName,
                    bucket,
                    durationMs,
                    effectiveContext.getCorrelationId(),
                    effectiveContext.getTenantId(),
                    effectiveContext.getServiceId(),
                    cause);
              } else {
                log.debug(
                    "{} completed [bucket={}, duration={}ms]",
                    operationName, bucket, durationMs);
              }
            } finally {
              restoreMdc(completionPreviousMdc);
            }
          } finally {
            span.end();
          }
        });
  }

  private <T> Function<OperationContext, T> withOperationMetric(
      String operationName, Function<OperationContext, T> operation) {
    if (!metrics.isEnabled()) {
      return operation;
    }
    String metricOperation = metricOperationName(operationName);
    return ctx ->
        metrics.recordOperation(metricOperation, ctx.getServiceId(), () -> operation.apply(ctx));
  }

  private <T> Function<OperationContext, CompletableFuture<T>> withAsyncOperationMetric(
      String operationName, Function<OperationContext, CompletableFuture<T>> operation) {
    if (!metrics.isEnabled()) {
      return operation;
    }
    String metricOperation = metricOperationName(operationName);
    return ctx -> {
      ClientMetrics.OperationTimer timer =
          metrics.startOperation(metricOperation, ctx.getServiceId());
      CompletableFuture<T> future;
      try (Scope ignored = metrics.enterCall(metricOperation, ctx.getServiceId())) {
        future = operation.apply(ctx);
      } catch (RuntimeException | Error e) {
        timer.end(e);
        throw e;
      }
      if (future == null) {
        timer.end(null);
        return null;
      }
      return future.whenComplete(
          (result, throwable) -> timer.end(throwable == null ? null : unwrap(throwable)));
    };
  }

  private String metricOperationName(String operationName) {
    String prefix = serviceName + ".";
    return serviceName != null && operationName.startsWith(prefix)
        ? operationName.substring(prefix.length())
        : operationName;
  }

  private Span startSpan(
      String operationName,
      Map<String, String> attributes,
      OperationContext effectiveContext,
      boolean hasParent) {
    Tracer tracer = GlobalOpenTelemetry.getTracer(TRACER_NAME);
    SpanBuilder spanBuilder = tracer.spanBuilder(operationName);
    if (!hasParent) {
      spanBuilder.setNoParent();
    }
    if (attributes != null) {
      attributes.forEach(spanBuilder::setAttribute);
    }
    spanBuilder.setAttribute(
        effectiveContext.getEffectiveCorrelationIdAttributeKey(),
        effectiveContext.getCorrelationId());
    spanBuilder.setAttribute(ATTR_SDK_SERVICE, serviceName);
    spanBuilder.setAttribute(ATTR_SDK_PROVIDER, providerId);
    // Blank (null/empty/whitespace-only) tenant and service ids are treated as absent and not
    // attached, so downstream consumers never see a blank tenant_id/service_id attribute.
    if (StringUtils.isNotBlank(effectiveContext.getTenantId())) {
      spanBuilder.setAttribute(ATTR_TENANT_ID, effectiveContext.getTenantId());
    }
    if (StringUtils.isNotBlank(effectiveContext.getServiceId())) {
      spanBuilder.setAttribute(ATTR_SERVICE_ID, effectiveContext.getServiceId());
    }
    return spanBuilder.startSpan();
  }

  private <T> T executeQuietly(
      OperationContext effectiveContext,
      String bucket,
      String operationName,
      Function<OperationContext, T> operation) {
    long startTime = System.nanoTime();
    Map<String, String> previousMdc =
        snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());
    setQuietMdc(effectiveContext);
    try {
      log.debug("{} started [bucket={}]", operationName, bucket);
      T result = operation.apply(effectiveContext);
      long durationMs = (System.nanoTime() - startTime) / 1_000_000;
      log.debug("{} completed [bucket={}, duration={}ms]", operationName, bucket, durationMs);
      return result;
    } catch (RuntimeException e) {
      long durationMs = (System.nanoTime() - startTime) / 1_000_000;
      log.error(
          "{} failed [bucket={}, duration={}ms, correlation_id={}, tenant_id={}, service_id={}]",
          operationName,
          bucket,
          durationMs,
          effectiveContext.getCorrelationId(),
          effectiveContext.getTenantId(),
          effectiveContext.getServiceId(),
          e);
      throw e;
    } finally {
      restoreMdc(previousMdc);
    }
  }

  private <T> CompletableFuture<T> executeAsyncQuietly(
      OperationContext effectiveContext,
      String bucket,
      String operationName,
      Function<OperationContext, CompletableFuture<T>> operation) {
    long startTime = System.nanoTime();
    Map<String, String> previousMdc =
        snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());
    setQuietMdc(effectiveContext);
    CompletableFuture<T> future;
    try {
      log.debug("{} started [bucket={}]", operationName, bucket);
      future = operation.apply(effectiveContext);
    } catch (RuntimeException e) {
      long durationMs = (System.nanoTime() - startTime) / 1_000_000;
      log.error(
          "{} failed [bucket={}, duration={}ms, correlation_id={}, tenant_id={}, service_id={}]",
          operationName,
          bucket,
          durationMs,
          effectiveContext.getCorrelationId(),
          effectiveContext.getTenantId(),
          effectiveContext.getServiceId(),
          e);
      throw e;
    } finally {
      restoreMdc(previousMdc);
    }
    if (future == null) {
      return null;
    }
    return future.whenComplete(
        (result, throwable) -> {
          long durationMs = (System.nanoTime() - startTime) / 1_000_000;
          // Fresh snapshot for the completing thread; see traceAsyncOperation for rationale.
          Map<String, String> completionPreviousMdc =
              snapshotMdc(effectiveContext.getEffectiveCorrelationIdAttributeKey());
          setQuietMdc(effectiveContext);
          try {
            if (throwable != null) {
              Throwable cause = unwrap(throwable);
              log.error(
                  "{} failed [bucket={}, duration={}ms, correlation_id={},"
                      + " tenant_id={}, service_id={}]",
                  operationName,
                  bucket,
                  durationMs,
                  effectiveContext.getCorrelationId(),
                  effectiveContext.getTenantId(),
                  effectiveContext.getServiceId(),
                  cause);
            } else {
              log.debug(
                  "{} completed [bucket={}, duration={}ms]",
                  operationName, bucket, durationMs);
            }
          } finally {
            restoreMdc(completionPreviousMdc);
          }
        });
  }

  private OperationContext resolveContext(OperationContext context) {
    if (context == null) {
      return OperationContext.builder().correlationId("").build();
    }
    return context;
  }

  /**
   * Returns the context reported by logs, spans and the operation metric: the caller's context,
   * with the client's service ID when the call carries none.
   */
  private OperationContext withDefaultServiceId(OperationContext context) {
    if (defaultServiceId == null || StringUtils.isNotBlank(context.getServiceId())) {
      return context;
    }
    return context.toBuilder().serviceId(defaultServiceId).build();
  }

  private static String bucketFrom(Map<String, String> attributes) {
    return attributes != null ? attributes.get(ATTR_BUCKET) : null;
  }

  private static Throwable unwrap(Throwable t) {
    return (t instanceof CompletionException && t.getCause() != null) ? t.getCause() : t;
  }

  private void setMdc(Span span, OperationContext effectiveContext) {
    MDC.put(MDC_TRACE_ID, span.getSpanContext().getTraceId());
    MDC.put(MDC_SPAN_ID, span.getSpanContext().getSpanId());
    MDC.put(
        effectiveContext.getEffectiveCorrelationIdAttributeKey(),
        effectiveContext.getCorrelationId());
    MDC.put(MDC_SDK_SERVICE, serviceName);
    MDC.put(MDC_SDK_PROVIDER, providerId);
    if (StringUtils.isNotBlank(effectiveContext.getTenantId())) {
      MDC.put(MDC_TENANT_ID, effectiveContext.getTenantId());
    }
    if (StringUtils.isNotBlank(effectiveContext.getServiceId())) {
      MDC.put(MDC_SERVICE_ID, effectiveContext.getServiceId());
    }
  }

  private void setQuietMdc(OperationContext effectiveContext) {
    MDC.put(
        effectiveContext.getEffectiveCorrelationIdAttributeKey(),
        effectiveContext.getCorrelationId());
    MDC.put(MDC_SDK_SERVICE, serviceName);
    MDC.put(MDC_SDK_PROVIDER, providerId);
    if (StringUtils.isNotBlank(effectiveContext.getTenantId())) {
      MDC.put(MDC_TENANT_ID, effectiveContext.getTenantId());
    }
    if (StringUtils.isNotBlank(effectiveContext.getServiceId())) {
      MDC.put(MDC_SERVICE_ID, effectiveContext.getServiceId());
    }
  }

  /** MDC keys this class manages. Snapshot/restore touches only these. */
  private static final String[] SDK_MDC_KEYS = {
    MDC_TRACE_ID, MDC_SPAN_ID, MDC_CORRELATION_ID,
    MDC_SDK_SERVICE, MDC_SDK_PROVIDER, MDC_TENANT_ID, MDC_SERVICE_ID
  };

  /**
   * Captures the prior values of the SDK-managed MDC keys so they can be restored after the
   * traced operation returns. As a library wrapper we must not unconditionally remove these
   * keys: the caller may already have, e.g. {@code correlation_id} populated from an outer
   * request context, and clobbering it would leak across the SDK call boundary.
   *
   * <p>Snapshots the fixed SDK keys ({@code SDK_MDC_KEYS}) plus the caller's custom correlation
   * key. Validation guarantees the custom key can never equal a fixed SDK key, so a snapshot
   * entry can never alias another.
   *
   * <p>Only SDK-managed keys are touched; any other MDC entries (including ones the lambda
   * itself sets) pass through unchanged.
   *
   * @param correlationKey the effective correlation id key for this operation
   */
  private static Map<String, String> snapshotMdc(String correlationKey) {
    Map<String, String> snapshot = new HashMap<>();
    for (String key : SDK_MDC_KEYS) {
      snapshot.put(key, MDC.get(key));
    }
    // Snapshot the custom correlation key if it differs from MDC_CORRELATION_ID (which is
    // already in SDK_MDC_KEYS). Keeping MDC_CORRELATION_ID in the fixed set is harmless: when a
    // custom key is in use the SDK never writes correlation_id, so restoring it to its own
    // prior value is a no-op.
    snapshot.put(correlationKey, MDC.get(correlationKey));
    return snapshot;
  }

  /** Restores the SDK-managed MDC keys to their pre-call values. */
  private static void restoreMdc(Map<String, String> previousMdc) {
    for (Map.Entry<String, String> entry : previousMdc.entrySet()) {
      if (entry.getValue() == null) {
        MDC.remove(entry.getKey());
      } else {
        MDC.put(entry.getKey(), entry.getValue());
      }
    }
  }
}
