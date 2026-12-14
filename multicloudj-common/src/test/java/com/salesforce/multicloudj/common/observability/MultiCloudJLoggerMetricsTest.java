package com.salesforce.multicloudj.common.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.MDC;

class MultiCloudJLoggerMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static MultiCloudJLogger logger(boolean metricsEnabled) {
    ClientMetrics metrics =
        ClientMetrics.builder()
            .enabled(metricsEnabled)
            .sdkService("blob")
            .providerId("gcp")
            .serviceId("checkout")
            .openTelemetry(otel.getOpenTelemetry())
            .build();
    return new MultiCloudJLogger(TracingPolicy.DISABLED, "blob", "gcp", metrics);
  }

  @Test
  void operationIsRecordedEvenWhenTracingIsDisabled() {
    String result = logger(true).traceOperation("blob.upload", null, null, ctx -> "ok");

    assertEquals("ok", result);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("upload", attributes.get(ClientMetrics.OPERATION));
    assertEquals("success", attributes.get(ClientMetrics.OUTCOME));
    assertEquals("checkout", attributes.get(ClientMetrics.SERVICE_ID));
    assertTrue(otel.getSpans().isEmpty());
  }

  @Test
  void perCallServiceIdOverridesTheClientServiceId() {
    OperationContext context = OperationContext.builder().serviceId("billing").build();

    logger(true).traceOperation("blob.download", null, context, ctx -> "ok");

    assertEquals("billing", onlyPoint().getAttributes().get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void invalidPerCallServiceIdFallsBackToTheClientServiceId() {
    OperationContext context = OperationContext.builder().serviceId("not valid!").build();

    logger(true).traceOperation("blob.download", null, context, ctx -> "ok");

    assertEquals("checkout", onlyPoint().getAttributes().get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void failureIsRecordedWithItsCategory() {
    MultiCloudJLogger logger = logger(true);

    assertThrows(
        ResourceNotFoundException.class,
        () ->
            logger.traceOperation(
                "blob.download",
                null,
                null,
                ctx -> {
                  throw new ResourceNotFoundException("missing");
                }));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("failure", attributes.get(ClientMetrics.OUTCOME));
    assertEquals("not_found", attributes.get(ClientMetrics.ERROR_CATEGORY));
  }

  @Test
  void asyncOperationIsRecordedWhenTheFutureCompletes() {
    CompletableFuture<String> pending = new CompletableFuture<>();

    CompletableFuture<String> traced =
        logger(true).traceAsyncOperation("blob.upload", null, null, ctx -> pending);
    assertTrue(points().isEmpty());

    pending.completeExceptionally(new ResourceNotFoundException("missing"));

    assertThrows(CompletionException.class, traced::join);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("upload", attributes.get(ClientMetrics.OPERATION));
    assertEquals("not_found", attributes.get(ClientMetrics.ERROR_CATEGORY));
  }

  @Test
  void requestsIssuedByAnAsyncOperationCarryItsOperation() {
    ClientMetrics metrics =
        ClientMetrics.builder()
            .enabled(true)
            .sdkService("blob")
            .serviceId("checkout")
            .openTelemetry(otel.getOpenTelemetry())
            .build();
    MultiCloudJLogger logger =
        new MultiCloudJLogger(TracingPolicy.DISABLED, "blob", "gcp", metrics);

    logger
        .traceAsyncOperation(
            "blob.upload",
            null,
            null,
            ctx -> {
              metrics.recordRequest(
                  "storage.objects.insert",
                  java.time.Duration.ofMillis(5),
                  200,
                  RequestOutcome.SUCCESS);
              return CompletableFuture.completedFuture("ok");
            })
        .join();

    HistogramPointData request =
        otel.getMetrics().stream()
            .filter(m -> m.getName().equals(ClientMetrics.REQUEST_DURATION))
            .flatMap(m -> m.getHistogramData().getPoints().stream())
            .findFirst()
            .orElseThrow();
    assertEquals("upload", request.getAttributes().get(ClientMetrics.OPERATION));
  }

  @Test
  void asyncOperationThatFailsBeforeReturningAFutureIsRecordedAsAFailure() {
    MultiCloudJLogger logger = logger(true);
    ResourceNotFoundException failure = new ResourceNotFoundException("missing");

    RuntimeException thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                logger.traceAsyncOperation(
                    "blob.upload",
                    null,
                    null,
                    ctx -> {
                      throw failure;
                    }));

    assertSame(failure, thrown);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("failure", attributes.get(ClientMetrics.OUTCOME));
    assertEquals("not_found", attributes.get(ClientMetrics.ERROR_CATEGORY));
  }

  @Test
  void asyncOperationReturningNoFutureIsRecordedAsASuccess() {
    CompletableFuture<String> traced =
        logger(true).traceAsyncOperation("blob.upload", null, null, ctx -> null);

    assertNull(traced);
    assertEquals("success", onlyPoint().getAttributes().get(ClientMetrics.OUTCOME));
  }

  @Test
  void operationNameWithoutTheServicePrefixIsRecordedUnchanged() {
    logger(true).traceOperation("listBuckets", null, null, ctx -> "ok");

    assertEquals("listBuckets", onlyPoint().getAttributes().get(ClientMetrics.OPERATION));
  }

  @Test
  void clientServiceIdIsReportedEverywhereButNotPassedToTheOperation() {
    AtomicReference<String> mdcServiceId = new AtomicReference<>();
    AtomicReference<OperationContext> received = new AtomicReference<>();

    clientLogger("billing")
        .traceOperation(
            "blob.upload",
            null,
            null,
            ctx -> {
              mdcServiceId.set(MDC.get(MultiCloudJLogger.MDC_SERVICE_ID));
              received.set(ctx);
              return "ok";
            });

    assertEquals("billing", mdcServiceId.get());
    assertEquals("billing", onlySpanServiceId());
    assertEquals("billing", onlyPoint().getAttributes().get(ClientMetrics.SERVICE_ID));
    // The operation sees only what the caller set, so nothing is stamped into stored data.
    assertNull(received.get().getServiceId());
  }

  @Test
  void perCallServiceIdIsReportedEverywhereAndPassedToTheOperation() {
    AtomicReference<String> mdcServiceId = new AtomicReference<>();
    AtomicReference<OperationContext> received = new AtomicReference<>();
    OperationContext context = OperationContext.builder().serviceId("search").build();

    clientLogger("billing")
        .traceOperation(
            "blob.upload",
            null,
            context,
            ctx -> {
              mdcServiceId.set(MDC.get(MultiCloudJLogger.MDC_SERVICE_ID));
              received.set(ctx);
              return "ok";
            });

    assertEquals("search", mdcServiceId.get());
    assertEquals("search", onlySpanServiceId());
    assertEquals("search", onlyPoint().getAttributes().get(ClientMetrics.SERVICE_ID));
    assertEquals("search", received.get().getServiceId());
  }

  @Test
  void asyncOperationReportsTheClientServiceIdButDoesNotPassIt() {
    AtomicReference<OperationContext> received = new AtomicReference<>();

    clientLogger("billing")
        .traceAsyncOperation(
            "blob.upload",
            null,
            null,
            ctx -> {
              received.set(ctx);
              return CompletableFuture.completedFuture("ok");
            })
        .join();

    assertEquals("billing", onlySpanServiceId());
    assertEquals("billing", onlyPoint().getAttributes().get(ClientMetrics.SERVICE_ID));
    assertNull(received.get().getServiceId());
  }

  @Test
  void disabledMetricsRecordNothing() {
    logger(false).traceOperation("blob.upload", null, null, ctx -> "ok");

    assertTrue(points().isEmpty());
  }

  private static MultiCloudJLogger clientLogger(String serviceId) {
    ClientMetrics metrics =
        ClientMetrics.builder()
            .enabled(true)
            .sdkService("blob")
            .providerId("gcp")
            .serviceId(serviceId)
            .openTelemetry(otel.getOpenTelemetry())
            .build();
    return new MultiCloudJLogger(TracingPolicy.CHILD_AND_ROOT, "blob", "gcp", metrics, serviceId);
  }

  private static String onlySpanServiceId() {
    assertEquals(1, otel.getSpans().size());
    return otel.getSpans()
        .get(0)
        .getAttributes()
        .get(AttributeKey.stringKey(MultiCloudJLogger.ATTR_SERVICE_ID));
  }

  private static List<HistogramPointData> points() {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(ClientMetrics.OPERATION_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points = points();
    assertEquals(1, points.size());
    return points.get(0);
  }
}
