package com.salesforce.multicloudj.common.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class RequestTelemetryTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private RequestTelemetry telemetry(TracingPolicy policy) {
    return new RequestTelemetry(policy, "sts", "aws", otel.getOpenTelemetry());
  }

  @Test
  void disabledEmitsNothing() {
    RequestTelemetry telemetry = telemetry(TracingPolicy.DISABLED);

    telemetry.startAttempt(Context.root(), "Sts.AssumeRole", 1, "POST", "sts.amazonaws.com")
        .end(200, null);

    assertFalse(telemetry.isEnabled());
    assertTrue(otel.getSpans().isEmpty());
    assertTrue(durationPoints().isEmpty());
  }

  @Test
  void childAndRootCreatesClientSpanWithRequestAttributes() {
    telemetry(TracingPolicy.CHILD_AND_ROOT)
        .startAttempt(Context.root(), "Sts.AssumeRole", 2, "POST", "sts.amazonaws.com")
        .end(200, null);

    SpanData span = onlySpan();
    assertEquals("Sts.AssumeRole", span.getName());
    assertEquals(SpanKind.CLIENT, span.getKind());
    assertFalse(span.getParentSpanContext().isValid());
    Attributes attributes = span.getAttributes();
    assertEquals("sts", attributes.get(RequestTelemetry.SDK_SERVICE));
    assertEquals("aws", attributes.get(RequestTelemetry.SDK_PROVIDER));
    assertEquals("Sts.AssumeRole", attributes.get(RequestTelemetry.OPERATION));
    assertEquals(1L, attributes.get(RequestTelemetry.RESEND_COUNT));
    assertEquals("POST", attributes.get(RequestTelemetry.HTTP_METHOD));
    assertEquals("sts.amazonaws.com", attributes.get(RequestTelemetry.SERVER_ADDRESS));
    assertEquals(200L, attributes.get(RequestTelemetry.HTTP_STATUS_CODE));
    assertEquals(StatusCode.UNSET, span.getStatus().getStatusCode());
  }

  @Test
  void spanIsChildOfTheParentContext() {
    Span parent =
        otel.getOpenTelemetry().getTracer("test").spanBuilder("sts.assumeRole").startSpan();
    Context parentContext = Context.root().with(parent);

    telemetry(TracingPolicy.JOIN_ONLY)
        .startAttempt(parentContext, "Sts.AssumeRole", 1, "POST", null)
        .end(200, null);
    parent.end();

    SpanData request =
        otel.getSpans().stream()
            .filter(s -> s.getName().equals("Sts.AssumeRole"))
            .findFirst()
            .get();
    assertEquals(parent.getSpanContext().getSpanId(), request.getParentSpanId());
    assertEquals(parent.getSpanContext().getTraceId(), request.getTraceId());
  }

  @Test
  void joinOnlyWithoutParentRecordsMetricButNoSpan() {
    telemetry(TracingPolicy.JOIN_ONLY)
        .startAttempt(Context.root(), "Sts.AssumeRole", 1, "POST", null)
        .end(200, null);

    assertTrue(otel.getSpans().isEmpty());
    assertEquals(1, durationPoints().size());
  }

  @Test
  void errorMarksSpanAndTagsMetric() {
    telemetry(TracingPolicy.CHILD_AND_ROOT)
        .startAttempt(Context.root(), "Sts.AssumeRole", 1, "POST", null)
        .end(503, "503");

    SpanData span = onlySpan();
    assertEquals(StatusCode.ERROR, span.getStatus().getStatusCode());
    assertEquals("503", span.getAttributes().get(RequestTelemetry.ERROR_TYPE));

    HistogramPointData point = durationPoints().get(0);
    assertEquals(503L, point.getAttributes().get(RequestTelemetry.HTTP_STATUS_CODE));
    assertEquals("503", point.getAttributes().get(RequestTelemetry.ERROR_TYPE));
  }

  @Test
  void metricOmitsHighCardinalityRequestAttributes() {
    telemetry(TracingPolicy.CHILD_AND_ROOT)
        .startAttempt(Context.root(), "Sts.AssumeRole", 3, "POST", "sts.amazonaws.com")
        .end(200, null);

    Attributes attributes = durationPoints().get(0).getAttributes();
    assertEquals("Sts.AssumeRole", attributes.get(RequestTelemetry.OPERATION));
    assertNull(attributes.get(RequestTelemetry.RESEND_COUNT));
    assertNull(attributes.get(RequestTelemetry.SERVER_ADDRESS));
    assertNull(attributes.get(RequestTelemetry.ERROR_TYPE));
  }

  @Test
  void unknownAttemptNumberOmitsResendCount() {
    telemetry(TracingPolicy.CHILD_AND_ROOT)
        .startAttempt(Context.root(), "Sts.AssumeRole", 0, null, null)
        .end(null, null);

    assertNull(onlySpan().getAttributes().get(RequestTelemetry.RESEND_COUNT));
  }

  @Test
  void endingTwiceRecordsOnce() {
    RequestTelemetry.Attempt attempt =
        telemetry(TracingPolicy.CHILD_AND_ROOT)
            .startAttempt(Context.root(), "Sts.AssumeRole", 1, "POST", null);

    attempt.end(200, null);
    attempt.end(500, "500");

    assertEquals(1, otel.getSpans().size());
    assertEquals(1, durationPoints().get(0).getCount());
    assertNull(onlySpan().getAttributes().get(RequestTelemetry.ERROR_TYPE));
  }

  private SpanData onlySpan() {
    List<SpanData> spans = otel.getSpans();
    assertEquals(1, spans.size());
    return spans.get(0);
  }

  private List<HistogramPointData> durationPoints() {
    Collection<MetricData> metrics = otel.getMetrics();
    return metrics.stream()
        .filter(m -> m.getName().equals(RequestTelemetry.METRIC_REQUEST_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }
}
