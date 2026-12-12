package com.salesforce.multicloudj.common.observability;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.time.Duration;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class ClientMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  @AfterEach
  void resetGlobalState() {
    MultiCloudJObservability.setDefaultMetricsEnabled(null);
    System.clearProperty(MultiCloudJObservability.METRICS_ENABLED_PROPERTY);
    System.clearProperty("otel.service.name");
  }

  private static ClientMetrics.Builder enabledBuilder() {
    return ClientMetrics.builder()
        .enabled(true)
        .sdkService("sts")
        .providerId("aws")
        .region("us-west-2")
        .serviceId("checkout")
        .openTelemetry(otel.getOpenTelemetry());
  }

  @Test
  void disabledRecordsNothingAndStillRunsTheOperation() {
    ClientMetrics metrics = enabledBuilder().enabled(false).build();

    String result = metrics.recordOperation("assumeRole", () -> "ok");
    metrics.recordRequest("STS.AssumeRole", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);
    metrics.startRequest("STS.AssumeRole").end(200, RequestOutcome.SUCCESS);

    assertEquals("ok", result);
    assertFalse(metrics.isEnabled());
    assertTrue(otel.getMetrics().isEmpty());
  }

  @Test
  void metricsAreDisabledWhenNothingEnablesThem() {
    assumeTrue(System.getenv(MultiCloudJObservability.METRICS_ENABLED_ENV) == null);

    assertSame(ClientMetrics.disabled(), ClientMetrics.builder().build());
  }

  @Test
  void globalDefaultAndSystemPropertyEnableMetrics() {
    System.setProperty(MultiCloudJObservability.METRICS_ENABLED_PROPERTY, "true");
    assertTrue(ClientMetrics.builder().build().isEnabled());

    MultiCloudJObservability.setDefaultMetricsEnabled(false);
    assertFalse(ClientMetrics.builder().build().isEnabled());

    MultiCloudJObservability.setDefaultMetricsEnabled(true);
    assertTrue(ClientMetrics.builder().build().isEnabled());
    assertFalse(ClientMetrics.builder().enabled(false).build().isEnabled());
  }

  @Test
  void successfulOperationIsRecordedWithClientAttributes() {
    enabledBuilder().build().recordOperation("assumeRole", () -> "ok");

    HistogramPointData point = onlyPoint(ClientMetrics.OPERATION_DURATION);
    Attributes attributes = point.getAttributes();
    assertEquals("checkout", attributes.get(ClientMetrics.SERVICE_ID));
    assertEquals("sts", attributes.get(ClientMetrics.SDK_SERVICE));
    assertEquals("aws", attributes.get(ClientMetrics.SDK_PROVIDER));
    assertEquals("us-west-2", attributes.get(ClientMetrics.CLOUD_REGION));
    assertEquals("assumeRole", attributes.get(ClientMetrics.OPERATION));
    assertEquals("success", attributes.get(ClientMetrics.OUTCOME));
    assertNull(attributes.get(ClientMetrics.ERROR_CATEGORY));
    assertEquals(1, point.getCount());
  }

  @Test
  void failedOperationIsCategorizedAndRethrown() {
    ResourceExhaustedException throttled = new ResourceExhaustedException("rate exceeded");
    ClientMetrics metrics = enabledBuilder().build();

    ResourceExhaustedException thrown =
        assertThrows(
            ResourceExhaustedException.class,
            () ->
                metrics.recordOperation(
                    "assumeRole",
                    () -> {
                      throw throttled;
                    }));

    assertSame(throttled, thrown);
    Attributes attributes = onlyPoint(ClientMetrics.OPERATION_DURATION).getAttributes();
    assertEquals("failure", attributes.get(ClientMetrics.OUTCOME));
    assertEquals("resource_exhausted", attributes.get(ClientMetrics.ERROR_CATEGORY));
  }

  @Test
  void uncategorizedFailureIsRecordedAsUnknown() {
    ClientMetrics metrics = enabledBuilder().build();

    assertThrows(
        IllegalStateException.class,
        () ->
            metrics.recordOperation(
                "assumeRole",
                () -> {
                  throw new IllegalStateException("boom");
                }));

    assertEquals(
        "unknown",
        onlyPoint(ClientMetrics.OPERATION_DURATION)
            .getAttributes()
            .get(ClientMetrics.ERROR_CATEGORY));
  }

  @Test
  void requestIsRecordedWithOutcomeStatusAndDurationInSeconds() {
    enabledBuilder()
        .build()
        .recordRequest("STS.AssumeRole", Duration.ofMillis(250), 400, RequestOutcome.THROTTLED);

    HistogramPointData point = onlyPoint(ClientMetrics.REQUEST_DURATION);
    Attributes attributes = point.getAttributes();
    assertEquals("STS.AssumeRole", attributes.get(ClientMetrics.REQUEST_OPERATION));
    assertEquals("throttled", attributes.get(ClientMetrics.OUTCOME));
    assertEquals(400L, attributes.get(ClientMetrics.HTTP_STATUS_CODE));
    assertEquals("checkout", attributes.get(ClientMetrics.SERVICE_ID));
    assertEquals(0.25, point.getSum(), 1e-9);
  }

  @Test
  void requestWithoutResponseOmitsStatusCode() {
    enabledBuilder()
        .build()
        .recordRequest("STS.AssumeRole", Duration.ofMillis(5), null, RequestOutcome.TIMEOUT);

    Attributes attributes = onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes();
    assertNull(attributes.get(ClientMetrics.HTTP_STATUS_CODE));
    assertEquals("timeout", attributes.get(ClientMetrics.OUTCOME));
  }

  @Test
  void requestTimerRecordsOnlyOnce() {
    ClientMetrics.RequestTimer timer = enabledBuilder().build().startRequest("Sts.AssumeRole");

    timer.end(200, RequestOutcome.SUCCESS);
    timer.end(500, RequestOutcome.SERVER_ERROR);

    HistogramPointData point = onlyPoint(ClientMetrics.REQUEST_DURATION);
    assertEquals(1, point.getCount());
    assertEquals("success", point.getAttributes().get(ClientMetrics.OUTCOME));
  }

  @Test
  void durationsUseBucketsSizedForSeconds() {
    enabledBuilder()
        .build()
        .recordRequest("STS.AssumeRole", Duration.ofMillis(100), 200, RequestOutcome.SUCCESS);

    HistogramPointData point = onlyPoint(ClientMetrics.REQUEST_DURATION);
    assertEquals(ClientMetrics.DURATION_BUCKETS, point.getBoundaries());
    // 0.1 s falls in the (0.075, 0.1] bucket, the sixth one.
    assertEquals(1L, point.getCounts().get(5));
  }

  @Test
  void serviceIdIsOmittedWhenTheCallerSetsNone() {
    // The OpenTelemetry service name is a resource attribute; it is not copied into service_id.
    System.setProperty("otel.service.name", "billing-api");
    ClientMetrics metrics = enabledBuilder().serviceId(null).build();

    metrics.recordOperation(
        "upload",
        () -> {
          metrics.recordRequest(
              "storage.objects.insert", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);
          return null;
        });

    assertNull(metrics.getServiceId());
    assertFalse(
        onlyPoint(ClientMetrics.OPERATION_DURATION)
            .getAttributes()
            .asMap()
            .containsKey(ClientMetrics.SERVICE_ID));
    assertFalse(
        onlyPoint(ClientMetrics.REQUEST_DURATION)
            .getAttributes()
            .asMap()
            .containsKey(ClientMetrics.SERVICE_ID));
  }

  @Test
  void perCallServiceIdIsRecordedWhenTheClientSetsNone() {
    ClientMetrics metrics = enabledBuilder().serviceId(null).build();

    metrics.recordOperation(
        "upload",
        "billing",
        () -> {
          metrics.recordRequest(
              "storage.objects.insert", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);
          return null;
        });

    assertEquals(
        "billing",
        onlyPoint(ClientMetrics.OPERATION_DURATION).getAttributes().get(ClientMetrics.SERVICE_ID));
    assertEquals(
        "billing",
        onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes().get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void invalidServiceIdIsRejected() {
    assertThrows(InvalidArgumentException.class, () -> ClientMetrics.validateServiceId("a b"));
    assertThrows(
        InvalidArgumentException.class, () -> ClientMetrics.validateServiceId("x".repeat(51)));
    assertThrows(InvalidArgumentException.class, () -> ClientMetrics.validateServiceId(""));
    assertEquals("svc-1.v2_x", ClientMetrics.validateServiceId("svc-1.v2_x"));
  }

  @Test
  void httpStatusCodesAreClassified() {
    assertEquals(RequestOutcome.SUCCESS, RequestOutcome.fromHttpStatus(200));
    assertEquals(RequestOutcome.SUCCESS, RequestOutcome.fromHttpStatus(304));
    assertEquals(RequestOutcome.THROTTLED, RequestOutcome.fromHttpStatus(429));
    assertEquals(RequestOutcome.CLIENT_ERROR, RequestOutcome.fromHttpStatus(403));
    assertEquals(RequestOutcome.SERVER_ERROR, RequestOutcome.fromHttpStatus(503));
  }

  @Test
  void requestInsideAnOperationCarriesTheOperationAndPerCallServiceId() {
    ClientMetrics metrics = enabledBuilder().build();

    metrics.recordOperation(
        "download",
        "billing",
        () -> {
          metrics.recordRequest(
              "storage.objects.get", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);
          return null;
        });

    Attributes request = onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes();
    assertEquals("download", request.get(ClientMetrics.OPERATION));
    assertEquals("billing", request.get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void requestOutsideAnOperationHasNoOperationAndTheClientServiceId() {
    enabledBuilder()
        .build()
        .recordRequest("storage.objects.get", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);

    Attributes request = onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes();
    assertNull(request.get(ClientMetrics.OPERATION));
    assertEquals("checkout", request.get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void requestOfAnotherClientDuringAnOperationIsNotAttributedToIt() {
    ClientMetrics blob = enabledBuilder().build();
    ClientMetrics sts = enabledBuilder().sdkService("sts").serviceId("token-service").build();

    blob.recordOperation(
        "upload",
        null,
        () -> {
          sts.recordRequest("STS.AssumeRole", Duration.ofMillis(5), 200, RequestOutcome.SUCCESS);
          return null;
        });

    Attributes request = onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes();
    assertNull(request.get(ClientMetrics.OPERATION));
    assertEquals("token-service", request.get(ClientMetrics.SERVICE_ID));
  }

  @Test
  void errorTypeFollowsTheOpenTelemetryConvention() {
    ClientMetrics metrics = enabledBuilder().build();
    ClientMetrics.RequestInfo info = ClientMetrics.RequestInfo.of("op");

    metrics.recordRequest(info, Duration.ofMillis(1), 200, RequestOutcome.SUCCESS, null);
    metrics.recordRequest(info, Duration.ofMillis(1), 503, RequestOutcome.SERVER_ERROR, null);
    metrics.recordRequest(info, Duration.ofMillis(1), null, RequestOutcome.TIMEOUT, null);
    metrics.recordRequest(
        info, Duration.ofMillis(1), 400, RequestOutcome.THROTTLED, "Throttling.User");

    List<String> errorTypes =
        points(ClientMetrics.REQUEST_DURATION).stream()
            .map(p -> p.getAttributes().get(ClientMetrics.ERROR_TYPE))
            .collect(Collectors.toList());
    assertTrue(errorTypes.contains(null));
    assertTrue(errorTypes.contains("503"));
    assertTrue(errorTypes.contains("timeout"));
    assertTrue(errorTypes.contains("Throttling.User"));
  }

  @Test
  void requestInfoDetailsAreRecorded() {
    enabledBuilder()
        .build()
        .recordRequest(
            ClientMetrics.RequestInfo.of("storage.objects.get")
                .withHttpMethod("GET")
                .withUrlTemplate("/storage/v1/b/{bucket}/o/{object}")
                .withServerAddress("storage.googleapis.com"),
            Duration.ofMillis(5),
            200,
            RequestOutcome.SUCCESS,
            null);

    Attributes request = onlyPoint(ClientMetrics.REQUEST_DURATION).getAttributes();
    assertEquals("GET", request.get(ClientMetrics.HTTP_METHOD));
    assertEquals("/storage/v1/b/{bucket}/o/{object}", request.get(ClientMetrics.URL_TEMPLATE));
    assertEquals("storage.googleapis.com", request.get(ClientMetrics.SERVER_ADDRESS));
  }

  private static List<HistogramPointData> points(String metricName) {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(metricName))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint(String metricName) {
    List<HistogramPointData> points =
        otel.getMetrics().stream()
            .filter(m -> m.getName().equals(metricName))
            .flatMap(m -> m.getHistogramData().getPoints().stream())
            .collect(Collectors.toList());
    assertEquals(1, points.size());
    return points.get(0);
  }
}
