package com.salesforce.multicloudj.blob.aws;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.head;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.salesforce.multicloudj.blob.client.BucketClient;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.net.URI;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Verifies the metrics an AWS-backed BucketClient records when built through its builder. */
class AwsBlobStoreMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String OPERATION_DURATION = "multicloudj.client.operation.duration";
  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");

  // Underscores make the name ineligible for virtual-hosted addressing, so the SDK sends
  // path-style requests to the WireMock host instead of resolving "<bucket>.localhost".
  private static final String BUCKET = "metrics_bucket";
  private static final String KEY = "object.txt";
  private static final String OBJECT_PATH = "/" + BUCKET + "/" + KEY;

  private WireMockServer server;

  @BeforeEach
  void setUp() {
    server = new WireMockServer(wireMockConfig().dynamicPort());
    server.start();
    System.setProperty("aws.accessKeyId", "akid");
    System.setProperty("aws.secretAccessKey", "secret");
  }

  @AfterEach
  void tearDown() {
    server.stop();
    System.clearProperty("aws.accessKeyId");
    System.clearProperty("aws.secretAccessKey");
  }

  @Test
  void successfulCallRecordsTheOperationAndItsRequest() {
    respondToHead(200);

    client(true, null).getMetadata(KEY, null);

    Attributes operation = onlyPoint(OPERATION_DURATION).getAttributes();
    assertEquals("getMetadata", operation.get(AttributeKey.stringKey("operation")));
    assertEquals("success", operation.get(OUTCOME));
    assertEquals("aws", operation.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("blob", operation.get(AttributeKey.stringKey("sdk_service")));

    Attributes request = onlyPoint(REQUEST_DURATION).getAttributes();
    assertEquals("S3.HeadObject", request.get(AttributeKey.stringKey("sdk_request_operation")));
    assertEquals("getMetadata", request.get(AttributeKey.stringKey("operation")));
    assertEquals("localhost", request.get(AttributeKey.stringKey("server.address")));
    assertEquals("success", request.get(OUTCOME));
    assertEquals(200L, request.get(AttributeKey.longKey("http.response.status_code")));
    assertEquals("checkout", request.get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void retriedAttemptsAreEachCountedAndTheRetryConfigStillApplies() {
    respondToHead(503);
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(2)
            .fixedDelayMillis(1L)
            .build();
    BucketClient client = client(true, retryConfig);

    assertThrows(SubstrateSdkException.class, () -> client.getMetadata(KEY, null));

    HistogramPointData requests = onlyPoint(REQUEST_DURATION);
    assertEquals("server_error", requests.getAttributes().get(OUTCOME));
    assertEquals(2, requests.getCount());
    assertEquals(2, server.getAllServeEvents().size());
    assertEquals("failure", onlyPoint(OPERATION_DURATION).getAttributes().get(OUTCOME));
  }

  @Test
  void disabledMetricsRecordNothing() {
    respondToHead(200);

    client(false, null).getMetadata(KEY, null);

    assertTrue(otel.getMetrics().isEmpty());
  }

  private void respondToHead(int status) {
    server.stubFor(
        head(urlPathEqualTo(OBJECT_PATH))
            .willReturn(
                aResponse()
                    .withStatus(status)
                    .withHeader("Content-Length", "5")
                    .withHeader("ETag", "\"etag\"")
                    .withHeader("Last-Modified", "Mon, 14 Dec 2026 10:00:00 GMT")));
  }

  private BucketClient client(boolean metricsEnabled, RetryConfig retryConfig) {
    BucketClient.BlobBuilder builder =
        BucketClient.builder("aws")
            .withBucket(BUCKET)
            .withRegion("us-east-1")
            .withEndpoint(URI.create(server.baseUrl()))
            .withMetricsEnabled(metricsEnabled)
            .withServiceId("checkout")
            .withOpenTelemetry(otel.getOpenTelemetry());
    if (retryConfig != null) {
      builder.withRetryConfig(retryConfig);
    }
    return builder.build();
  }

  private static List<HistogramPointData> points(String metricName) {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(metricName))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint(String metricName) {
    List<HistogramPointData> points = points(metricName);
    assertEquals(1, points.size());
    return points.get(0);
  }
}
