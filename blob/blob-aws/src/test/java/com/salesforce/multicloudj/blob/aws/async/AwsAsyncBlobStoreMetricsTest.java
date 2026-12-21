package com.salesforce.multicloudj.blob.aws.async;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.head;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.salesforce.multicloudj.blob.async.driver.AsyncBlobStore;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.net.URI;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Verifies the request metrics the standard S3 async client records for an AWS async store. */
class AwsAsyncBlobStoreMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");

  // Underscores make the name ineligible for virtual-hosted addressing, so the SDK sends
  // path-style requests to the WireMock host instead of resolving "<bucket>.localhost".
  private static final String BUCKET = "metrics_bucket";
  private static final String KEY = "object.txt";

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
  void successfulCallRecordsItsRequest() throws Exception {
    respondToHead(200);

    try (AsyncBlobStore store = store(true, null)) {
      store.getMetadata(KEY, null).join();
    }

    Attributes request = onlyPoint().getAttributes();
    assertEquals("S3.HeadObject", request.get(AttributeKey.stringKey("sdk_request_operation")));
    assertEquals("success", request.get(OUTCOME));
    assertEquals(200L, request.get(AttributeKey.longKey("http.response.status_code")));
    assertEquals("aws", request.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("blob", request.get(AttributeKey.stringKey("sdk_service")));
  }

  @Test
  void retriedAttemptsAreEachCountedAndTheRetryConfigStillApplies() throws Exception {
    respondToHead(503);
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(2)
            .fixedDelayMillis(1L)
            .build();

    try (AsyncBlobStore store = store(true, retryConfig)) {
      assertThrows(CompletionException.class, () -> store.getMetadata(KEY, null).join());
    }

    HistogramPointData requests = onlyPoint();
    assertEquals("server_error", requests.getAttributes().get(OUTCOME));
    assertEquals(2, requests.getCount());
    assertEquals(2, server.getAllServeEvents().size());
  }

  @Test
  void disabledMetricsRecordNothing() throws Exception {
    respondToHead(200);

    try (AsyncBlobStore store = store(false, null)) {
      store.getMetadata(KEY, null).join();
    }

    assertTrue(otel.getMetrics().isEmpty());
  }

  private void respondToHead(int status) {
    server.stubFor(
        head(urlPathEqualTo("/" + BUCKET + "/" + KEY))
            .willReturn(
                aResponse()
                    .withStatus(status)
                    .withHeader("Content-Length", "5")
                    .withHeader("ETag", "\"etag\"")
                    .withHeader("Last-Modified", "Mon, 14 Dec 2026 10:00:00 GMT")));
  }

  private AsyncBlobStore store(boolean metricsEnabled, RetryConfig retryConfig) {
    AwsAsyncBlobStore.Builder builder = AwsAsyncBlobStore.builder();
    builder
        .withBucket(BUCKET)
        .withRegion("us-east-1")
        .withEndpoint(URI.create(server.baseUrl()))
        .withMetricsEnabled(metricsEnabled)
        .withOpenTelemetry(otel.getOpenTelemetry());
    if (retryConfig != null) {
      builder.withRetryConfig(retryConfig);
    }
    return builder.build();
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points =
        otel.getMetrics().stream()
            .filter(m -> m.getName().equals(REQUEST_DURATION))
            .flatMap(m -> m.getHistogramData().getPoints().stream())
            .collect(Collectors.toList());
    assertEquals(1, points.size());
    return points.get(0);
  }
}
