package com.salesforce.multicloudj.sts.gcp;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpResponse;
import com.google.auth.http.HttpTransportFactory;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * Verifies that GcpSts sends its own requests through a transport that records request metrics
 * when metrics are enabled, and leaves the transport unset when they are not.
 */
class GcpStsMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";

  private WireMockServer server;

  @BeforeEach
  void setUp() {
    server = new WireMockServer(wireMockConfig().dynamicPort());
    server.start();
    server.stubFor(post(urlEqualTo("/v1/token")).willReturn(aResponse().withStatus(200)));
  }

  @AfterEach
  void tearDown() {
    server.stop();
  }

  @Test
  void metricsOffLeavesTheTransportFactoryUnset() {
    GcpSts sts = new GcpSts(new GcpSts().builder().withMetricsEnabled(false));

    assertNull(sts.getHttpTransportFactory());
  }

  @Test
  void metricsOnRecordsRequestsSentThroughTheDefaultTransport() throws IOException {
    GcpSts sts =
        new GcpSts(
            new GcpSts()
                .builder()
                .withMetricsEnabled(true)
                .withOpenTelemetry(otel.getOpenTelemetry()));

    send(sts.getHttpTransportFactory(), server.baseUrl() + "/v1/token");

    Attributes request = onlyRequest();
    assertEquals("sts", request.get(AttributeKey.stringKey("sdk_service")));
    assertEquals("gcp", request.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("POST localhost", request.get(AttributeKey.stringKey("sdk_request_operation")));
    assertEquals(200L, request.get(AttributeKey.longKey("http.response.status_code")));
  }

  @Test
  void metricsOnRecordsRequestsSentThroughTheTransportBuiltForAProxy() throws IOException {
    GcpSts sts =
        new GcpSts(
            new GcpSts()
                .builder()
                .withProxyEndpoint(URI.create(server.baseUrl()))
                .withMetricsEnabled(true)
                .withOpenTelemetry(otel.getOpenTelemetry()));

    send(sts.getHttpTransportFactory(), server.baseUrl() + "/v1/token");

    Attributes request = onlyRequest();
    assertEquals("POST localhost", request.get(AttributeKey.stringKey("sdk_request_operation")));
    assertEquals(200L, request.get(AttributeKey.longKey("http.response.status_code")));
  }

  private static void send(HttpTransportFactory factory, String url) throws IOException {
    assertNotNull(factory);
    HttpResponse response =
        factory
            .create()
            .createRequestFactory()
            .buildPostRequest(
                new GenericUrl(url), new ByteArrayContent("application/json", new byte[0]))
            .execute();
    response.disconnect();
  }

  private static Attributes onlyRequest() {
    List<HistogramPointData> points =
        otel.getMetrics().stream()
            .filter(m -> m.getName().equals(REQUEST_DURATION))
            .flatMap(m -> m.getHistogramData().getPoints().stream())
            .collect(Collectors.toList());
    assertEquals(1, points.size());
    return points.get(0).getAttributes();
  }
}
