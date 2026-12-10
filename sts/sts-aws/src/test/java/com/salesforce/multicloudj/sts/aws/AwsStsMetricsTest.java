package com.salesforce.multicloudj.sts.aws;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.client.StsClient;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.CredentialScope;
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

/** Verifies the metrics an AWS-backed StsClient records when built through the public builder. */
class AwsStsMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String OPERATION_DURATION = "multicloudj.client.operation.duration";
  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");

  private static final String CALLER_IDENTITY_XML =
      "<GetCallerIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
          + "<GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/test</Arn>"
          + "<UserId>AIDTEST</UserId><Account>123456789012</Account></GetCallerIdentityResult>"
          + "<ResponseMetadata><RequestId>req-1</RequestId></ResponseMetadata>"
          + "</GetCallerIdentityResponse>";

  private static final String THROTTLING_XML =
      "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error>"
          + "<Type>Sender</Type><Code>Throttling</Code><Message>Rate exceeded</Message></Error>"
          + "<RequestId>req-2</RequestId></ErrorResponse>";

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
    respond(200, CALLER_IDENTITY_XML);

    client(true, null).getCallerIdentity();

    Attributes operation = onlyPoint(OPERATION_DURATION).getAttributes();
    assertEquals("getCallerIdentity", operation.get(AttributeKey.stringKey("operation")));
    assertEquals("success", operation.get(OUTCOME));
    assertEquals("checkout", operation.get(AttributeKey.stringKey("service_id")));
    assertEquals("aws", operation.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("sts", operation.get(AttributeKey.stringKey("sdk_service")));
    assertEquals("us-east-1", operation.get(AttributeKey.stringKey("cloud.region")));

    Attributes request = onlyPoint(REQUEST_DURATION).getAttributes();
    assertEquals(
        "STS.GetCallerIdentity", request.get(AttributeKey.stringKey("sdk_request_operation")));
    assertEquals("getCallerIdentity", request.get(AttributeKey.stringKey("operation")));
    assertEquals("localhost", request.get(AttributeKey.stringKey("server.address")));
    assertEquals("success", request.get(OUTCOME));
    assertEquals(200L, request.get(AttributeKey.longKey("http.response.status_code")));
    assertEquals("checkout", request.get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void throttledRetriesAreEachCountedAndTheRetryConfigStillApplies() {
    respond(400, THROTTLING_XML);
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(2)
            .fixedDelayMillis(1L)
            .build();
    StsClient client = client(true, retryConfig);

    assertThrows(SubstrateSdkException.class, client::getCallerIdentity);

    HistogramPointData requests = onlyPoint(REQUEST_DURATION);
    assertEquals("throttled", requests.getAttributes().get(OUTCOME));
    assertEquals(2, requests.getCount());
    assertEquals("failure", onlyPoint(OPERATION_DURATION).getAttributes().get(OUTCOME));
  }

  @Test
  void failureBeforeAnyRequestIsSentIsStillCounted() {
    AssumedRoleRequest invalid =
        AssumedRoleRequest.newBuilder()
            .withRole("arn:aws:iam::123456789012:role/test")
            .withSessionName("session")
            .withCredentialScope(
                CredentialScope.builder()
                    .rule(
                        CredentialScope.ScopeRule.builder()
                            .availableResource("compute://instance")
                            .availablePermission("storage:GetObject")
                            .build())
                    .build())
            .build();
    StsClient client = client(true, null);

    assertThrows(SubstrateSdkException.class, () -> client.getAssumeRoleCredentials(invalid));

    assertEquals("failure", onlyPoint(OPERATION_DURATION).getAttributes().get(OUTCOME));
    assertTrue(points(REQUEST_DURATION).isEmpty());
    assertEquals(0, server.getAllServeEvents().size());
  }

  @Test
  void disabledMetricsRecordNothing() {
    respond(200, CALLER_IDENTITY_XML);

    client(false, null).getCallerIdentity();

    assertTrue(otel.getMetrics().isEmpty());
  }

  private void respond(int status, String body) {
    server.stubFor(
        post(urlEqualTo("/"))
            .willReturn(
                aResponse()
                    .withStatus(status)
                    .withHeader("Content-Type", "text/xml")
                    .withBody(body)));
  }

  private StsClient client(boolean metricsEnabled, RetryConfig retryConfig) {
    StsClient.StsBuilder builder =
        StsClient.builder("aws")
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
