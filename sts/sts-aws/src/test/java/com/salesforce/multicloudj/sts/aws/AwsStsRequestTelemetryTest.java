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
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.client.StsClient;
import com.salesforce.multicloudj.sts.model.CallerIdentity;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Verifies that the AWS provider installs request telemetry when built through StsClient. */
class AwsStsRequestTelemetryTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String CALLER_IDENTITY_XML =
      "<GetCallerIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
          + "<GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/test</Arn>"
          + "<UserId>AIDTEST</UserId><Account>123456789012</Account></GetCallerIdentityResult>"
          + "<ResponseMetadata><RequestId>req-1</RequestId></ResponseMetadata>"
          + "</GetCallerIdentityResponse>";

  private WireMockServer server;

  @BeforeEach
  void setUp() {
    server = new WireMockServer(wireMockConfig().dynamicPort());
    server.start();
    server.stubFor(
        post(urlEqualTo("/"))
            .willReturn(
                aResponse()
                    .withStatus(200)
                    .withHeader("Content-Type", "text/xml")
                    .withBody(CALLER_IDENTITY_XML)));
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
  void requestSpanNestsUnderTheOperationSpan() {
    CallerIdentity identity = client(TracingPolicy.CHILD_AND_ROOT, null).getCallerIdentity();

    assertEquals("123456789012", identity.getAccountId());
    SpanData operation = span("sts.getCallerIdentity");
    SpanData request = span("Sts.GetCallerIdentity");
    assertEquals(operation.getSpanContext().getSpanId(), request.getParentSpanId());
    assertEquals(
        200L, request.getAttributes().get(AttributeKey.longKey("http.response.status_code")));
  }

  @Test
  void retryConfigAndTelemetryAreBothApplied() {
    server.stubFor(post(urlEqualTo("/")).willReturn(aResponse().withStatus(503)));
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .maxAttempts(2)
            .fixedDelayMillis(1L)
            .build();
    StsClient client = client(TracingPolicy.CHILD_AND_ROOT, retryConfig);

    assertThrows(SubstrateSdkException.class, client::getCallerIdentity);

    long attempts =
        otel.getSpans().stream().filter(s -> s.getName().equals("Sts.GetCallerIdentity")).count();
    assertEquals(2, attempts);
  }

  @Test
  void disabledPolicyInstallsNoRequestTelemetry() {
    client(TracingPolicy.DISABLED, null).getCallerIdentity();

    assertTrue(otel.getSpans().isEmpty());
  }

  private StsClient client(TracingPolicy policy, RetryConfig retryConfig) {
    StsClient.StsBuilder builder =
        StsClient.builder("aws")
            .withRegion("us-east-1")
            .withEndpoint(URI.create(server.baseUrl()))
            .withTracingPolicy(policy);
    if (retryConfig != null) {
      builder.withRetryConfig(retryConfig);
    }
    return builder.build();
  }

  private static SpanData span(String name) {
    List<SpanData> spans = otel.getSpans();
    return spans.stream()
        .filter(s -> s.getName().equals(name))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no span named " + name));
  }
}
