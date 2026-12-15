package com.salesforce.multicloudj.common.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.RequestOutcome;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;

class AwsRequestMetricsPublisherTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OPERATION =
      AttributeKey.stringKey("sdk_request_operation");
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");
  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");

  private static final String CALLER_IDENTITY_XML =
      "<GetCallerIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
          + "<GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/test</Arn>"
          + "<UserId>AIDTEST</UserId><Account>123456789012</Account></GetCallerIdentityResult>"
          + "<ResponseMetadata><RequestId>req-1</RequestId></ResponseMetadata>"
          + "</GetCallerIdentityResponse>";

  private static String errorXml(String code) {
    return "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error>"
        + "<Type>Sender</Type><Code>"
        + code
        + "</Code><Message>failed</Message></Error><RequestId>req-2</RequestId></ErrorResponse>";
  }

  @Test
  void eachRetryAttemptIsRecordedWithItsOutcome() {
    ScriptedHttpClient http =
        new ScriptedHttpClient().respond(503, "").respond(200, CALLER_IDENTITY_XML);

    try (StsClient sts = stsClient(http)) {
      sts.getCallerIdentity();
    }

    assertEquals(1, count("server_error", 503L));
    assertEquals(1, count("success", 200L));
    for (HistogramPointData point : points()) {
      assertEquals("STS.GetCallerIdentity", point.getAttributes().get(OPERATION));
      assertTrue(point.getSum() >= 0);
    }
  }

  @Test
  void throttlingSignalledWith400IsRecordedAsThrottled() {
    ScriptedHttpClient http =
        new ScriptedHttpClient()
            .respond(400, errorXml("Throttling"))
            .respond(200, CALLER_IDENTITY_XML);

    try (StsClient sts = stsClient(http)) {
      sts.getCallerIdentity();
    }

    assertEquals(1, count("throttled", 400L));
    assertEquals(1, count("success", 200L));
  }

  @Test
  void nonRetryableClientErrorIsRecordedAsClientError() {
    ScriptedHttpClient http = new ScriptedHttpClient().respond(403, errorXml("AccessDenied"));

    try (StsClient sts = stsClient(http)) {
      assertThrows(AwsServiceException.class, sts::getCallerIdentity);
    }

    assertEquals(1, count("client_error", 403L));
    assertEquals(1, http.requestCount);
  }

  @Test
  void attemptWithoutResponseIsRecordedAsTransportError() {
    ScriptedHttpClient http =
        new ScriptedHttpClient()
            .fail(new IOException("connection reset"))
            .respond(200, CALLER_IDENTITY_XML);

    try (StsClient sts = stsClient(http)) {
      sts.getCallerIdentity();
    }

    Attributes failed =
        points().stream()
            .map(HistogramPointData::getAttributes)
            .filter(a -> "transport_error".equals(a.get(OUTCOME)))
            .findFirst()
            .orElseThrow(() -> new AssertionError("no transport_error point"));
    assertNull(failed.get(STATUS));
    assertEquals(1, count("success", 200L));
  }

  @Test
  void everyAttemptIsCountedWhenAllFail() {
    ScriptedHttpClient http = new ScriptedHttpClient();

    try (StsClient sts = stsClient(http)) {
      assertThrows(SdkClientException.class, sts::getCallerIdentity);
    }

    long recorded = points().stream().mapToLong(HistogramPointData::getCount).sum();
    assertEquals(http.requestCount, recorded);
  }

  private static StsClient stsClient(SdkHttpClient http) {
    ClientMetrics metrics =
        ClientMetrics.builder()
            .enabled(true)
            .sdkService("sts")
            .providerId("aws")
            .serviceId("test-service")
            .openTelemetry(otel.getOpenTelemetry())
            .build();
    return StsClient.builder()
        .region(Region.US_EAST_1)
        .endpointOverride(URI.create("http://localhost"))
        .credentialsProvider(
            StaticCredentialsProvider.create(AwsBasicCredentials.create("akid", "secret")))
        .httpClient(http)
        .overrideConfiguration(c -> c.addMetricPublisher(new AwsRequestMetricsPublisher(metrics)))
        .build();
  }

  private static List<HistogramPointData> points() {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(REQUEST_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static long count(String outcome, Long status) {
    return points().stream()
        .filter(p -> outcome.equals(p.getAttributes().get(OUTCOME)))
        .filter(p -> status.equals(p.getAttributes().get(STATUS)))
        .mapToLong(HistogramPointData::getCount)
        .sum();
  }

  /**
   * Returns scripted responses, or throws scripted I/O failures, one per request in order. Once the
   * script is exhausted every request fails with an I/O error.
   */
  private static final class ScriptedHttpClient implements SdkHttpClient {
    private final Deque<Object> script = new ArrayDeque<>();
    private int requestCount;

    ScriptedHttpClient respond(int status, String body) {
      script.add(new Object[] {status, body});
      return this;
    }

    ScriptedHttpClient fail(IOException failure) {
      script.add(failure);
      return this;
    }

    @Override
    public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
      requestCount++;
      Object polled = script.poll();
      Object next = polled != null ? polled : new IOException("connection refused");
      return new ExecutableHttpRequest() {
        @Override
        public HttpExecuteResponse call() throws IOException {
          if (next instanceof IOException) {
            throw (IOException) next;
          }
          Object[] scripted = (Object[]) next;
          byte[] body = ((String) scripted[1]).getBytes(StandardCharsets.UTF_8);
          return HttpExecuteResponse.builder()
              .response(
                  SdkHttpResponse.builder()
                      .statusCode((Integer) scripted[0])
                      .putHeader("Content-Type", "text/xml")
                      .build())
              .responseBody(AbortableInputStream.create(new ByteArrayInputStream(body)))
              .build();
        }

        @Override
        public void abort() {}
      };
    }

    @Override
    public void close() {}
  }

  @Test
  void errorTypesAndStatusCodesMapToOutcomes() {
    assertEquals(RequestOutcome.SUCCESS, AwsRequestMetricsPublisher.outcome(null, null));
    assertEquals(RequestOutcome.SUCCESS, AwsRequestMetricsPublisher.outcome(null, 200));
    assertEquals(RequestOutcome.SERVER_ERROR, AwsRequestMetricsPublisher.outcome(null, 503));
    assertEquals(RequestOutcome.THROTTLED, AwsRequestMetricsPublisher.outcome("Throttling", 400));
    assertEquals(
        RequestOutcome.CLIENT_ERROR, AwsRequestMetricsPublisher.outcome("ServerError", 403));
    assertEquals(
        RequestOutcome.SERVER_ERROR, AwsRequestMetricsPublisher.outcome("ServerError", 500));
    assertEquals(
        RequestOutcome.SERVER_ERROR, AwsRequestMetricsPublisher.outcome("ServerError", null));
    assertEquals(
        RequestOutcome.TIMEOUT, AwsRequestMetricsPublisher.outcome("ConfiguredTimeout", null));
    assertEquals(RequestOutcome.TRANSPORT_ERROR, AwsRequestMetricsPublisher.outcome("IO", null));
    assertEquals(RequestOutcome.CLIENT_ERROR, AwsRequestMetricsPublisher.outcome("Other", 404));
    assertEquals(RequestOutcome.UNKNOWN, AwsRequestMetricsPublisher.outcome("Other", null));
    assertEquals(RequestOutcome.UNKNOWN, AwsRequestMetricsPublisher.outcome("Other", 500));
  }
}
