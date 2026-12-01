package com.salesforce.multicloudj.common.aws;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.salesforce.multicloudj.common.observability.RequestTelemetry;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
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
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sts.StsClient;

class AwsRequestTelemetryInterceptorTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");
  private static final AttributeKey<Long> RESEND_COUNT =
      AttributeKey.longKey("http.request.resend_count");
  private static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("error.type");
  private static final AttributeKey<String> HTTP_METHOD =
      AttributeKey.stringKey("http.request.method");

  private static final String CALLER_IDENTITY_XML =
      "<GetCallerIdentityResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">"
          + "<GetCallerIdentityResult><Arn>arn:aws:iam::123456789012:user/test</Arn>"
          + "<UserId>AIDTEST</UserId><Account>123456789012</Account></GetCallerIdentityResult>"
          + "<ResponseMetadata><RequestId>req-1</RequestId></ResponseMetadata>"
          + "</GetCallerIdentityResponse>";

  @Test
  void eachRetryAttemptBecomesASpanUnderTheCallerSpan() {
    ScriptedHttpClient http =
        new ScriptedHttpClient().respond(503, "").respond(200, CALLER_IDENTITY_XML);
    Span parent =
        otel.getOpenTelemetry().getTracer("test").spanBuilder("sts.getCallerIdentity").startSpan();

    try (StsClient sts = stsClient(http); Scope ignored = parent.makeCurrent()) {
      sts.getCallerIdentity();
    } finally {
      parent.end();
    }

    List<SpanData> attempts = requestSpans();
    assertEquals(2, attempts.size());
    assertEquals(503L, attempts.get(0).getAttributes().get(STATUS));
    assertEquals(0L, attempts.get(0).getAttributes().get(RESEND_COUNT));
    assertEquals(StatusCode.ERROR, attempts.get(0).getStatus().getStatusCode());
    assertEquals(200L, attempts.get(1).getAttributes().get(STATUS));
    assertEquals(1L, attempts.get(1).getAttributes().get(RESEND_COUNT));
    for (SpanData attempt : attempts) {
      assertEquals("Sts.GetCallerIdentity", attempt.getName());
      assertEquals(parent.getSpanContext().getSpanId(), attempt.getParentSpanId());
      assertEquals("POST", attempt.getAttributes().get(HTTP_METHOD));
    }
  }

  @Test
  void attemptWithoutResponseIsClosedByTheNextAttempt() {
    ScriptedHttpClient http =
        new ScriptedHttpClient()
            .fail(new IOException("connection reset"))
            .respond(200, CALLER_IDENTITY_XML);

    try (StsClient sts = stsClient(http)) {
      sts.getCallerIdentity();
    }

    List<SpanData> attempts = requestSpans();
    assertEquals(2, attempts.size());
    assertEquals(
        AwsRequestTelemetryInterceptor.TRANSPORT_ERROR,
        attempts.get(0).getAttributes().get(ERROR_TYPE));
    assertNull(attempts.get(0).getAttributes().get(STATUS));
    assertEquals(200L, attempts.get(1).getAttributes().get(STATUS));
  }

  @Test
  void finalAttemptWithoutResponseIsClosedOnExecutionFailure() {
    ScriptedHttpClient http = new ScriptedHttpClient();

    try (StsClient sts = stsClient(http)) {
      assertThrows(SdkClientException.class, sts::getCallerIdentity);
    }

    List<SpanData> attempts = requestSpans();
    assertEquals(http.requestCount, attempts.size());
    assertEquals(
        SdkClientException.class.getName(),
        attempts.get(attempts.size() - 1).getAttributes().get(ERROR_TYPE));
  }

  private static StsClient stsClient(SdkHttpClient http) {
    RequestTelemetry telemetry =
        new RequestTelemetry(TracingPolicy.CHILD_AND_ROOT, "sts", "aws", otel.getOpenTelemetry());
    return StsClient.builder()
        .region(Region.US_EAST_1)
        .endpointOverride(URI.create("http://localhost"))
        .credentialsProvider(
            StaticCredentialsProvider.create(AwsBasicCredentials.create("akid", "secret")))
        .httpClient(http)
        .overrideConfiguration(
            c -> c.addExecutionInterceptor(new AwsRequestTelemetryInterceptor(telemetry)))
        .build();
  }

  private static List<SpanData> requestSpans() {
    return otel.getSpans().stream()
        .filter(s -> s.getName().startsWith("Sts."))
        .sorted((a, b) -> Long.compare(a.getStartEpochNanos(), b.getStartEpochNanos()))
        .collect(Collectors.toList());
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
}
