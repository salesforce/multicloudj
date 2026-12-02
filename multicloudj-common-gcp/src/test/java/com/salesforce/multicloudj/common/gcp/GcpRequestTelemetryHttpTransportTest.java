package com.salesforce.multicloudj.common.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.salesforce.multicloudj.common.observability.RequestTelemetry;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class GcpRequestTelemetryHttpTransportTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");
  private static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("error.type");
  private static final AttributeKey<String> SERVER_ADDRESS =
      AttributeKey.stringKey("server.address");
  private static final GenericUrl TOKEN_URL = new GenericUrl("https://sts.googleapis.com/v1/token");

  @Test
  void requestIsForwardedAndRecordedUnderTheCallerSpan() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(200, "{\"ok\":true}");
    Span parent =
        otel.getOpenTelemetry().getTracer("test").spanBuilder("sts.getAccessToken").startSpan();

    String body;
    try (Scope ignored = parent.makeCurrent()) {
      HttpRequest request =
          instrumented(scripted)
              .createRequestFactory()
              .buildPostRequest(
                  TOKEN_URL, ByteArrayContent.fromString("application/json", "{\"a\":1}"));
      request.getHeaders().set("x-test", "v");
      body = request.execute().parseAsString();
    } finally {
      parent.end();
    }

    assertEquals("{\"ok\":true}", body);
    MockLowLevelHttpRequest sent = scripted.sent.get(0);
    assertEquals("{\"a\":1}", sent.getContentAsString());
    assertEquals("application/json", sent.getContentType());
    assertEquals("v", sent.getFirstHeaderValue("x-test"));

    SpanData span = requestSpans().get(0);
    assertEquals("POST sts.googleapis.com", span.getName());
    assertEquals(parent.getSpanContext().getSpanId(), span.getParentSpanId());
    assertEquals(200L, span.getAttributes().get(STATUS));
    assertEquals("sts.googleapis.com", span.getAttributes().get(SERVER_ADDRESS));
  }

  @Test
  void eachRetryAttemptIsRecorded() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(503, "").respond(200, "{}");
    HttpRequest request = instrumented(scripted).createRequestFactory().buildGetRequest(TOKEN_URL);
    request.setNumberOfRetries(1);
    request.setUnsuccessfulResponseHandler((req, resp, supportsRetry) -> true);

    HttpResponse response = request.execute();

    assertEquals(200, response.getStatusCode());
    List<SpanData> spans = requestSpans();
    assertEquals(2, spans.size());
    assertEquals(503L, spans.get(0).getAttributes().get(STATUS));
    assertEquals("503", spans.get(0).getAttributes().get(ERROR_TYPE));
    assertEquals(StatusCode.ERROR, spans.get(0).getStatus().getStatusCode());
    assertEquals(200L, spans.get(1).getAttributes().get(STATUS));
    assertNull(spans.get(1).getAttributes().get(ERROR_TYPE));
  }

  @Test
  void transportFailureIsRecordedAndRethrown() {
    IOException failure = new IOException("connection reset");
    ScriptedTransport scripted = new ScriptedTransport().fail(failure);

    IOException thrown =
        assertThrows(
            IOException.class,
            () ->
                instrumented(scripted)
                    .createRequestFactory()
                    .buildGetRequest(TOKEN_URL)
                    .setNumberOfRetries(0)
                    .execute());

    assertSame(failure, thrown);
    SpanData span = requestSpans().get(0);
    assertNull(span.getAttributes().get(STATUS));
    assertEquals(IOException.class.getName(), span.getAttributes().get(ERROR_TYPE));
  }

  @Test
  void wrappedFactoryInstrumentsEveryTransportItCreates() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(200, "{}").respond(200, "{}");
    RequestTelemetry telemetry = telemetry();

    for (int i = 0; i < 2; i++) {
      GcpRequestTelemetryHttpTransport.wrap(() -> scripted, telemetry)
          .create()
          .createRequestFactory()
          .buildGetRequest(TOKEN_URL)
          .execute();
    }

    assertEquals(2, requestSpans().size());
  }

  private static HttpTransport instrumented(HttpTransport delegate) {
    return new GcpRequestTelemetryHttpTransport(delegate, telemetry());
  }

  private static RequestTelemetry telemetry() {
    return new RequestTelemetry(
        TracingPolicy.CHILD_AND_ROOT, "sts", "gcp", otel.getOpenTelemetry());
  }

  private static List<SpanData> requestSpans() {
    return otel.getSpans().stream()
        .filter(s -> s.getName().startsWith("POST ") || s.getName().startsWith("GET "))
        .sorted((a, b) -> Long.compare(a.getStartEpochNanos(), b.getStartEpochNanos()))
        .collect(Collectors.toList());
  }

  /** Serves scripted responses or I/O failures, one per request, and keeps the sent requests. */
  private static final class ScriptedTransport extends MockHttpTransport {
    private final Deque<Object> script = new ArrayDeque<>();
    private final List<MockLowLevelHttpRequest> sent = new ArrayList<>();

    ScriptedTransport respond(int status, String body) {
      script.add(
          new MockLowLevelHttpResponse()
              .setStatusCode(status)
              .setContent(body)
              .setContentType("application/json"));
      return this;
    }

    ScriptedTransport fail(IOException failure) {
      script.add(failure);
      return this;
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      Object next = script.poll();
      MockLowLevelHttpRequest request =
          new MockLowLevelHttpRequest(url) {
            @Override
            public com.google.api.client.http.LowLevelHttpResponse execute() throws IOException {
              if (next instanceof IOException) {
                throw (IOException) next;
              }
              return (MockLowLevelHttpResponse) next;
            }
          };
      sent.add(request);
      return request;
    }
  }
}
