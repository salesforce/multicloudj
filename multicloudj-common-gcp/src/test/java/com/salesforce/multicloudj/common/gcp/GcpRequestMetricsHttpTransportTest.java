package com.salesforce.multicloudj.common.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class GcpRequestMetricsHttpTransportTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OPERATION =
      AttributeKey.stringKey("sdk_request_operation");
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");
  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");
  private static final GenericUrl TOKEN_URL = new GenericUrl("https://sts.googleapis.com/v1/token");

  @Test
  void requestIsForwardedAndRecorded() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(200, "{\"ok\":true}");

    HttpRequest request =
        instrumented(scripted)
            .createRequestFactory()
            .buildPostRequest(
                TOKEN_URL, ByteArrayContent.fromString("application/json", "{\"a\":1}"));
    request.getHeaders().set("x-test", "v");
    String body = request.execute().parseAsString();

    assertEquals("{\"ok\":true}", body);
    MockLowLevelHttpRequest sent = scripted.sent.get(0);
    assertEquals("{\"a\":1}", sent.getContentAsString());
    assertEquals("application/json", sent.getContentType());
    assertEquals("v", sent.getFirstHeaderValue("x-test"));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("POST sts.googleapis.com", attributes.get(OPERATION));
    assertEquals("success", attributes.get(OUTCOME));
    assertEquals(200L, attributes.get(STATUS));
    assertEquals("POST", attributes.get(AttributeKey.stringKey("http.request.method")));
    assertEquals("sts.googleapis.com", attributes.get(AttributeKey.stringKey("server.address")));
    assertNull(attributes.get(AttributeKey.stringKey("error.type")));
  }

  @Test
  void eachRetryAttemptIsRecordedWithItsOutcome() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(503, "").respond(200, "{}");
    HttpRequest request = instrumented(scripted).createRequestFactory().buildGetRequest(TOKEN_URL);
    request.setNumberOfRetries(1);
    request.setUnsuccessfulResponseHandler((req, resp, supportsRetry) -> true);

    HttpResponse response = request.execute();

    assertEquals(200, response.getStatusCode());
    assertEquals(1, count("server_error", 503L));
    assertEquals(1, count("success", 200L));
  }

  @Test
  void tooManyRequestsIsRecordedAsThrottled() {
    ScriptedTransport scripted = new ScriptedTransport().respond(429, "");

    assertThrows(IOException.class, () -> get(scripted));

    assertEquals(1, count("throttled", 429L));
  }

  @Test
  void socketTimeoutIsRecordedAsTimeout() {
    SocketTimeoutException failure = new SocketTimeoutException("read timed out");
    ScriptedTransport scripted = new ScriptedTransport().fail(failure);

    IOException thrown = assertThrows(IOException.class, () -> get(scripted));

    assertSame(failure, thrown);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("timeout", attributes.get(OUTCOME));
    assertNull(attributes.get(STATUS));
  }

  @Test
  void connectionFailureIsRecordedAsTransportError() {
    ScriptedTransport scripted = new ScriptedTransport().fail(new IOException("connection reset"));

    assertThrows(IOException.class, () -> get(scripted));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("transport_error", attributes.get(OUTCOME));
    assertEquals(
        IOException.class.getName(), attributes.get(AttributeKey.stringKey("error.type")));
  }

  @Test
  void wrappedFactoryInstrumentsEveryTransportItCreates() throws IOException {
    ScriptedTransport scripted = new ScriptedTransport().respond(200, "{}").respond(200, "{}");
    ClientMetrics metrics = metrics();

    for (int i = 0; i < 2; i++) {
      GcpRequestMetricsHttpTransport.wrap(() -> scripted, metrics)
          .create()
          .createRequestFactory()
          .buildGetRequest(TOKEN_URL)
          .execute();
    }

    assertEquals(2, count("success", 200L));
  }

  @Test
  void unexpectedRuntimeExceptionIsRecordedAsUnknownAndRethrown() {
    IllegalStateException failure = new IllegalStateException("boom");
    ScriptedTransport scripted = new ScriptedTransport().fail(failure);

    IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> get(scripted));

    assertSame(failure, thrown);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("unknown", attributes.get(OUTCOME));
    assertEquals(
        IllegalStateException.class.getName(),
        attributes.get(AttributeKey.stringKey("error.type")));
  }

  @Test
  void failureToBuildTheRequestPropagatesUnchangedAndRecordsNothing() {
    IOException ioFailure = new IOException("cannot open connection");
    IllegalArgumentException runtimeFailure = new IllegalArgumentException("bad url");

    assertSame(ioFailure, assertThrows(IOException.class, () -> get(failingToBuild(ioFailure))));
    assertSame(
        runtimeFailure,
        assertThrows(IllegalArgumentException.class, () -> get(failingToBuild(runtimeFailure))));
    assertTrue(points().isEmpty());
  }

  @Test
  void transportStateMethodsDelegate() throws IOException {
    StatefulTransport delegate = new StatefulTransport();
    HttpTransport transport = instrumented(delegate);

    assertTrue(transport.supportsMethod("GET"));
    assertFalse(transport.supportsMethod("TRACE"));
    assertTrue(transport.isMtls());
    assertFalse(transport.isShutdown());

    transport.shutdown();

    assertTrue(delegate.shutdownCalled);
    assertTrue(transport.isShutdown());
  }

  private static HttpTransport failingToBuild(Exception failure) {
    return new MockHttpTransport() {
      @Override
      public LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
        if (failure instanceof IOException) {
          throw (IOException) failure;
        }
        throw (RuntimeException) failure;
      }
    };
  }

  private static void get(HttpTransport delegate) throws IOException {
    instrumented(delegate)
        .createRequestFactory()
        .buildGetRequest(TOKEN_URL)
        .setNumberOfRetries(0)
        .execute();
  }

  private static HttpTransport instrumented(HttpTransport delegate) {
    return new GcpRequestMetricsHttpTransport(delegate, metrics());
  }

  private static ClientMetrics metrics() {
    return ClientMetrics.builder()
        .enabled(true)
        .sdkService("sts")
        .providerId("gcp")
        .serviceId("test-service")
        .openTelemetry(otel.getOpenTelemetry())
        .build();
  }

  private static List<HistogramPointData> points() {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(REQUEST_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points = points();
    assertEquals(1, points.size());
    assertEquals(1, points.get(0).getCount());
    return points.get(0);
  }

  private static long count(String outcome, Long status) {
    return points().stream()
        .filter(p -> outcome.equals(p.getAttributes().get(OUTCOME)))
        .filter(p -> status.equals(p.getAttributes().get(STATUS)))
        .mapToLong(HistogramPointData::getCount)
        .sum();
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

    ScriptedTransport fail(Exception failure) {
      script.add(failure);
      return this;
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      Object next = script.poll();
      MockLowLevelHttpRequest request =
          new MockLowLevelHttpRequest(url) {
            @Override
            public LowLevelHttpResponse execute() throws IOException {
              if (next instanceof IOException) {
                throw (IOException) next;
              }
              if (next instanceof RuntimeException) {
                throw (RuntimeException) next;
              }
              return (MockLowLevelHttpResponse) next;
            }
          };
      sent.add(request);
      return request;
    }
  }

  /** Reports supported methods, mTLS and shutdown state so delegation can be observed. */
  private static final class StatefulTransport extends MockHttpTransport {
    private boolean shutdownCalled;

    @Override
    public boolean supportsMethod(String method) {
      return !"TRACE".equals(method);
    }

    @Override
    public boolean isMtls() {
      return true;
    }

    @Override
    public void shutdown() {
      shutdownCalled = true;
    }

    @Override
    public boolean isShutdown() {
      return shutdownCalled;
    }
  }
}
