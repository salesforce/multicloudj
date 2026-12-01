package com.salesforce.multicloudj.sts.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyuncs.IAcsClient;
import com.aliyuncs.exceptions.ServerException;
import com.aliyuncs.http.HttpResponse;
import com.aliyuncs.sts.model.v20150401.AssumeRoleRequest;
import com.aliyuncs.sts.model.v20150401.AssumeRoleResponse;
import com.salesforce.multicloudj.common.observability.RequestTelemetry;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class AliRequestTelemetryAcsClientTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");
  private static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("error.type");
  private static final AttributeKey<Long> RESEND_COUNT =
      AttributeKey.longKey("http.request.resend_count");

  private IAcsClient delegate;
  private AliRequestTelemetryAcsClient client;

  @BeforeEach
  void setUp() {
    delegate = mock(IAcsClient.class);
    client =
        new AliRequestTelemetryAcsClient(
            delegate,
            new RequestTelemetry(
                TracingPolicy.CHILD_AND_ROOT, "sts", "ali", otel.getOpenTelemetry()));
  }

  @Test
  void successfulCallReturnsDelegateResponseAndIsRecordedUnderTheCallerSpan() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    AssumeRoleResponse response = new AssumeRoleResponse();
    when(delegate.getAcsResponse(request)).thenReturn(response);
    Span parent =
        otel.getOpenTelemetry().getTracer("test").spanBuilder("sts.assumeRole").startSpan();

    AssumeRoleResponse returned;
    try (Scope ignored = parent.makeCurrent()) {
      returned = client.getAcsResponse(request);
    } finally {
      parent.end();
    }

    assertSame(response, returned);
    SpanData span = requestSpans().get(0);
    assertEquals("Sts.AssumeRole", span.getName());
    assertEquals(parent.getSpanContext().getSpanId(), span.getParentSpanId());
    assertNull(span.getAttributes().get(STATUS));
    assertNull(span.getAttributes().get(RESEND_COUNT));
    assertEquals(StatusCode.UNSET, span.getStatus().getStatusCode());
  }

  @Test
  void serverErrorIsRecordedWithItsErrorCodeAndRethrown() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    ServerException failure = new ServerException("NoPermission", "not allowed", "req-1");
    when(delegate.getAcsResponse(request)).thenThrow(failure);

    ServerException thrown =
        assertThrows(ServerException.class, () -> client.getAcsResponse(request));

    assertSame(failure, thrown);
    SpanData span = requestSpans().get(0);
    assertEquals("NoPermission", span.getAttributes().get(ERROR_TYPE));
    assertEquals(StatusCode.ERROR, span.getStatus().getStatusCode());
  }

  @Test
  void doActionReportsTheHttpStatus() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    HttpResponse response = mock(HttpResponse.class);
    when(response.getStatus()).thenReturn(500);
    when(delegate.doAction(request)).thenReturn(response);

    assertSame(response, client.doAction(request));

    SpanData span = requestSpans().get(0);
    assertEquals(500L, span.getAttributes().get(STATUS));
    assertEquals("500", span.getAttributes().get(ERROR_TYPE));
  }

  @Test
  void nonRequestMethodsDelegateWithoutRecording() {
    client.shutdown();

    verify(delegate).shutdown();
    assertEquals(0, requestSpans().size());
  }

  private static List<SpanData> requestSpans() {
    return otel.getSpans().stream()
        .filter(s -> s.getName().startsWith("Sts."))
        .collect(Collectors.toList());
  }
}
