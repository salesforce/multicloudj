package com.salesforce.multicloudj.sts.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyuncs.IAcsClient;
import com.aliyuncs.exceptions.ClientException;
import com.aliyuncs.exceptions.ServerException;
import com.aliyuncs.http.HttpResponse;
import com.aliyuncs.sts.model.v20150401.AssumeRoleRequest;
import com.aliyuncs.sts.model.v20150401.AssumeRoleResponse;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class AliRequestMetricsAcsClientTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String REQUEST_DURATION = "multicloudj.client.request.duration";
  private static final AttributeKey<String> OPERATION =
      AttributeKey.stringKey("sdk_request_operation");
  private static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("outcome");
  private static final AttributeKey<Long> STATUS =
      AttributeKey.longKey("http.response.status_code");

  private IAcsClient delegate;
  private AliRequestMetricsAcsClient client;

  @BeforeEach
  void setUp() {
    delegate = mock(IAcsClient.class);
    client =
        new AliRequestMetricsAcsClient(
            delegate,
            ClientMetrics.builder()
                .enabled(true)
                .sdkService("sts")
                .providerId("ali")
                .serviceId("test-service")
                .openTelemetry(otel.getOpenTelemetry())
                .build());
  }

  @Test
  void successfulCallReturnsTheDelegateResponseAndIsRecorded() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    AssumeRoleResponse response = new AssumeRoleResponse();
    when(delegate.getAcsResponse(request)).thenReturn(response);

    assertSame(response, client.getAcsResponse(request));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("Sts.AssumeRole", attributes.get(OPERATION));
    assertEquals("success", attributes.get(OUTCOME));
    assertNull(attributes.get(STATUS));
  }

  @Test
  void throttlingErrorCodeIsRecordedAsThrottled() throws Exception {
    assertFailureOutcome(new ClientException("Throttling.User", "rate exceeded"), "throttled");
  }

  @Test
  void serverErrorIsRecordedAsServerError() throws Exception {
    assertFailureOutcome(
        new ServerException("InternalError", "internal error", "req-1"), "server_error");
  }

  @Test
  void sdkTimeoutIsRecordedAsTimeout() throws Exception {
    assertFailureOutcome(new ClientException("SDK.ReadTimeout", "read timed out"), "timeout");
  }

  @Test
  void unreachableServiceIsRecordedAsTransportError() throws Exception {
    assertFailureOutcome(
        new ClientException("SDK.ServerUnreachable", "unreachable"), "transport_error");
  }

  @Test
  void rejectedRequestIsRecordedAsClientError() throws Exception {
    assertFailureOutcome(new ClientException("NoPermission", "not allowed"), "client_error");
  }

  @Test
  void doActionReportsTheHttpStatus() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    HttpResponse response = mock(HttpResponse.class);
    when(response.getStatus()).thenReturn(500);
    when(delegate.doAction(request)).thenReturn(response);

    assertSame(response, client.doAction(request));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals(500L, attributes.get(STATUS));
    assertEquals("server_error", attributes.get(OUTCOME));
  }

  @Test
  void nonRequestMethodsDelegateWithoutRecording() {
    client.shutdown();

    verify(delegate).shutdown();
    assertTrue(points().isEmpty());
  }

  private void assertFailureOutcome(ClientException failure, String expectedOutcome)
      throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    when(delegate.getAcsResponse(request)).thenThrow(failure);

    ClientException thrown =
        assertThrows(ClientException.class, () -> client.getAcsResponse(request));

    assertSame(failure, thrown);
    assertEquals(expectedOutcome, onlyPoint().getAttributes().get(OUTCOME));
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
    return points.get(0);
  }
}
