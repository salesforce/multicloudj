package com.salesforce.multicloudj.sts.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyuncs.CommonRequest;
import com.aliyuncs.CommonResponse;
import com.aliyuncs.IAcsClient;
import com.aliyuncs.auth.Credential;
import com.aliyuncs.auth.SignatureVersion;
import com.aliyuncs.auth.signers.SignatureAlgorithm;
import com.aliyuncs.exceptions.ClientException;
import com.aliyuncs.exceptions.ServerException;
import com.aliyuncs.http.HttpResponse;
import com.aliyuncs.policy.retry.RetryPolicy;
import com.aliyuncs.profile.IClientProfile;
import com.aliyuncs.sts.model.v20150401.AssumeRoleRequest;
import com.aliyuncs.sts.model.v20150401.AssumeRoleResponse;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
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
  void commonRequestIsNamedAfterProductAndActionAndReportsTheHttpStatus() throws Exception {
    CommonRequest request = new CommonRequest();
    request.setSysProduct("Sts");
    request.setSysAction("GetCallerIdentity");
    CommonResponse response = mock(CommonResponse.class);
    when(response.getHttpStatus()).thenReturn(200);
    when(delegate.getCommonResponse(request)).thenReturn(response);

    assertSame(response, client.getCommonResponse(request));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("Sts.GetCallerIdentity", attributes.get(OPERATION));
    assertEquals(200L, attributes.get(STATUS));
    assertEquals("success", attributes.get(OUTCOME));
  }

  @Test
  void unexpectedRuntimeExceptionIsRecordedAsUnknownAndRethrown() throws Exception {
    AssumeRoleRequest request = new AssumeRoleRequest();
    IllegalStateException failure = new IllegalStateException("boom");
    when(delegate.getAcsResponse(request)).thenThrow(failure);

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> client.getAcsResponse(request));

    assertSame(failure, thrown);

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("unknown", attributes.get(OUTCOME));
    assertEquals(
        IllegalStateException.class.getName(),
        attributes.get(AttributeKey.stringKey("error.type")));
  }

  /**
   * Every request overload of {@link IAcsClient} must reach the delegate with the same arguments,
   * return its response, and record exactly one request named after the product and action.
   */
  @TestFactory
  Stream<DynamicTest> everyRequestOverloadDelegatesAndRecordsOneRequest() {
    IClientProfile profile = mock(IClientProfile.class);
    Credential credential = new Credential("key-id", "secret");
    return Stream.of(
            overload(
                "doAction(request, autoRetry, maxRetries)",
                (d, r) -> stubAction(okResponse(), d.doAction(r, true, 3)),
                (c, r) -> c.doAction(r, true, 3)),
            overload(
                "doAction(request, profile)",
                (d, r) -> stubAction(okResponse(), d.doAction(r, profile)),
                (c, r) -> c.doAction(r, profile)),
            overload(
                "doAction(request, regionId, credential)",
                (d, r) -> stubAction(okResponse(), d.doAction(r, "cn-hangzhou", credential)),
                (c, r) -> c.doAction(r, "cn-hangzhou", credential)),
            overload(
                "doAction(request, autoRetry, maxRetries, profile)",
                (d, r) -> stubAction(okResponse(), d.doAction(r, true, 3, profile)),
                (c, r) -> c.doAction(r, true, 3, profile)),
            overload(
                "getAcsResponse(request, autoRetry, maxRetries)",
                (d, r) -> stubResponse(new AssumeRoleResponse(), d.getAcsResponse(r, true, 3)),
                (c, r) -> c.getAcsResponse(r, true, 3)),
            overload(
                "getAcsResponse(request, profile)",
                (d, r) -> stubResponse(new AssumeRoleResponse(), d.getAcsResponse(r, profile)),
                (c, r) -> c.getAcsResponse(r, profile)),
            overload(
                "getAcsResponse(request, regionId, credential)",
                (d, r) ->
                    stubResponse(
                        new AssumeRoleResponse(), d.getAcsResponse(r, "cn-hangzhou", credential)),
                (c, r) -> c.getAcsResponse(r, "cn-hangzhou", credential)),
            overload(
                "getAcsResponse(request, regionId)",
                (d, r) ->
                    stubResponse(new AssumeRoleResponse(), d.getAcsResponse(r, "cn-hangzhou")),
                (c, r) -> c.getAcsResponse(r, "cn-hangzhou")))
        .map(
            overload ->
                DynamicTest.dynamicTest(
                    overload.name,
                    () -> {
                      InMemoryMetricReader reader = InMemoryMetricReader.create();
                      OpenTelemetrySdk sdk =
                          OpenTelemetrySdk.builder()
                              .setMeterProvider(
                                  SdkMeterProvider.builder().registerMetricReader(reader).build())
                              .build();
                      IAcsClient mockDelegate = mock(IAcsClient.class);
                      AliRequestMetricsAcsClient metered =
                          new AliRequestMetricsAcsClient(
                              mockDelegate,
                              ClientMetrics.builder()
                                  .enabled(true)
                                  .sdkService("sts")
                                  .providerId("ali")
                                  .openTelemetry(sdk)
                                  .build());
                      AssumeRoleRequest request = new AssumeRoleRequest();

                      Object expected = overload.stub.apply(mockDelegate, request);
                      Object actual = overload.invoke.apply(metered, request);

                      assertSame(expected, actual);
                      List<HistogramPointData> recorded =
                          reader.collectAllMetrics().stream()
                              .filter(m -> m.getName().equals(REQUEST_DURATION))
                              .flatMap(m -> m.getHistogramData().getPoints().stream())
                              .collect(Collectors.toList());
                      assertEquals(1, recorded.size());
                      assertEquals(1, recorded.get(0).getCount());
                      assertEquals(
                          "Sts.AssumeRole", recorded.get(0).getAttributes().get(OPERATION));
                      sdk.close();
                    }));
  }

  @Test
  void nonRequestMethodsDelegateWithoutRecording() {
    RetryPolicy retryPolicy = mock(RetryPolicy.class);
    when(delegate.getSignatureVersion()).thenReturn(SignatureVersion.V1);
    when(delegate.getSignatureAlgorithm()).thenReturn(SignatureAlgorithm.ACS3_HMAC_SHA256);
    when(delegate.getSysRetryPolicy()).thenReturn(retryPolicy);

    client.restoreSSLCertificate();
    client.ignoreSSLCertificate();
    client.setSignatureVersion(SignatureVersion.V1);
    client.setSignatureAlgorithm(SignatureAlgorithm.ACS3_HMAC_SHA256);
    client.setSysRetryPolicy(retryPolicy);
    client.shutdown();

    assertEquals(SignatureVersion.V1, client.getSignatureVersion());
    assertEquals(SignatureAlgorithm.ACS3_HMAC_SHA256, client.getSignatureAlgorithm());
    assertSame(retryPolicy, client.getSysRetryPolicy());
    verify(delegate).restoreSSLCertificate();
    verify(delegate).ignoreSSLCertificate();
    verify(delegate).setSignatureVersion(SignatureVersion.V1);
    verify(delegate).setSignatureAlgorithm(SignatureAlgorithm.ACS3_HMAC_SHA256);
    verify(delegate).setSysRetryPolicy(retryPolicy);
    verify(delegate).shutdown();
    assertTrue(points().isEmpty());
  }

  // The response is built before the delegate call is evaluated, so Mockito stubs that call.
  private static Object stubAction(HttpResponse response, HttpResponse stubbedCall) {
    when(stubbedCall).thenReturn(response);
    return response;
  }

  private static Object stubResponse(AssumeRoleResponse response, AssumeRoleResponse stubbedCall) {
    when(stubbedCall).thenReturn(response);
    return response;
  }

  private static HttpResponse okResponse() {
    HttpResponse response = mock(HttpResponse.class);
    when(response.getStatus()).thenReturn(200);
    return response;
  }

  private static Overload overload(String name, Call stub, Invoke invoke) {
    return new Overload(name, stub, invoke);
  }

  @FunctionalInterface
  private interface Call {
    Object apply(IAcsClient delegate, AssumeRoleRequest request) throws Exception;
  }

  @FunctionalInterface
  private interface Invoke {
    Object apply(AliRequestMetricsAcsClient client, AssumeRoleRequest request) throws Exception;
  }

  private static final class Overload {
    private final String name;
    private final Call stub;
    private final Invoke invoke;

    private Overload(String name, Call stub, Invoke invoke) {
      this.name = name;
      this.stub = stub;
      this.invoke = invoke;
    }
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
