package com.salesforce.multicloudj.sts.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.model.AssumeRoleWebIdentityRequest;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.GetAccessTokenRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.Iterator;
import java.util.List;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

class StsClientMetricsTest {
  // SLF4J discovers its provider through ServiceLoader the first time a logger is created. Bind
  // it before any test statically mocks ServiceLoader, otherwise that lookup returns null and
  // logging, including ClientMetrics initialization, fails for the rest of the JVM.
  @BeforeAll
  static void bindLoggingBeforeServiceLoaderIsMocked() {
    LoggerFactory.getILoggerFactory();
  }


  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String OPERATION_DURATION = "multicloudj.client.operation.duration";
  private static final AssumedRoleRequest REQUEST =
      AssumedRoleRequest.newBuilder().withRole("role").withSessionName("session").build();

  private static AbstractSts stsWithMetrics(boolean enabled) {
    AbstractSts sts = mock(AbstractSts.class);
    when(sts.getClientMetrics())
        .thenReturn(
            ClientMetrics.builder()
                .enabled(enabled)
                .sdkService("sts")
                .providerId("aws")
                .serviceId("checkout")
                .openTelemetry(otel.getOpenTelemetry())
                .build());
    return sts;
  }

  @Test
  void successfulOperationIsRecorded() {
    AbstractSts sts = stsWithMetrics(true);
    StsCredentials credentials = new StsCredentials("key", "secret", "token");
    when(sts.assumeRole(REQUEST)).thenReturn(credentials);

    StsCredentials returned = new StsClient(sts).getAssumeRoleCredentials(REQUEST);

    assertSame(credentials, returned);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("assumeRole", attributes.get(AttributeKey.stringKey("operation")));
    assertEquals("success", attributes.get(AttributeKey.stringKey("outcome")));
    assertEquals("checkout", attributes.get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void failureIsRecordedWithTheCategoryOfTheMappedException() {
    AbstractSts sts = stsWithMetrics(true);
    UnAuthorizedException mapped = new UnAuthorizedException("denied");
    when(sts.assumeRole(REQUEST)).thenThrow(new RuntimeException("native failure"));
    when(sts.mapException(any())).thenReturn(mapped);
    StsClient client = new StsClient(sts);

    UnAuthorizedException thrown =
        assertThrows(UnAuthorizedException.class, () -> client.getAssumeRoleCredentials(REQUEST));

    assertSame(mapped, thrown);
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("failure", attributes.get(AttributeKey.stringKey("outcome")));
    assertEquals("unauthorized", attributes.get(AttributeKey.stringKey("error_category")));
  }

  @Test
  void eachOperationIsRecordedUnderItsOwnName() {
    AbstractSts sts = stsWithMetrics(true);
    StsClient client = new StsClient(sts);

    client.getCallerIdentity();
    client.getAccessToken(GetAccessTokenRequest.newBuilder().build());
    client.getAssumeRoleWithWebIdentityCredentials(
        AssumeRoleWebIdentityRequest.builder().role("role").webIdentityToken("token").build());

    Set<String> operations =
        operationPoints().stream()
            .map(p -> p.getAttributes().get(AttributeKey.stringKey("operation")))
            .collect(Collectors.toSet());
    assertEquals(
        Set.of("getCallerIdentity", "getAccessToken", "assumeRoleWithWebIdentity"), operations);
  }

  @Test
  void builderMetricsSettingsReachTheProvider() {
    ServiceLoader<AbstractSts> serviceLoader = mock(ServiceLoader.class);
    Iterator<AbstractSts> providers =
        List.<AbstractSts>of(new TestConcreteAbstractSts()).iterator();
    when(serviceLoader.iterator()).thenReturn(providers);

    try (MockedStatic<ServiceLoader> loader = Mockito.mockStatic(ServiceLoader.class)) {
      loader.when(() -> ServiceLoader.load(AbstractSts.class)).thenReturn(serviceLoader);

      StsClient client =
          StsClient.builder("mockProviderId")
              .withRegion("us-west-2")
              .withMetricsEnabled(true)
              .withServiceId("checkout")
              .withOpenTelemetry(otel.getOpenTelemetry())
              .build();
      client.getCallerIdentity();
    }

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("getCallerIdentity", attributes.get(AttributeKey.stringKey("operation")));
    assertEquals("checkout", attributes.get(AttributeKey.stringKey("service_id")));
    assertEquals("sts", attributes.get(AttributeKey.stringKey("sdk_service")));
    assertEquals("mockProviderId", attributes.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("us-west-2", attributes.get(AttributeKey.stringKey("cloud.region")));
  }

  @Test
  void providerConstructedWithoutABuilderHasMetricsDisabled() {
    AbstractSts sts =
        mock(
            AbstractSts.class,
            withSettings().useConstructor("aws", "us-west-2").defaultAnswer(CALLS_REAL_METHODS));

    assertSame(ClientMetrics.disabled(), sts.getClientMetrics());
  }

  @Test
  void disabledMetricsRecordNothing() {
    AbstractSts sts = stsWithMetrics(false);

    new StsClient(sts).getAssumeRoleCredentials(REQUEST);

    assertTrue(otel.getMetrics().isEmpty());
  }

  private static List<HistogramPointData> operationPoints() {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(OPERATION_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points = operationPoints();
    assertEquals(1, points.size());
    return points.get(0);
  }
}
