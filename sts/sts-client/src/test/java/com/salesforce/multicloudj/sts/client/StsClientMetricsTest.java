package com.salesforce.multicloudj.sts.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class StsClientMetricsTest {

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
  void disabledMetricsRecordNothing() {
    AbstractSts sts = stsWithMetrics(false);

    new StsClient(sts).getAssumeRoleCredentials(REQUEST);

    assertTrue(otel.getMetrics().isEmpty());
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points =
        otel.getMetrics().stream()
            .filter(m -> m.getName().equals(OPERATION_DURATION))
            .flatMap(m -> m.getHistogramData().getPoints().stream())
            .collect(Collectors.toList());
    assertEquals(1, points.size());
    return points.get(0);
  }
}
