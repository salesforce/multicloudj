package com.salesforce.multicloudj.sts.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class StsClientTracingTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final AssumedRoleRequest REQUEST =
      AssumedRoleRequest.newBuilder().withRole("role").withSessionName("session").build();

  @Test
  void operationRunsInsideAnOperationSpan() {
    AbstractSts sts = mock(AbstractSts.class);
    when(sts.getProviderId()).thenReturn("aws");
    StsCredentials credentials = new StsCredentials("key", "secret", "token");
    when(sts.assumeRole(REQUEST)).thenReturn(credentials);

    StsCredentials returned =
        new StsClient(sts, TracingPolicy.CHILD_AND_ROOT).getAssumeRoleCredentials(REQUEST);

    assertSame(credentials, returned);
    SpanData span = onlySpan();
    assertEquals("sts.assumeRole", span.getName());
    assertEquals("sts", span.getAttributes().get(AttributeKey.stringKey("sdk_service")));
    assertEquals("aws", span.getAttributes().get(AttributeKey.stringKey("sdk_provider")));
  }

  @Test
  void spanRecordsTheMappedExceptionTheCallerReceives() {
    AbstractSts sts = mock(AbstractSts.class);
    when(sts.getProviderId()).thenReturn("aws");
    RuntimeException providerFailure = new RuntimeException("native failure");
    UnknownException mapped = new UnknownException("mapped");
    when(sts.assumeRole(REQUEST)).thenThrow(providerFailure);
    when(sts.mapException(any())).thenReturn(mapped);

    StsClient client = new StsClient(sts, TracingPolicy.CHILD_AND_ROOT);
    UnknownException thrown =
        assertThrows(UnknownException.class, () -> client.getAssumeRoleCredentials(REQUEST));

    assertSame(mapped, thrown);
    SpanData span = onlySpan();
    assertEquals(StatusCode.ERROR, span.getStatus().getStatusCode());
    assertEquals(
        UnknownException.class.getName(),
        span.getEvents().get(0).getAttributes().get(AttributeKey.stringKey("exception.type")));
  }

  @Test
  void disabledPolicyCreatesNoSpan() {
    AbstractSts sts = mock(AbstractSts.class);
    when(sts.getProviderId()).thenReturn("aws");

    new StsClient(sts, TracingPolicy.DISABLED).getAssumeRoleCredentials(REQUEST);

    assertTrue(otel.getSpans().isEmpty());
  }

  private static SpanData onlySpan() {
    List<SpanData> spans = otel.getSpans();
    assertEquals(1, spans.size());
    return spans.get(0);
  }
}
