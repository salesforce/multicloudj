package com.salesforce.multicloudj.blob.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockStatic;

import com.salesforce.multicloudj.blob.driver.TestBlobStore;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.MockedStatic;

/** Verifies the operation metric a BucketClient records when built through its public builder. */
class BucketClientMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String OPERATION_DURATION = "multicloudj.client.operation.duration";

  private MockedStatic<ProviderSupplier> providerSupplier;

  @BeforeEach
  void setUp() {
    providerSupplier = mockStatic(ProviderSupplier.class);
    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test"))
        .thenAnswer(invocation -> TestBlobStore.newBuilder());
  }

  @AfterEach
  void tearDown() {
    providerSupplier.close();
  }

  @Test
  void builderMetricsSettingsApplyToTheOperationMetric() {
    BucketClient client =
        BucketClient.builder("test")
            .withBucket("bucket-1")
            .withRegion("us-east-1")
            .withMetricsEnabled(true)
            .withServiceId("billing")
            .withOpenTelemetry(otel.getOpenTelemetry())
            .build();

    client.getMetadata("key", null);

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("getMetadata", attributes.get(AttributeKey.stringKey("operation")));
    assertEquals("success", attributes.get(AttributeKey.stringKey("outcome")));
    assertEquals("billing", attributes.get(AttributeKey.stringKey("service_id")));
    assertEquals("blob", attributes.get(AttributeKey.stringKey("sdk_service")));
    assertEquals("test", attributes.get(AttributeKey.stringKey("sdk_provider")));
    assertEquals("us-east-1", attributes.get(AttributeKey.stringKey("cloud.region")));
  }

  @Test
  void perCallServiceIdOverridesTheBuilderServiceId() {
    BucketClient client =
        BucketClient.builder("test")
            .withBucket("bucket-1")
            .withMetricsEnabled(true)
            .withServiceId("billing")
            .withOpenTelemetry(otel.getOpenTelemetry())
            .build();

    client.getMetadata("key", null, OperationContext.builder().serviceId("search").build());

    assertEquals("search", onlyPoint().getAttributes().get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void metricsDisabledRecordsNothing() {
    BucketClient client =
        BucketClient.builder("test")
            .withBucket("bucket-1")
            .withMetricsEnabled(false)
            .withOpenTelemetry(otel.getOpenTelemetry())
            .build();

    client.getMetadata("key", null);

    assertTrue(points().isEmpty());
  }

  @Test
  void invalidServiceIdIsRejectedByTheBuilder() {
    BucketClient.BlobBuilder builder = BucketClient.builder("test").withBucket("bucket-1");

    assertThrows(InvalidArgumentException.class, () -> builder.withServiceId("not valid"));
  }

  private static List<HistogramPointData> points() {
    return otel.getMetrics().stream()
        .filter(m -> m.getName().equals(OPERATION_DURATION))
        .flatMap(m -> m.getHistogramData().getPoints().stream())
        .collect(Collectors.toList());
  }

  private static HistogramPointData onlyPoint() {
    List<HistogramPointData> points = points();
    assertEquals(1, points.size());
    return points.get(0);
  }
}
