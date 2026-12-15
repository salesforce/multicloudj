package com.salesforce.multicloudj.blob.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.salesforce.multicloudj.blob.driver.AbstractBlobStore;
import com.salesforce.multicloudj.blob.driver.ObjectRetentionConfig;
import com.salesforce.multicloudj.blob.driver.TestBlobStore;
import com.salesforce.multicloudj.blob.driver.UploadRequest;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.OperationContext;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

/** Verifies the operation metric a BucketClient records when built through its public builder. */
class BucketClientMetricsTest {

  @RegisterExtension static final OpenTelemetryExtension otel = OpenTelemetryExtension.create();

  private static final String OPERATION_DURATION = "multicloudj.client.operation.duration";

  private MockedStatic<ProviderSupplier> providerSupplier;
  private AbstractBlobStore mockStore;

  @BeforeEach
  void setUp() {
    providerSupplier = mockStatic(ProviderSupplier.class);
    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("test"))
        .thenAnswer(invocation -> TestBlobStore.newBuilder());

    // A mocked store lets tests see the request the client hands to the provider.
    mockStore = mock(AbstractBlobStore.class);
    when(mockStore.getProviderId()).thenReturn("mocked");
    when(mockStore.getServiceId()).thenReturn("billing");
    when(mockStore.getClientMetrics())
        .thenReturn(
            ClientMetrics.builder()
                .enabled(true)
                .sdkService("blob")
                .providerId("mocked")
                .serviceId("billing")
                .openTelemetry(otel.getOpenTelemetry())
                .build());
    when(mockStore.mapException(any())).thenReturn(new UnknownException("mapped"));
    AbstractBlobStore.Builder<?, ?> mockBuilder = mock(AbstractBlobStore.Builder.class);
    when(mockBuilder.build()).thenReturn(mockStore);
    providerSupplier
        .when(() -> ProviderSupplier.findProviderBuilder("mocked"))
        .thenReturn(mockBuilder);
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

  @Test
  void clientServiceIdIsNotPassedToTheProviderSoNoMetadataIsStamped() {
    BucketClient client = BucketClient.builder("mocked").withBucket("bucket-1").build();

    client.upload(UploadRequest.builder().withKey("key").build(), new byte[0]);

    ArgumentCaptor<UploadRequest> sent = ArgumentCaptor.forClass(UploadRequest.class);
    verify(mockStore).upload(sent.capture(), any(byte[].class));
    OperationContext context = sent.getValue().getOperationContext();
    assertNull(context == null ? null : context.getServiceId());
    assertEquals("billing", onlyPoint().getAttributes().get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void perCallServiceIdIsPassedToTheProvider() {
    BucketClient client = BucketClient.builder("mocked").withBucket("bucket-1").build();
    UploadRequest request =
        UploadRequest.builder()
            .withKey("key")
            .withOperationContext(OperationContext.builder().serviceId("search").build())
            .build();

    client.upload(request, new byte[0]);

    ArgumentCaptor<UploadRequest> sent = ArgumentCaptor.forClass(UploadRequest.class);
    verify(mockStore).upload(sent.capture(), any(byte[].class));
    assertEquals("search", sent.getValue().getOperationContext().getServiceId());
    assertEquals("search", onlyPoint().getAttributes().get(AttributeKey.stringKey("service_id")));
  }

  @Test
  void retentionUpdateWithAConfigIsRecorded() {
    BucketClient client = BucketClient.builder("mocked").withBucket("bucket-1").build();
    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder().retainUntilDate(Instant.now().plusSeconds(60)).build();

    client.updateObjectRetention("key", null, config);

    verify(mockStore).updateObjectRetention(eq("key"), eq(null), eq(config));
    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("updateObjectRetention", attributes.get(AttributeKey.stringKey("operation")));
    assertEquals("success", attributes.get(AttributeKey.stringKey("outcome")));
  }

  @Test
  void failedRetentionUpdateWithAConfigIsRecordedAndMapped() {
    BucketClient client = BucketClient.builder("mocked").withBucket("bucket-1").build();
    ObjectRetentionConfig config =
        ObjectRetentionConfig.builder().retainUntilDate(Instant.now().plusSeconds(60)).build();
    doThrow(new IllegalStateException("native failure"))
        .when(mockStore)
        .updateObjectRetention("key", null, config);

    assertThrows(UnknownException.class, () -> client.updateObjectRetention("key", null, config));

    Attributes attributes = onlyPoint().getAttributes();
    assertEquals("updateObjectRetention", attributes.get(AttributeKey.stringKey("operation")));
    assertEquals("failure", attributes.get(AttributeKey.stringKey("outcome")));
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
