package com.salesforce.multicloudj.blob.gcp;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageOptions;
import com.salesforce.multicloudj.common.gcp.GcpRequestMetricsHttpTransport;
import io.opentelemetry.api.OpenTelemetry;
import org.junit.jupiter.api.Test;

/** Verifies that the HTTP storage clients record request metrics only when metrics are enabled. */
class GcpBlobStoreMetricsTest {

  @Test
  void metricsEnabledInstrumentsTheHttpTransport() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withBucket("bucket")
                .withMetricsEnabled(true)
                .withOpenTelemetry(OpenTelemetry.noop());

    StorageOptions options = GcpBlobStore.Builder.buildStorageOptions(builder);

    HttpTransportOptions transport =
        assertInstanceOf(HttpTransportOptions.class, options.getTransportOptions());
    assertInstanceOf(
        GcpRequestMetricsHttpTransport.class, transport.getHttpTransportFactory().create());
  }

  @Test
  void metricsDisabledKeepsTheDefaultTransport() throws Exception {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder().withBucket("bucket").withMetricsEnabled(false);

    StorageOptions options = GcpBlobStore.Builder.buildStorageOptions(builder);

    HttpTransportOptions transport =
        assertInstanceOf(HttpTransportOptions.class, options.getTransportOptions());
    assertFalse(
        transport.getHttpTransportFactory().create() instanceof GcpRequestMetricsHttpTransport);
  }

  @Test
  void storeAndTransportShareOneMetricsInstance() {
    GcpBlobStore.Builder builder =
        (GcpBlobStore.Builder)
            new GcpBlobStore.Builder()
                .withBucket("bucket")
                .withMetricsEnabled(true)
                .withOpenTelemetry(OpenTelemetry.noop());

    assertSame(builder.getOrCreateClientMetrics(), builder.getOrCreateClientMetrics());
  }
}
