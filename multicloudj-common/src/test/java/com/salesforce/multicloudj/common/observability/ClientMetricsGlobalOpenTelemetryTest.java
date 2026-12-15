package com.salesforce.multicloudj.common.observability;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.util.Collection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Verifies how metrics built without an explicit OpenTelemetry instance use the global one. */
class ClientMetricsGlobalOpenTelemetryTest {

  @BeforeEach
  @AfterEach
  void resetGlobal() {
    GlobalOpenTelemetry.resetForTest();
  }

  @Test
  void clientBuiltBeforeTheApplicationRegistersOpenTelemetryRecordsOnceItIs() {
    ClientMetrics metrics = ClientMetrics.builder().enabled(true).sdkService("sts").build();

    metrics.recordOperation("assumeRole", () -> "before");
    assertFalse(GlobalOpenTelemetry.isSet(), "building and recording must not register a global");

    InMemoryMetricReader reader = InMemoryMetricReader.create();
    OpenTelemetrySdk sdk =
        OpenTelemetrySdk.builder()
            .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
            .build();
    assertDoesNotThrow(() -> GlobalOpenTelemetry.set(sdk));

    metrics.recordOperation("assumeRole", () -> "after");

    Collection<MetricData> exported = reader.collectAllMetrics();
    MetricData operation =
        exported.stream()
            .filter(m -> m.getName().equals(ClientMetrics.OPERATION_DURATION))
            .findFirst()
            .orElseThrow();
    assertEquals(1, operation.getHistogramData().getPoints().iterator().next().getCount());
    sdk.close();
  }
}
