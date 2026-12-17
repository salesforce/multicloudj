package com.salesforce.multicloudj.dbcredentials.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.observability.OperationContext;
import com.salesforce.multicloudj.common.observability.TracingPolicy;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.Deadline;
import com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class DbCredentialsClientTest {
  /** ServiceLoader fixture implementing the same SPI as production providers. */
  public static class FixtureProvider extends AbstractDbCredentials {
    static final AtomicInteger instances = new AtomicInteger();
    static final AtomicInteger resolutions = new AtomicInteger();
    static ConnectionContext last;
    static RefreshMode mode;
    static boolean mappedInsideSpan;
    private final int instance = instances.incrementAndGet();

    public FixtureProvider() {
      this(new FixtureBuilder());
    }

    private FixtureProvider(FixtureBuilder builder) {
      super(builder);
    }

    @Override
    public String getProviderId() {
      return "fixture";
    }

    @Override
    protected DbCredentials doResolve(ConnectionContext target, RefreshMode requested) {
      resolutions.incrementAndGet();
      if ("deadline".equals(target.username())) {
        throw new DeadlineExceededException("private-response");
      }
      if ("busy".equals(target.username())) {
        throw new ResourceExhaustedException("private-response");
      }
      if ("expires".equals(target.username())) {
        while (!target.deadline().expired()) {
          Thread.yield();
        }
      }
      last = target;
      mode = requested;
      if ("fail".equals(target.username())) {
        throw new IllegalArgumentException("invalid authentication configuration");
      }
      return DbCredentials.builder()
          .username(target.username())
          .password("private-password")
          .version("instance-" + instance)
          .build();
    }

    @Override
    public SubstrateSdkException mapException(Throwable failure) {
      mappedInsideSpan = Span.current().isRecording();
      return ExceptionHandler.build(
          failure instanceof IllegalArgumentException
              ? InvalidArgumentException.class
              : UnknownException.class,
          failure);
    }

    @Override
    public FixtureBuilder builder() {
      return new FixtureBuilder();
    }

    public static final class FixtureBuilder
        extends AbstractDbCredentials.Builder<FixtureProvider, FixtureBuilder> {
      public FixtureBuilder() {
        providerId("fixture");
      }

      @Override
      public FixtureBuilder self() {
        return this;
      }

      @Override
      public FixtureProvider build() {
        return new FixtureProvider(this);
      }
    }
  }

  @Test
  void builderSelectsProviderAndTypedRequestsCarryRefreshStateAndRegion() {
    var first = DbCredentialsClient.builder("fixture").withRegion("configured-region").build();
    var request =
        GetDbCredentialsRequest.builder()
            .host("private-host")
            .port(6543)
            .username("private-user")
            .operationContext(OperationContext.builder().correlationId("request-1").build())
            .build();
    var credentials = first.getCredentials(request);
    assertThat(credentials.getUsername()).isEqualTo("private-user");
    assertThat(credentials.getPassword()).isEqualTo("private-password");
    assertThat(credentials.getExpiresAt()).isNull();
    assertThat(credentials.getVersion()).startsWith("instance-");
    assertThat(credentials.getCorrelationId()).isEqualTo("request-1");
    assertThat(FixtureProvider.last.hosts())
        .containsExactly(new ConnectionContext.Host("private-host", 6543));
    assertThat(FixtureProvider.last.option("region")).isEqualTo("configured-region");
    assertThat(FixtureProvider.mode).isEqualTo(RefreshMode.CACHED);
    first.refreshCredentials(request, credentials);
    assertThat(FixtureProvider.mode).isEqualTo(RefreshMode.FORCE_REFRESH);
    assertThat(FixtureProvider.last.previousCredentials()).isSameAs(credentials);
    var second = DbCredentialsClient.builder("fixture").build().getCredentials(request);
    assertThat(second.version()).isNotEqualTo(credentials.version());
    assertThat(request.toString()).doesNotContain("private-");
    assertThat(credentials.toString()).doesNotContain("private-");
    assertThatThrownBy(() -> request.getAuthenticationOptions().put("secretName", "changed"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> DbCredentialsClient.builder("missing").build())
        .isInstanceOf(InvalidArgumentException.class);
  }

  @Test
  void clientTracingHonorsPoliciesAndMapsFailuresInsideTheSpanWithoutCredentialAttributes() {
    var exporter = InMemorySpanExporter.create();
    GlobalOpenTelemetry.resetForTest();
    try (var tracer =
            SdkTracerProvider.builder()
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        var sdk = OpenTelemetrySdk.builder().setTracerProvider(tracer).build()) {
      GlobalOpenTelemetry.set(sdk);
      var request =
          GetDbCredentialsRequest.builder()
              .host("private-host")
              .username("private-user")
              .authenticationOptions(Map.of("secretName", "private-secret"))
              .operationContext(
                  OperationContext.builder()
                      .correlationId("request-2")
                      .tenantId("tenant")
                      .serviceId("caller")
                      .build())
              .build();
      DbCredentialsClient.builder("fixture")
          .withTracingPolicy(TracingPolicy.DISABLED)
          .build()
          .getCredentials(request);
      var joined =
          DbCredentialsClient.builder("fixture").withTracingPolicy(TracingPolicy.JOIN_ONLY).build();
      joined.getCredentials(request);
      assertThat(exporter.getFinishedSpanItems()).isEmpty();
      var parent = sdk.getTracer("application").spanBuilder("parent").startSpan();
      try (var scope = parent.makeCurrent()) {
        joined.getCredentials(request);
      } finally {
        parent.end();
      }
      var client =
          DbCredentialsClient.builder("fixture")
              .withTracingPolicy(TracingPolicy.CHILD_AND_ROOT)
              .build();
      assertThatThrownBy(() -> client.getCredentials(request.toBuilder().username("fail").build()))
          .isInstanceOf(InvalidArgumentException.class)
          .hasCauseInstanceOf(IllegalArgumentException.class);
      assertThat(FixtureProvider.mappedInsideSpan).isTrue();
      var previous = client.getCredentials(request);
      client.refreshCredentials(request, previous);
      assertThat(exporter.getFinishedSpanItems())
          .anySatisfy(
              span -> {
                assertThat(span.getName()).isEqualTo("dbcredentials.refreshCredentials");
                assertThat(span.getAttributes().get(AttributeKey.stringKey("sdk_service")))
                    .isEqualTo("dbcredentials");
                assertThat(span.getAttributes().get(AttributeKey.stringKey("sdk_provider")))
                    .isEqualTo("fixture");
                assertThat(span.getAttributes().get(AttributeKey.stringKey("correlation_id")))
                    .isEqualTo("request-2");
              });
      assertThat(exporter.getFinishedSpanItems())
          .anySatisfy(
              span -> assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR));
      assertThat(exporter.getFinishedSpanItems().toString()).doesNotContain("private-");
    } finally {
      GlobalOpenTelemetry.resetForTest();
    }
  }

  public static final class DuplicateOne extends FixtureProvider {
    @Override
    public String getProviderId() {
      return "duplicate";
    }
  }

  public static final class DuplicateTwo extends FixtureProvider {
    @Override
    public String getProviderId() {
      return "duplicate";
    }
  }

  @Test
  void rejectsInvalidAndAmbiguousConfigurationWithoutInvokingAProvider() {
    for (String provider : new String[] {null, "", " ", "missing", "duplicate"}) {
      assertThatThrownBy(() -> DbCredentialsClient.builder(provider).build())
          .isInstanceOf(InvalidArgumentException.class);
    }
    var client = DbCredentialsClient.builder("fixture").build();
    var request = GetDbCredentialsRequest.builder().host("host").username("account").build();
    var rejected = new DbCredentials("account", "password");
    int before = FixtureProvider.resolutions.get();
    assertThatThrownBy(() -> client.getCredentials(null))
        .isInstanceOf(InvalidArgumentException.class);
    assertThatThrownBy(() -> client.refreshCredentials(null, rejected))
        .isInstanceOf(InvalidArgumentException.class);
    assertThatThrownBy(() -> client.refreshCredentials(request, null))
        .isInstanceOf(InvalidArgumentException.class);
    assertThatThrownBy(() -> client.refreshCredentials(null, null))
        .isInstanceOf(InvalidArgumentException.class);
    assertThat(FixtureProvider.resolutions).hasValue(before);
  }

  @Test
  void propagatesDeadlineAndCapacityFailuresForBothOperations() throws InterruptedException {
    var client = DbCredentialsClient.builder("fixture").build();
    var request = GetDbCredentialsRequest.builder().host("host").username("account").build();
    var rejected = new DbCredentials("account", "password");
    var deadline = Deadline.afterMillis(1);
    new CountDownLatch(1).await(10, TimeUnit.MILLISECONDS);
    int before = FixtureProvider.resolutions.get();
    assertThatThrownBy(() -> client.getCredentials(request.toBuilder().deadline(deadline).build()))
        .isInstanceOf(DeadlineExceededException.class)
        .hasNoCause();
    assertThat(FixtureProvider.resolutions).hasValue(before);
    assertThatThrownBy(
            () ->
                client.refreshCredentials(request.toBuilder().deadline(deadline).build(), rejected))
        .isInstanceOf(DeadlineExceededException.class)
        .hasNoCause();
    for (boolean refresh : new boolean[] {false, true}) {
      for (String failure : new String[] {"busy", "deadline", "fail", "expires"}) {
        var failing =
            request.toBuilder()
                .username(failure)
                .deadline(Deadline.afterMillis(failure.equals("expires") ? 10 : 5000))
                .build();
        Class<? extends Throwable> expected =
            failure.equals("busy")
                ? ResourceExhaustedException.class
                : failure.equals("fail")
                    ? InvalidArgumentException.class
                    : DeadlineExceededException.class;
        assertThatThrownBy(
                () -> {
                  if (refresh) {
                    client.refreshCredentials(failing, rejected);
                  } else {
                    client.getCredentials(failing);
                  }
                })
            .isInstanceOf(expected);
      }
    }
  }
}
