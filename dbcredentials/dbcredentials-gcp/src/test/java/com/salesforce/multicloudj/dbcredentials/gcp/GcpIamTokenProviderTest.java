package com.salesforce.multicloudj.dbcredentials.gcp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.CredentialTestContexts;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.io.IOException;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class GcpIamTokenProviderTest {
  private final AtomicLong millis = new AtomicLong(System.currentTimeMillis());
  private final Clock clock =
      new Clock() {
        @Override
        public ZoneId getZone() {
          return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
          return this;
        }

        @Override
        public Instant instant() {
          return Instant.ofEpochMilli(millis.get());
        }
      };
  private final AtomicInteger loads = new AtomicInteger();
  private final TestCredentials credentials = new TestCredentials();

  private final class TestCredentials extends GoogleCredentials {
    final AtomicInteger refreshes = new AtomicInteger();
    List<String> scopes;
    boolean unknownExpiry;
    boolean blank;
    boolean expired;
    boolean fail;
    boolean sameValue;
    CountDownLatch entered;
    CountDownLatch release;

    @Override
    public GoogleCredentials createScoped(Collection<String> scopes) {
      this.scopes = List.copyOf(scopes);
      return this;
    }

    @Override
    public AccessToken refreshAccessToken() throws IOException {
      int generation = refreshes.incrementAndGet();
      if (fail) {
        throw new IOException("private credential path and token response");
      }
      if (entered != null) {
        entered.countDown();
      }
      if (release != null) {
        try {
          release.await();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new IOException("interrupted");
        }
      }
      return new AccessToken(
          blank ? "" : sameValue ? "fixture-cached-value" : "fixture-token-" + generation,
          unknownExpiry ? null : Date.from(clock.instant().plusSeconds(expired ? -1 : 3600)));
    }
  }

  private GcpDbCredentials transformer() {
    return new GcpDbCredentials(
        new GcpIamTokenProvider(
            () -> {
              loads.incrementAndGet();
              return credentials;
            },
            clock));
  }

  private ConnectionContext context(String engine, String user) throws SubstrateSdkException {
    return CredentialTestContexts.from("jdbc:" + engine + "://target/database?user=" + user, null);
  }

  @Test
  void lazyLoginScopeAndPortableTokenMetadataPreserveEveryConnectionsUsername() throws Exception {
    var transformer = transformer();
    assertThat(loads).hasValue(0);
    var first =
        transformer.resolve(context("postgresql", "service@project.iam"), RefreshMode.CACHED);
    assertThat(first.username()).isEqualTo("service@project.iam");
    assertThat(first.password()).isEqualTo("fixture-token-1");
    assertThat(first.expiresAt()).isEqualTo(clock.instant().plusSeconds(3600));
    var maria = transformer.resolve(context("mariadb", "service"), RefreshMode.CACHED);
    assertThat(maria.username()).isEqualTo("service");
    assertThat(maria.password()).isEqualTo(first.password());
    var other =
        transformer.resolve(
            CredentialTestContexts.from(
                "jdbc:postgresql://separate:6543/other?user=original"
                    + "&multicloudj.jdbc.authUser=override@project.iam",
                null),
            RefreshMode.CACHED);
    assertThat(other.username()).isEqualTo("override@project.iam");
    assertThat(other.password()).isEqualTo(first.password());
    assertThat(credentials.scopes).containsExactly(GcpIamTokenProvider.LOGIN_SCOPE);
    assertThat(credentials.refreshes).hasValue(1);
    assertThat(loads).hasValue(1);
    assertThat(first.toString()).doesNotContain("fixture-token", "service@");
  }

  @Test
  void refreshesNearExpiryAndCoalescesAuthenticationFailureGenerations() throws Exception {
    var transformer = transformer();
    ConnectionContext context = context("postgresql", "service@project.iam");
    var old = transformer.resolve(context, RefreshMode.CACHED);
    var fresh = transformer.resolve(context.withPrevious(old), RefreshMode.FORCE_REFRESH);
    assertThat(fresh.password()).isEqualTo("fixture-token-2");
    var late = transformer.resolve(context.withPrevious(old), RefreshMode.FORCE_REFRESH);
    assertThat(late.password()).isEqualTo(fresh.password());
    assertThat(credentials.refreshes).hasValue(2);
    millis.addAndGet(TimeUnit.SECONDS.toMillis(3550));
    assertThat(transformer.resolve(context, RefreshMode.CACHED).password())
        .isEqualTo("fixture-token-3");
    assertThat(credentials.refreshes).hasValue(3);
  }

  @Test
  void refreshedGenerationsCoalesceEvenWhenMetadataReturnsTheSameTokenString() throws Exception {
    credentials.sameValue = true;
    var transformer = transformer();
    var context = context("postgresql", "service@project.iam");
    var old = transformer.resolve(context, RefreshMode.CACHED);
    var fresh = transformer.resolve(context.withPrevious(old), RefreshMode.FORCE_REFRESH);
    var late = transformer.resolve(context.withPrevious(old), RefreshMode.FORCE_REFRESH);
    assertThat(fresh.password()).isEqualTo(old.password());
    assertThat(fresh.version()).isNotEqualTo(old.version());
    assertThat(late.version()).isEqualTo(fresh.version());
    assertThat(credentials.refreshes).hasValue(2);
  }

  @Test
  void unknownExpiryIsNotTreatedAsAnIndefinitelyReusableToken() throws Exception {
    credentials.unknownExpiry = true;
    var transformer = transformer();
    var context = context("mariadb", "service");
    assertThat(transformer.resolve(context, RefreshMode.CACHED).expiresAt()).isNull();
    assertThat(transformer.resolve(context, RefreshMode.CACHED).password())
        .isEqualTo("fixture-token-2");
    assertThat(credentials.refreshes).hasValue(2);
  }

  @Test
  void rejectsInvalidTokensAndPreservesAdcAndSdkFailures() throws Exception {
    for (String failure : List.of("blank", "expired", "sdk", "adc")) {
      credentials.blank = failure.equals("blank");
      credentials.expired = failure.equals("expired");
      credentials.fail = failure.equals("sdk");
      GcpIamTokenProvider provider =
          new GcpIamTokenProvider(
              () -> {
                if (failure.equals("adc")) {
                  throw new IOException("private path and credential data");
                }
                return credentials;
              },
              clock);
      assertThatThrownBy(
              () ->
                  provider.resolve(
                      context("postgresql", "service@project.iam"),
                      RefreshMode.FORCE_REFRESH,
                      "service@project.iam"))
          .satisfies(
              error -> {
                if (failure.equals("blank") || failure.equals("expired")) {
                  assertThat(error).isInstanceOf(IllegalStateException.class);
                } else {
                  assertThat(error)
                      .isInstanceOf(GcpCredentialException.class)
                      .hasCauseInstanceOf(IOException.class);
                  assertThat(new GcpDbCredentials().mapException(error).getCause()).isSameAs(error);
                }
              });
    }
  }

  @Test
  void concurrentAccountsShareRefreshWithoutSharingTheirDatabaseIdentity() throws Exception {
    var transformer = transformer();
    var workers = Executors.newFixedThreadPool(8);
    CountDownLatch start = new CountDownLatch(1);
    try {
      var results = new ArrayList<java.util.concurrent.Future<DbCredentials>>();
      for (int i = 0; i < 8; i++) {
        int account = i;
        results.add(
            workers.submit(
                () -> {
                  start.await();
                  return transformer.resolve(
                      context("postgresql", "account" + account + "@project.iam"),
                      RefreshMode.CACHED);
                }));
      }
      start.countDown();
      for (int i = 0; i < results.size(); i++) {
        var value = results.get(i).get(5, TimeUnit.SECONDS);
        assertThat(value.username()).isEqualTo("account" + i + "@project.iam");
        assertThat(value.password()).isEqualTo("fixture-token-1");
      }
      assertThat(credentials.refreshes).hasValue(1);
      assertThat(loads).hasValue(1);
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  void aWaitingAcquisitionHonorsItsOwnDeadline() throws Exception {
    credentials.entered = new CountDownLatch(1);
    credentials.release = new CountDownLatch(1);
    var transformer = transformer();
    var worker = Executors.newSingleThreadExecutor();
    try {
      var owner =
          worker.submit(
              () ->
                  transformer.resolve(
                      context("postgresql", "first@project.iam"), RefreshMode.CACHED));
      assertThat(credentials.entered.await(3, TimeUnit.SECONDS)).isTrue();
      ConnectionContext shortWait =
          CredentialTestContexts.from(
              "jdbc:postgresql://other/database?user=second@project.iam"
                  + "&multicloudj.jdbc.acquireTimeoutMs=30",
              null);
      assertThatThrownBy(() -> transformer.resolve(shortWait, RefreshMode.CACHED))
          .isInstanceOf(DeadlineExceededException.class);
      credentials.release.countDown();
      assertThat(owner.get(3, TimeUnit.SECONDS).username()).isEqualTo("first@project.iam");
    } finally {
      credentials.release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void serviceAccountOauthExchangeUsesOnlyLoginScopeAndRefreshes() throws Exception {
    AtomicInteger requests = new AtomicInteger();
    var transport =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            assertThat(method).isEqualTo("POST");
            assertThat(url).isEqualTo("https://oauth2.googleapis.com/token");
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() throws IOException {
                String body = getContentAsString();
                String assertion =
                    java.util.Arrays.stream(body.split("&"))
                        .filter(part -> part.startsWith("assertion="))
                        .map(
                            part ->
                                URLDecoder.decode(
                                    part.substring("assertion=".length()), StandardCharsets.UTF_8))
                        .findFirst()
                        .orElseThrow();
                String claims =
                    new String(
                        Base64.getUrlDecoder().decode(assertion.split("\\.")[1]),
                        StandardCharsets.UTF_8);
                assertThat(claims)
                    .contains("\"scope\":\"" + GcpIamTokenProvider.LOGIN_SCOPE + "\"")
                    .doesNotContain("cloud-platform", "sqlservice.admin");
                return new MockLowLevelHttpResponse()
                    .setStatusCode(200)
                    .setContentType("application/json")
                    .setContent(
                        "{\"access_token\":\"oauth-token-"
                            + requests.incrementAndGet()
                            + "\",\"expires_in\":3600,\"token_type\":\"Bearer\"}");
              }
            };
          }
        };
    var generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    GoogleCredentials serviceAccount =
        ServiceAccountCredentials.newBuilder()
            .setClientEmail("service@project.iam.gserviceaccount.com")
            .setProjectId("project")
            .setPrivateKey(generator.generateKeyPair().getPrivate())
            .setPrivateKeyId("fixture-key")
            .setTokenServerUri(URI.create("https://oauth2.googleapis.com/token"))
            .setHttpTransportFactory(() -> transport)
            .build();
    var provider =
        new GcpDbCredentials(new GcpIamTokenProvider(() -> serviceAccount, Clock.systemUTC()));
    var context = context("postgresql", "service@project.iam");
    var first = provider.resolve(context, RefreshMode.CACHED);
    assertThat(first.password()).isEqualTo("oauth-token-1");
    assertThat(provider.resolve(context, RefreshMode.CACHED).password())
        .isEqualTo(first.password());
    assertThat(provider.resolve(context.withPrevious(first), RefreshMode.FORCE_REFRESH).password())
        .isEqualTo("oauth-token-2");
    assertThat(requests).hasValue(2);
  }

  @Test
  void interruptedAcquisitionPreservesTheInterruptAndAllowsLaterRequests() throws Exception {
    var provider = transformer();
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(
              () -> provider.resolve(context("postgresql", "account"), RefreshMode.CACHED))
          .isInstanceOf(GcpCredentialException.class)
          .hasCauseInstanceOf(InterruptedException.class);
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(loads).hasValue(0);
    } finally {
      Thread.interrupted();
    }
    assertThat(provider.resolve(context("postgresql", "account"), RefreshMode.CACHED).password())
        .isEqualTo("fixture-token-1");
  }
}
