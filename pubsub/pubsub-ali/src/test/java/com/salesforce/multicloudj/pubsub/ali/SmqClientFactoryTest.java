package com.salesforce.multicloudj.pubsub.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import com.aliyun.mns.client.CloudAccount;
import com.aliyun.mns.client.MNSClient;
import com.aliyun.mns.common.http.ClientConfiguration;
import com.aliyuncs.auth.AlibabaCloudCredentialsProvider;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

public class SmqClientFactoryTest {

  private static final URI ENDPOINT =
      URI.create("https://1234567890.mns.cn-shanghai.aliyuncs.com");

  private static CredentialsOverrider sessionOverrider() {
    return new CredentialsOverrider.Builder(CredentialsType.SESSION)
        .withSessionCredentials(new StsCredentials("key", "secret", "token"))
        .build();
  }

  @Test
  void nullEndpointThrows() {
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildCloudAccount(null, sessionOverrider(), null));
  }

  @Test
  void malformedEndpointsThrow() {
    // relative / hostless
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildCloudAccount(
            URI.create("not-an-absolute-endpoint"), sessionOverrider(), null));
    // unsupported scheme
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildCloudAccount(
            URI.create("ftp://account.mns.example.com"), sessionOverrider(), null));
    // path-bearing
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildCloudAccount(
            URI.create("https://account.mns.example.com/unexpected/path"), sessionOverrider(),
            null));
    // port above the valid TCP range (1-65535)
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildCloudAccount(
            URI.create("https://account.mns.example.com:70000"), sessionOverrider(), null));
  }

  @Test
  void nullOverriderUsesDefaultChain() {
    CloudAccount cloudAccount = SmqClientFactory.buildCloudAccount(ENDPOINT, null, null);
    assertNotNull(cloudAccount);
    assertEquals(ENDPOINT.toString(), cloudAccount.getAccountEndpoint());
  }

  @Test
  void unsupportedOverrideThrows() {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE)
            .withRole("acs:ram::123456:role/test-role")
            .withSessionName("test-session")
            .build();
    // ASSUME_ROLE is not supported yet -> fail fast rather than silently using ambient credentials.
    assertThrows(
        UnSupportedOperationException.class,
        () -> SmqClientFactory.buildCloudAccount(ENDPOINT, overrider, null));
  }

  @Test
  void buildCloudAccountUsesTheGivenEndpoint() {
    CloudAccount cloudAccount =
        SmqClientFactory.buildCloudAccount(ENDPOINT, sessionOverrider(), null);
    assertEquals(ENDPOINT.toString(), cloudAccount.getAccountEndpoint());
  }

  @Test
  void malformedProxiesThrow() {
    // hostless (URI parses "localhost" as scheme, "8888" as scheme-specific part -> null host)
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(URI.create("localhost:8888")));
    // missing port -> SMQ would silently skip the proxy
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(URI.create("http://proxy.example.com")));
    // https cannot be honored by the SDK (host:port only)
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(
            URI.create("https://proxy.example.com:8443")));
    // unsupported scheme
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(
            URI.create("ftp://proxy.example.com:3128")));
    // user-info is silently dropped by the SDK
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(
            URI.create("http://user:pass@proxy.example.com:8080")));
    // path is silently dropped by the SDK
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(
            URI.create("http://proxy.example.com:8080/path")));
    // port above the valid TCP range (1-65535)
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqClientFactory.buildClientConfiguration(
            URI.create("http://proxy.example.com:70000")));
  }

  @Test
  void buildClientConfigurationAppliesProxy() {
    ClientConfiguration config =
        SmqClientFactory.buildClientConfiguration(URI.create("http://localhost:8888"));
    assertEquals("localhost", config.getProxyHost());
    assertEquals(8888, config.getProxyPort());
  }

  @Test
  void buildClientConfigurationAcceptsMaxValidPort() {
    ClientConfiguration config =
        SmqClientFactory.buildClientConfiguration(URI.create("http://localhost:65535"));
    assertEquals(65535, config.getProxyPort());
  }

  @Test
  void buildClientConfigurationWithoutProxyLeavesHostUnset() {
    ClientConfiguration config = SmqClientFactory.buildClientConfiguration(null);
    assertNull(config.getProxyHost());
  }

  @Test
  void buildClientConfigurationWithoutRetryConfigKeepsSdkTimeouts() {
    ClientConfiguration sdkDefaults = new ClientConfiguration();
    ClientConfiguration config = SmqClientFactory.buildClientConfiguration(null, null);
    assertEquals(sdkDefaults.getConnectionTimeout(), config.getConnectionTimeout());
    assertEquals(sdkDefaults.getSocketTimeout(), config.getSocketTimeout());
    assertEquals(sdkDefaults.getMaxErrorRetry(), config.getMaxErrorRetry());
  }

  @Test
  void buildClientConfigurationAppliesAttemptTimeout() {
    RetryConfig retryConfig = RetryConfig.builder().attemptTimeout(2000L).build();
    ClientConfiguration config = SmqClientFactory.buildClientConfiguration(null, retryConfig);
    assertEquals(2000, config.getConnectionTimeout());
    assertEquals(2000, config.getSocketTimeout());
  }

  @Test
  void buildClientConfigurationIgnoresUnsupportedRetryFields() {
    ClientConfiguration sdkDefaults = new ClientConfiguration();
    RetryConfig retryConfig =
        RetryConfig.builder()
            .mode(RetryConfig.Mode.FIXED)
            .fixedDelayMillis(100)
            .maxAttempts(7)
            .totalTimeout(9000L)
            .build();
    ClientConfiguration config = SmqClientFactory.buildClientConfiguration(null, retryConfig);
    assertEquals(sdkDefaults.getMaxErrorRetry(), config.getMaxErrorRetry());
    assertEquals(sdkDefaults.getConnectionTimeout(), config.getConnectionTimeout());
    assertEquals(sdkDefaults.getSocketTimeout(), config.getSocketTimeout());
  }

  @Test
  void buildClientConfigurationCapsAttemptTimeoutAtIntMax() {
    RetryConfig retryConfig = RetryConfig.builder().attemptTimeout(Long.MAX_VALUE).build();
    ClientConfiguration config = SmqClientFactory.buildClientConfiguration(null, retryConfig);
    assertEquals(Integer.MAX_VALUE, config.getConnectionTimeout());
    assertEquals(Integer.MAX_VALUE, config.getSocketTimeout());
  }

  @Test
  void buildSmqClientReturnsClientForValidInputs() {
    MNSClient client = SmqClientFactory.buildSmqClient(ENDPOINT, sessionOverrider(), null);
    try {
      assertNotNull(client);
    } finally {
      client.close();
    }
  }

  @Test
  void theConstructedAccountResolvesTheSupplierCredentialsOnEveryRequest() throws Exception {
    AtomicInteger resolutions = new AtomicInteger();
    Supplier<StsCredentials> supplier =
        () ->
            new StsCredentials(
                "key" + resolutions.incrementAndGet(),
                "secret",
                "token",
                Instant.now().plusSeconds(3600));
    CredentialsOverrider overrider = mock(CredentialsOverrider.class);
    when(overrider.getType()).thenReturn(CredentialsType.SESSION);
    when(overrider.getSessionCredentialsSupplier()).thenReturn(supplier);
    AtomicReference<AlibabaCloudCredentialsProvider> passedToTheAccount = new AtomicReference<>();

    // The account keeps its credentials provider in a private field, so the provider handed to its
    // constructor is observed instead; the SDK asks it for credentials on every request.
    try (MockedConstruction<CloudAccount> constructed =
        mockConstruction(
            CloudAccount.class,
            (account, context) ->
                context.arguments().stream()
                    .filter(AlibabaCloudCredentialsProvider.class::isInstance)
                    .map(AlibabaCloudCredentialsProvider.class::cast)
                    .findFirst()
                    .ifPresent(passedToTheAccount::set))) {
      SmqClientFactory.buildCloudAccount(ENDPOINT, overrider, null);

      assertEquals(1, constructed.constructed().size());
      assertEquals(0, resolutions.get());
      assertEquals("key1", passedToTheAccount.get().getCredentials().getAccessKeyId());
      assertEquals("key2", passedToTheAccount.get().getCredentials().getAccessKeyId());
      assertEquals(2, resolutions.get());
    }
  }
}
