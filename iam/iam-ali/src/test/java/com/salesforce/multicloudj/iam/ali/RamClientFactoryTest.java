package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.credentials.Client;
import com.aliyun.teaopenapi.models.Config;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class RamClientFactoryTest {

  private static final StsCredentials STATIC_CREDENTIALS =
      new StsCredentials("test-key-id", "test-key-secret", null);

  private static AliIam.Builder staticCredentialsBuilder() {
    return new AliIam.Builder()
        .withCredentialsOverrider(
            new CredentialsOverrider.Builder(CredentialsType.SESSION)
                .withSessionCredentials(STATIC_CREDENTIALS)
                .build());
  }

  @Test
  void defaultsToGlobalEndpointWithoutRegionOrEndpoint() {
    Config config = RamClientFactory.config(staticCredentialsBuilder());

    assertEquals("ram.aliyuncs.com", config.getEndpoint());
    assertNull(config.getRegionId());
    assertNull(config.getProtocol());
  }

  @Test
  void regionSetsRegionIdButNotEndpoint() {
    Config config = RamClientFactory.config(staticCredentialsBuilder().withRegion("cn-hangzhou"));

    assertEquals("cn-hangzhou", config.getRegionId());
    assertEquals("ram.aliyuncs.com", config.getEndpoint());
  }

  @Test
  void endpointSuppliesAuthorityAndScheme() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder().withEndpoint(URI.create("http://localhost:8080")));

    assertEquals("localhost:8080", config.getEndpoint());
    assertEquals("http", config.getProtocol());
  }

  @Test
  void endpointWithoutAuthorityIsRejected() {
    AliIam.Builder noHost = staticCredentialsBuilder().withEndpoint(URI.create("ram.aliyuncs.com"));
    AliIam.Builder emptyHost = staticCredentialsBuilder().withEndpoint(URI.create("http:///x"));

    assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(noHost));
    assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(emptyHost));
  }

  @Test
  void attemptTimeoutSetsConnectAndReadTimeouts() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder()
                .withRetryConfig(RetryConfig.builder().attemptTimeout(1500L).build()));

    assertEquals(1500, config.getConnectTimeout());
    assertEquals(1500, config.getReadTimeout());
  }

  @Test
  void attemptTimeoutIsCappedAtIntegerMax() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder()
                .withRetryConfig(RetryConfig.builder().attemptTimeout(Long.MAX_VALUE).build()));

    assertEquals(Integer.MAX_VALUE, config.getConnectTimeout());
    assertEquals(Integer.MAX_VALUE, config.getReadTimeout());
  }

  @Test
  void noAttemptTimeoutLeavesTimeoutsUnset() {
    Config withoutTimeout =
        RamClientFactory.config(
            staticCredentialsBuilder().withRetryConfig(RetryConfig.builder().build()));
    Config withoutRetryConfig = RamClientFactory.config(staticCredentialsBuilder());

    assertNull(withoutTimeout.getConnectTimeout());
    assertNull(withoutTimeout.getReadTimeout());
    assertNull(withoutRetryConfig.getConnectTimeout());
  }

  @Test
  void nullOverriderUsesDefaultCredentialChain() {
    Config config = RamClientFactory.config(new AliIam.Builder());

    assertInstanceOf(Client.class, config.getCredential());
    assertNull(config.getAccessKeyId());
  }

  @Test
  void overriderWithoutTypeUsesDefaultCredentialChain() {
    Config config =
        RamClientFactory.config(
            new AliIam.Builder()
                .withCredentialsOverrider(new CredentialsOverrider.Builder(null).build()));

    assertNotNull(config.getCredential());
    assertNull(config.getAccessKeyId());
  }

  @Test
  void staticSessionCredentialsWithoutTokenSetKeyAndSecretOnly() {
    Config config = RamClientFactory.config(staticCredentialsBuilder());

    assertEquals("test-key-id", config.getAccessKeyId());
    assertEquals("test-key-secret", config.getAccessKeySecret());
    assertNull(config.getSecurityToken());
    assertNull(config.getType());
    assertNull(config.getCredential());
  }

  @Test
  void staticSessionCredentialsWithTokenUseStsType() {
    Config config =
        RamClientFactory.config(
            new AliIam.Builder()
                .withCredentialsOverrider(
                    new CredentialsOverrider.Builder(CredentialsType.SESSION)
                        .withSessionCredentials(new StsCredentials("id", "secret", "token"))
                        .build()));

    assertEquals("token", config.getSecurityToken());
    assertEquals("sts", config.getType());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "  \t"})
  void blankSecurityTokenIsRejectedWithoutEchoingValues(String token) {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentials(new StsCredentials("id", "secret-value", token))
                    .build());

    InvalidArgumentException e =
        assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(builder));
    assertFalse(e.getMessage().contains("secret-value"));
  }

  @Test
  void sessionWithoutCredentialsIsRejected() {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION).build());

    assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(builder));
  }

  @Test
  void sessionWithBlankKeyOrSecretIsRejectedWithoutEchoingValues() {
    for (StsCredentials credentials :
        new StsCredentials[] {
          new StsCredentials(" ", "secret-value", null),
          new StsCredentials("id", "", null),
          new StsCredentials(null, null, "token-value")
        }) {
      AliIam.Builder builder =
          new AliIam.Builder()
              .withCredentialsOverrider(
                  new CredentialsOverrider.Builder(CredentialsType.SESSION)
                      .withSessionCredentials(credentials)
                      .build());
      InvalidArgumentException e =
          assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(builder));
      assertFalse(e.getMessage().contains("secret-value"));
      assertFalse(e.getMessage().contains("token-value"));
    }
  }

  @Test
  void sessionCredentialsSupplierIsUnsupported() {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentialsSupplier(() -> STATIC_CREDENTIALS)
                    .build());

    assertThrows(UnSupportedOperationException.class, () -> RamClientFactory.config(builder));
  }

  @ParameterizedTest
  @EnumSource(
      value = CredentialsType.class,
      names = {"SESSION"},
      mode = EnumSource.Mode.EXCLUDE)
  void everyNonSessionTypeIsUnsupportedAndNamed(CredentialsType type) {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(new CredentialsOverrider.Builder(type).build());

    UnSupportedOperationException e =
        assertThrows(UnSupportedOperationException.class, () -> RamClientFactory.config(builder));
    assertTrue(e.getMessage().contains(type.name()));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://user@localhost",
        "http://user:pw@localhost",
        "https://user:@ram.aliyuncs.com",
        "https://:pw@ram.aliyuncs.com"
      })
  void endpointWithUserInfoIsRejected(String uri) {
    AliIam.Builder builder = staticCredentialsBuilder().withEndpoint(URI.create(uri));

    InvalidArgumentException e =
        assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(builder));
    assertFalse(e.getMessage().contains("pw"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ftp://ram.aliyuncs.com", "ws://ram.aliyuncs.com", "file://host/x"})
  void endpointSchemeOtherThanHttpOrHttpsIsRejected(String uri) {
    AliIam.Builder builder = staticCredentialsBuilder().withEndpoint(URI.create(uri));

    assertThrows(InvalidArgumentException.class, () -> RamClientFactory.config(builder));
  }

  @ParameterizedTest
  @ValueSource(strings = {"HTTPS://ram.aliyuncs.com", "Https://ram.aliyuncs.com"})
  void uppercaseSchemeIsAcceptedAndNormalized(String uri) {
    Config config =
        RamClientFactory.config(staticCredentialsBuilder().withEndpoint(URI.create(uri)));

    assertEquals("https", config.getProtocol());
    assertEquals("ram.aliyuncs.com", config.getEndpoint());
  }

  @Test
  void httpEndpointIsAcceptedForAnyHost() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder().withEndpoint(URI.create("http://ram.aliyuncs.com")));

    assertEquals("http", config.getProtocol());
  }

  @Test
  void trailingDotHostIsAcceptedAsGiven() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder().withEndpoint(URI.create("https://ram.aliyuncs.com.")));

    assertEquals("ram.aliyuncs.com.", config.getEndpoint());
  }

  @Test
  void endpointPathQueryAndFragmentAreDropped() {
    Config config =
        RamClientFactory.config(
            staticCredentialsBuilder()
                .withEndpoint(URI.create("https://ram.aliyuncs.com:8443/p/q?x=1#f")));

    assertEquals("ram.aliyuncs.com:8443", config.getEndpoint());
    assertEquals("https", config.getProtocol());
  }

  @Test
  void createBuildsClientFromConfig() {
    assertNotNull(RamClientFactory.create(staticCredentialsBuilder()));
  }
}
