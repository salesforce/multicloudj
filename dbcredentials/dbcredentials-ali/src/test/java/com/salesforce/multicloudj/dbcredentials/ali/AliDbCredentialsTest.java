package com.salesforce.multicloudj.dbcredentials.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyun.kms20160120.Client;
import com.aliyun.kms20160120.models.GetSecretValueRequest;
import com.aliyun.kms20160120.models.GetSecretValueResponse;
import com.aliyun.kms20160120.models.GetSecretValueResponseBody;
import com.aliyun.tea.TeaException;
import com.aliyun.teautil.models.RuntimeOptions;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.dbcredentials.driver.CredentialTestContexts;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.time.Clock;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AliDbCredentialsTest {
  private GetSecretValueResponse response(String user, String password, String version) {
    return new GetSecretValueResponse()
        .setBody(
            new GetSecretValueResponseBody()
                .setSecretData(
                    "{\"AccountName\":\"" + user + "\",\"AccountPassword\":\"" + password + "\"}")
                .setVersionId(version));
  }

  @Test
  void retrievesCurrentVersionAndRefreshesRejectedAccountForBothEngines() throws Exception {
    for (String engine : new String[] {"postgresql", "mariadb"}) {
      var sdk = mock(Client.class);
      when(sdk.getSecretValueWithOptions(any(), any()))
          .thenAnswer(
              invocation -> {
                GetSecretValueRequest request = invocation.getArgument(0);
                RuntimeOptions runtime = invocation.getArgument(1);
                assertEquals("database-secret", request.getSecretName());
                assertEquals("ACSCurrent", request.getVersionStage());
                assertFalse(runtime.getAutoretry());
                assertTrue(runtime.getReadTimeout().intValue() <= 30000);
                return response("old-account", "old-password", "v1");
              });
      var provider =
          new AliDbCredentials(
              new AliConfiguration(key -> "cn-hangzhou"), ignored -> sdk, Clock.systemUTC());
      var target =
          CredentialTestContexts.from(
              "jdbc:" + engine + "://host/db?multicloudj.jdbc.secretName=database-secret", null);
      var first = provider.resolve(target, RefreshMode.CACHED);
      assertEquals("old-account", first.username());
      assertEquals("v1", first.version());
      assertSame(first, provider.resolve(target, RefreshMode.CACHED));
      doReturn(response("new-account", "new-password", "v2"))
          .when(sdk)
          .getSecretValueWithOptions(any(), any());
      var refreshed = provider.resolve(target.withPrevious(first), RefreshMode.FORCE_REFRESH);
      assertEquals("new-account", refreshed.username());
      assertEquals("new-password", refreshed.password());
      assertEquals("v2", refreshed.version());
      assertSame(
          refreshed, provider.resolve(target.withPrevious(first), RefreshMode.FORCE_REFRESH));
      verify(sdk, times(2)).getSecretValueWithOptions(any(), any());
    }
  }

  @Test
  void errorClassificationPreservesTheNativeFailureForDiagnostics() {
    var provider = new AliDbCredentials();
    var exception =
        new TeaException(
            Map.of(
                "code",
                "Forbidden.ResourceNotFound",
                "message",
                "private-password",
                "data",
                Map.of("secret", "private-secret")));
    var mapped = provider.mapException(exception);
    assertInstanceOf(ResourceNotFoundException.class, mapped);
    assertSame(exception, mapped.getCause());
    assertInstanceOf(
        InvalidArgumentException.class,
        provider.mapException(new IllegalArgumentException("private-secret")));
  }

  @Test
  void requiresSecretNameAndRejectsMalformedCredentialPayloads() throws Exception {
    var sdk = mock(Client.class);
    when(sdk.getSecretValueWithOptions(any(), any()))
        .thenReturn(
            new GetSecretValueResponse()
                .setBody(new GetSecretValueResponseBody().setSecretData("{}")));
    var provider =
        new AliDbCredentials(
            new AliConfiguration(key -> "cn-hangzhou"), ignored -> sdk, Clock.systemUTC());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            provider.resolve(
                CredentialTestContexts.from("jdbc:postgresql://host/db", null),
                RefreshMode.CACHED));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            provider.resolve(
                CredentialTestContexts.from(
                    "jdbc:postgresql://host/db?multicloudj.jdbc.secretName=secret", null),
                RefreshMode.CACHED));
  }

  @Test
  void transientServiceFailuresRetryWithinTheAcquisitionDeadline() throws Exception {
    var sdk = mock(Client.class);
    when(sdk.getSecretValueWithOptions(any(), any()))
        .thenThrow(new TeaException(Map.of("code", "Throttling", "message", "private-response")))
        .thenReturn(response("application", "password", "v1"));
    var provider =
        new AliDbCredentials(
            new AliConfiguration(
                key -> "ALIBABA_CLOUD_REGION_ID".equals(key) ? "cn-hangzhou" : null),
            ignored -> sdk,
            Clock.systemUTC());
    var target =
        CredentialTestContexts.from(
            "jdbc:postgresql://host/db?multicloudj.jdbc.secretName=secret"
                + "&multicloudj.jdbc.retryBackoffMs=0",
            null);
    assertEquals("application", provider.resolve(target, RefreshMode.CACHED).username());
    verify(sdk, times(2)).getSecretValueWithOptions(any(), any());
  }

  @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory;

  @Test
  void nativeCredentialsHonorConnectionOverridesAndAreReusedAcrossSecretFetches() throws Exception {
    var configuration =
        new AliConfiguration(
            Map.of(
                    "ALIBABA_CLOUD_REGION_ID",
                    "cn-hangzhou",
                    "ALIBABA_CLOUD_ROLE_ARN",
                    "environment-role",
                    "ALIBABA_CLOUD_OIDC_PROVIDER_ARN",
                    "environment-provider",
                    "ALIBABA_CLOUD_OIDC_TOKEN_FILE",
                    directory.resolve("token").toString())
                ::get);
    var request =
        com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest.builder()
            .host("host")
            .authenticationOptions(
                Map.of(
                    "roleArn",
                    "request-role",
                    "oidcProviderArn",
                    "request-provider",
                    "oidcTokenFile",
                    directory.resolve("request-token").toString(),
                    "roleSessionName",
                    "request-session"))
            .build();
    var selected =
        configuration.forConnection(
            com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext.forRequest(
                request, Map.of(), null));
    var configs = new java.util.ArrayList<com.aliyun.credentials.models.Config>();
    try (var construction =
        org.mockito.Mockito.mockConstruction(
            com.aliyun.credentials.Client.class,
            (client, context) ->
                configs.add((com.aliyun.credentials.models.Config) context.arguments().get(0)))) {
      var provider = new AliDbCredentials();
      var first = (IsolatedKmsClient) provider.createClient(selected);
      var second = (IsolatedKmsClient) provider.createClient(selected);
      assertEquals(1, construction.constructed().size());
      assertSame(construction.constructed().get(0), first._credential);
      assertSame(first._credential, second._credential);
      assertSame(first.transport(), second.transport());
      var nativeConfig = configs.get(0);
      assertEquals("oidc_role_arn", nativeConfig.getType());
      assertEquals("request-role", nativeConfig.getRoleArn());
      assertEquals("request-provider", nativeConfig.getOidcProviderArn());
      assertEquals(
          directory.resolve("request-token").toString(), nativeConfig.getOidcTokenFilePath());
      assertEquals("request-session", nativeConfig.getRoleSessionName());
    }
  }

  @Test
  void identityResourceCapacityIsReportedAsResourceExhaustion() {
    var provider =
        new AliDbCredentials(
            new AliConfiguration(key -> null),
            null,
            Clock.systemUTC(),
            ignored -> mock(com.aliyun.credentials.Client.class));
    java.util.function.IntFunction<AliConfiguration> identity =
        session ->
            new AliConfiguration(
                key ->
                    switch (key) {
                      case "ALIBABA_CLOUD_REGION_ID" -> "cn-hangzhou";
                      case "ALIBABA_CLOUD_ROLE_SESSION_NAME" -> "session-" + session;
                      default -> null;
                    });
    for (int session = 0; session < 128; session++) {
      provider.createClient(identity.apply(session));
    }
    var failure =
        assertThrows(RuntimeException.class, () -> provider.createClient(identity.apply(128)));
    assertInstanceOf(
        com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException.class,
        provider.mapException(failure));
  }

  private com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext target() {
    return CredentialTestContexts.from(
        "jdbc:postgresql://host/db?multicloudj.jdbc.secretName=secret"
            + "&multicloudj.jdbc.retryBackoffMs=0",
        null);
  }

  private AliDbCredentials provider(Client sdk) {
    return new AliDbCredentials(
        new AliConfiguration(key -> "ALIBABA_CLOUD_REGION_ID".equals(key) ? "cn-hangzhou" : null),
        ignored -> sdk,
        Clock.systemUTC());
  }

  @Test
  void honorsRotationExpiryAndRejectsAnExplicitlyDifferentAccount() throws Exception {
    var sdk = mock(Client.class);
    var reply = response("application", "password", "v1");
    reply.getBody().setNextRotationDate("2099-01-01T00:00:00Z");
    when(sdk.getSecretValueWithOptions(any(), any())).thenReturn(reply);
    var provider = provider(sdk);
    assertEquals(
        java.time.Instant.parse("2099-01-01T00:00:00Z"),
        provider.resolve(target(), RefreshMode.CACHED).expiresAt());
    var request =
        com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest.builder()
            .host("host")
            .authenticationOptions(Map.of("secretName", "secret", "authUser", "different"))
            .build();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            provider.resolve(
                com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext.forRequest(
                    request, Map.of(), null),
                RefreshMode.CACHED));
  }

  @Test
  void rejectsMissingAndNonStringCredentialFieldsAndMalformedJson() throws Exception {
    for (String payload :
        new String[] {
          "{}",
          "{\"AccountName\":7,\"AccountPassword\":\"pass\"}",
          "{\"AccountName\":\" \",\"AccountPassword\":\"pass\"}",
          "{\"AccountName\":\"account\",\"AccountPassword\":7}",
          "{\"AccountName\":\"account\",\"AccountPassword\":\"\"}",
          "invalid-json",
          "{\"AccountName\":\"account\",\"AccountPassword\":\"private-secret"
        }) {
      var sdk = mock(Client.class);
      when(sdk.getSecretValueWithOptions(any(), any()))
          .thenReturn(
              new GetSecretValueResponse()
                  .setBody(new GetSecretValueResponseBody().setSecretData(payload)));
      var provider = provider(sdk);
      var failure =
          assertThrows(
              RuntimeException.class, () -> provider.resolve(target(), RefreshMode.CACHED));
      var mapped = provider.mapException(failure);
      assertInstanceOf(InvalidArgumentException.class, mapped);
      for (Throwable cause = mapped; cause != null; cause = cause.getCause()) {
        assertFalse(String.valueOf(cause.getMessage()).contains("private-secret"));
      }
    }
    for (GetSecretValueResponse reply :
        new GetSecretValueResponse[] {
          new GetSecretValueResponse(),
          new GetSecretValueResponse().setBody(new GetSecretValueResponseBody())
        }) {
      var sdk = mock(Client.class);
      when(sdk.getSecretValueWithOptions(any(), any())).thenReturn(reply);
      assertThrows(
          IllegalArgumentException.class,
          () -> provider(sdk).resolve(target(), RefreshMode.CACHED));
    }
  }

  @Test
  void limitsTransientRetriesAndDoesNotRetryPermanentServiceErrors() throws Exception {
    for (String code :
        new String[] {
          "Throttling",
          "ServiceUnavailable",
          "InternalFailure",
          "ServerBusy",
          "Forbidden",
          "Unexpected"
        }) {
      var sdk = mock(Client.class);
      var nativeFailure = new TeaException(Map.of("code", code, "message", "private-response"));
      when(sdk.getSecretValueWithOptions(any(), any())).thenThrow(nativeFailure);
      assertSame(
          nativeFailure,
          assertThrows(
              TeaException.class, () -> provider(sdk).resolve(target(), RefreshMode.CACHED)));
      verify(sdk, times(code.equals("Forbidden") || code.equals("Unexpected") ? 1 : 3))
          .getSecretValueWithOptions(any(), any());
    }
    var sdk = mock(Client.class);
    when(sdk.getSecretValueWithOptions(any(), any()))
        .thenThrow(new java.io.IOException("private-response"));
    var provider = provider(sdk);
    var failure =
        assertThrows(RuntimeException.class, () -> provider.resolve(target(), RefreshMode.CACHED));
    assertSame(failure, provider.mapException(failure).getCause());
    assertInstanceOf(java.io.IOException.class, failure.getCause());
    verify(sdk, times(3)).getSecretValueWithOptions(any(), any());
  }

  @Test
  void interruptionStopsRetriesAndPreservesTheInterruptFlag() throws Exception {
    var sdk = mock(Client.class);
    when(sdk.getSecretValueWithOptions(any(), any()))
        .thenThrow(new java.io.IOException("transient"));
    Thread.currentThread().interrupt();
    try {
      assertThrows(
          RuntimeException.class, () -> provider(sdk).resolve(target(), RefreshMode.CACHED));
      assertTrue(Thread.currentThread().isInterrupted());
      verify(sdk).getSecretValueWithOptions(any(), any());
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  void mapsNativeServiceFailuresAndPreservesTheirCause() {
    var provider = new AliDbCredentials();
    for (String code :
        new String[] {
          "SecretNotFound",
          "Forbidden.Access",
          "Unauthorized",
          "Throttling",
          "ServiceUnavailable",
          "Unexpected"
        }) {
      var failure = new TeaException(Map.of("code", code, "message", "service error"));
      var mapped = provider.mapException(failure);
      Class<?> expected =
          switch (code) {
            case "SecretNotFound" -> ResourceNotFoundException.class;
            case "Forbidden.Access", "Unauthorized" ->
                com.salesforce.multicloudj.common.exceptions.UnAuthorizedException.class;
            case "Throttling", "ServiceUnavailable" ->
                com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException.class;
            default -> com.salesforce.multicloudj.common.exceptions.UnknownException.class;
          };
      assertTrue(expected.isInstance(mapped));
      assertSame(failure, mapped.getCause());
    }
    assertInstanceOf(
        com.salesforce.multicloudj.common.exceptions.DeadlineExceededException.class,
        provider.mapException(
            new com.salesforce.multicloudj.common.exceptions.DeadlineExceededException(
                "private-secret")));
  }

  @Test
  void validatesEndpointAndRegionBeforeSendingCredentials() {
    var provider = new AliDbCredentials();
    for (String endpoint :
        new String[] {
          "http://unsafe", "https://user@host", "https://host?secret=value", "https:/missing-host"
        }) {
      var settings = endpointConfiguration(endpoint, null);
      assertThrows(IllegalArgumentException.class, () -> provider.createClient(settings));
    }
    var configured = provider.builder().withRegion("invalid/region").build();
    assertEquals("ali", configured.getProviderId());
    assertThrows(
        IllegalArgumentException.class, () -> configured.resolve(target(), RefreshMode.CACHED));
    assertThrows(
        IllegalArgumentException.class, () -> provider.resolve(target(), RefreshMode.CACHED));
  }

  @Test
  void createsAnInstanceTransportWithCustomHttpsEndpointAndProxy() throws Exception {
    var settings = endpointConfiguration("https://kms.example:8443", "http://127.0.0.1:8080");
    var client = (IsolatedKmsClient) new AliDbCredentials().createClient(settings);
    assertEquals("kms.example:8443", client._endpoint);
    assertEquals(java.net.http.HttpClient.Redirect.NEVER, client.transport().followRedirects());
    assertEquals(
        new java.net.InetSocketAddress("127.0.0.1", 8080),
        client
            .transport()
            .proxy()
            .orElseThrow()
            .select(java.net.URI.create("https://kms.example"))
            .get(0)
            .address());
  }

  private AliConfiguration endpointConfiguration(String endpoint, String proxy) {
    var options = new java.util.HashMap<String, String>();
    options.put("endpoint", endpoint);
    if (proxy != null) {
      options.put("proxyEndpoint", proxy);
    }
    var request =
        com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest.builder()
            .host("host")
            .authenticationOptions(options)
            .build();
    return new AliConfiguration(Map.of("ALIBABA_CLOUD_REGION_ID", "cn-hangzhou")::get)
        .forConnection(
            com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext.forRequest(
                request, Map.of(), null));
  }

  @Test
  void classifiesNestedNativeFailuresAndRetainsTheirDiagnosticChain() {
    var provider = new AliDbCredentials();
    var nativeFailure =
        new TeaException(Map.of("code", "SecretNotFound", "message", "missing secret"));
    var wrapper = new IllegalStateException("SDK call failed", nativeFailure);
    var mapped = provider.mapException(wrapper);
    assertInstanceOf(ResourceNotFoundException.class, mapped);
    assertSame(wrapper, mapped.getCause());
    assertSame(nativeFailure, mapped.getCause().getCause());
    var identityFailure =
        new com.aliyun.credentials.exception.CredentialException(
            "OIDC exchange failed", new java.io.IOException("connection refused"));
    var identity = provider.mapException(identityFailure);
    assertInstanceOf(
        com.salesforce.multicloudj.common.exceptions.UnAuthorizedException.class, identity);
    assertSame(identityFailure, identity.getCause());
    var incomplete =
        new AliConfiguration(
            Map.of(
                    "ALIBABA_CLOUD_REGION_ID",
                    "cn-hangzhou",
                    "ALIBABA_CLOUD_OIDC_TOKEN_FILE",
                    directory.resolve("token").toString())
                ::get);
    assertThrows(
        IllegalArgumentException.class, () -> AliDbCredentials.createCredentials(incomplete));
  }
}
