package com.salesforce.multicloudj.dbcredentials.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

class GcpDbCredentialsTest {
  @Test
  void serviceDiscoveryAndBuilderDoNotResolveApplicationCredentials() {
    var providers =
        ServiceLoader.load(AbstractDbCredentials.class).stream()
            .map(ServiceLoader.Provider::get)
            .filter(provider -> "gcp".equals(provider.getProviderId()))
            .toList();
    assertEquals(1, providers.size());
    assertEquals("gcp", providers.get(0).getProviderId());
    assertInstanceOf(GcpDbCredentials.class, providers.get(0).builder().build());
  }

  @Test
  void mapsNativeAndNestedFailuresWithoutDiscardingDiagnosticCauses() {
    var provider = new GcpDbCredentials();
    var failures =
        java.util.Map.of(
            new IllegalArgumentException("invalid configuration"), InvalidArgumentException.class,
            new java.io.IOException("identity provider unavailable"),
                com.salesforce.multicloudj.common.exceptions.UnAuthorizedException.class,
            new GcpCredentialException(new java.io.IOException("identity exchange failed")),
                com.salesforce.multicloudj.common.exceptions.UnAuthorizedException.class,
            new IllegalStateException("unusable token"),
                com.salesforce.multicloudj.common.exceptions.UnknownException.class);
    failures.forEach(
        (failure, type) -> {
          var mapped = provider.mapException(failure);
          assertInstanceOf(type, mapped);
          org.junit.jupiter.api.Assertions.assertSame(failure, mapped.getCause());
        });
  }

  @Test
  void preservesExistingSdkExceptionsAndTheirRetryability() {
    var provider = new GcpDbCredentials();
    for (var failure :
        java.util.List.of(
            new com.salesforce.multicloudj.common.exceptions.UnAuthorizedException(
                "identity rejected"),
            new com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException(
                new java.io.IOException("busy"), false),
            new com.salesforce.multicloudj.common.exceptions.DeadlineExceededException(
                "deadline"))) {
      org.junit.jupiter.api.Assertions.assertSame(failure, provider.mapException(failure));
    }
  }

  @Test
  void missingDatabaseAccountFailsBeforeLoadingAdc() {
    var provider =
        new GcpDbCredentials(
            new GcpIamTokenProvider(
                () -> {
                  throw new AssertionError("ADC must not be loaded without an account");
                },
                java.time.Clock.systemUTC()));
    for (String user : new String[] {"", " "}) {
      var request =
          com.salesforce.multicloudj.dbcredentials.driver.GetDbCredentialsRequest.builder()
              .host("database")
              .username(user)
              .build();
      var context =
          com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext.forRequest(
              request, java.util.Map.of(), null);
      org.junit.jupiter.api.Assertions.assertThrows(
          IllegalArgumentException.class,
          () ->
              provider.resolve(
                  context, com.salesforce.multicloudj.dbcredentials.driver.RefreshMode.CACHED));
    }
  }
}
