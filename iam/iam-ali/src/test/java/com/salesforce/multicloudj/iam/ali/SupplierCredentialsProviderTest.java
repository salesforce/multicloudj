package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.credentials.Client;
import com.aliyun.credentials.models.CredentialModel;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class SupplierCredentialsProviderTest {

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  private static Client clientFor(Supplier<StsCredentials> supplier) {
    return SupplierCredentialsProvider.credentialClient(supplier);
  }

  @Test
  void servesTheSuppliedCredentialsAsStsType() {
    CredentialModel model = clientFor(() -> expiring("key", "secret", "token")).getCredential();

    assertEquals("key", model.getAccessKeyId());
    assertEquals("secret", model.getAccessKeySecret());
    assertEquals("token", model.getSecurityToken());
    assertEquals("sts", model.getType());
  }

  @Test
  void asksTheSupplierOnEveryRequestAndPicksUpRefreshedValues() {
    AtomicInteger calls = new AtomicInteger();
    Client client = clientFor(() -> expiring("key" + calls.incrementAndGet(), "s", "t"));

    assertEquals(0, calls.get());
    assertEquals("key1", client.getCredential().getAccessKeyId());
    assertEquals("key2", client.getCredential().getAccessKeyId());
    assertEquals(2, calls.get());
  }

  @Test
  void providerNameIdentifiesTheSupplier() {
    assertEquals(
        "session_credentials_supplier",
        new SupplierCredentialsProvider(() -> expiring("k", "s", "t")).getProviderName());
  }

  @Test
  void blankOrMissingSigningFieldsFailClosedNamingTheFieldNotItsValue() {
    UnAuthorizedException id =
        assertThrows(
            UnAuthorizedException.class,
            () -> clientFor(() -> expiring(" ", "secret-value", "token-value")).getCredential());
    UnAuthorizedException secret =
        assertThrows(
            UnAuthorizedException.class,
            () -> clientFor(() -> expiring("key-value", "", "token-value")).getCredential());
    UnAuthorizedException token =
        assertThrows(
            UnAuthorizedException.class,
            () -> clientFor(() -> expiring("key-value", "secret-value", null)).getCredential());

    assertTrue(id.getMessage().contains("access key id"));
    assertTrue(secret.getMessage().contains("access key secret"));
    assertTrue(token.getMessage().contains("security token"));
    for (UnAuthorizedException e : new UnAuthorizedException[] {id, secret, token}) {
      assertFalse(e.getMessage().contains("-value"));
    }
  }

  @Test
  void blankTokenIsRejectedToo() {
    assertThrows(
        UnAuthorizedException.class,
        () -> clientFor(() -> expiring("key", "secret", "  ")).getCredential());
  }

  @Test
  void nullCredentialsFromTheSupplierAreRejected() {
    assertThrows(UnAuthorizedException.class, () -> clientFor(() -> null).getCredential());
  }

  @Test
  void supplierFailureReachesTheCallerAsTheSameInstanceWithNoFallback() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    Client client =
        clientFor(
            () -> {
              throw failure;
            });

    assertSame(failure, assertThrows(UnAuthorizedException.class, client::getCredential));
    assertSame(failure, assertThrows(UnAuthorizedException.class, client::getCredential));
  }

  @Test
  void aNullSupplierIsRejected() {
    assertThrows(InvalidArgumentException.class, () -> new SupplierCredentialsProvider(null));
    assertThrows(
        InvalidArgumentException.class, () -> SupplierCredentialsProvider.credentialClient(null));
  }
}
