package com.salesforce.multicloudj.kms.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
  void servesTheSuppliedCredentials() {
    CredentialModel model = clientFor(() -> expiring("key", "secret", "token")).getCredential();

    assertEquals("key", model.getAccessKeyId());
    assertEquals("secret", model.getAccessKeySecret());
    assertEquals("token", model.getSecurityToken());
    assertEquals("sts", model.getType());
  }

  @Test
  void asksTheSupplierOnEveryRequest() {
    AtomicInteger calls = new AtomicInteger();
    Client client =
        clientFor(() -> expiring("key" + calls.incrementAndGet(), "secret", "token"));

    assertEquals("key1", client.getCredential().getAccessKeyId());
    assertEquals("key2", client.getCredential().getAccessKeyId());
  }

  @Test
  void rejectsBlankOrMissingSigningFields() {
    assertThrows(
        UnAuthorizedException.class,
        () -> clientFor(() -> expiring(" ", "secret", "token")).getCredential());
    assertThrows(
        UnAuthorizedException.class,
        () -> clientFor(() -> expiring("key", "", "token")).getCredential());
    assertThrows(
        UnAuthorizedException.class,
        () -> clientFor(() -> expiring("key", "secret", null)).getCredential());
  }

  @Test
  void supplierFailureReachesTheCallerUnchanged() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    Client client =
        clientFor(
            () -> {
              throw failure;
            });

    assertSame(failure, assertThrows(UnAuthorizedException.class, client::getCredential));
  }

  @Test
  void rejectsANullSupplier() {
    assertThrows(InvalidArgumentException.class, () -> new SupplierCredentialsProvider(null));
    assertThrows(
        InvalidArgumentException.class, () -> SupplierCredentialsProvider.credentialClient(null));
  }
}
