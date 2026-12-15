package com.salesforce.multicloudj.docstore.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.alicloud.openservices.tablestore.core.auth.CredentialsProvider;
import com.alicloud.openservices.tablestore.core.auth.DefaultCredentials;
import com.alicloud.openservices.tablestore.core.auth.ServiceCredentials;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TableStoreCredentialsProviderTest {

  private static final String REGION = "cn-shanghai";

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  @Test
  void aSessionCredentialsSupplierServesCredentials() {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(() -> expiring("key", "secret", "token"))
            .build();

    CredentialsProvider provider =
        TableStoreCredentialsProvider.getCredentialsProvider(overrider, REGION);

    assertInstanceOf(SupplierCredentialsProvider.class, provider);
    ServiceCredentials credentials = provider.getCredentials();
    assertEquals("key", credentials.getAccessKeyId());
    assertEquals("secret", credentials.getAccessKeySecret());
    assertEquals("token", credentials.getSecurityToken());
  }

  @Test
  void supplierCredentialsAreResolvedOnEveryCall() {
    AtomicInteger calls = new AtomicInteger();
    SupplierCredentialsProvider provider =
        new SupplierCredentialsProvider(
            () -> expiring("key" + calls.incrementAndGet(), "secret", "token"));

    assertEquals("key1", provider.getCredentials().getAccessKeyId());
    assertEquals("key2", provider.getCredentials().getAccessKeyId());
  }

  @Test
  void supplierCredentialsWithBlankFieldsAreRejected() {
    assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("", "secret", "token"))
                .getCredentials());
    assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", " ", "token")).getCredentials());
    assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", "secret", null))
                .getCredentials());
  }

  @Test
  void supplierFailureReachesTheCallerUnchanged() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(
                () -> {
                  throw failure;
                })
            .build();
    CredentialsProvider provider =
        TableStoreCredentialsProvider.getCredentialsProvider(overrider, REGION);

    assertSame(failure, assertThrows(UnAuthorizedException.class, provider::getCredentials));
  }

  @Test
  void supplierCredentialsCannotBeReplacedThroughTheClient() {
    SupplierCredentialsProvider provider =
        new SupplierCredentialsProvider(() -> expiring("key", "secret", "token"));

    assertThrows(
        UnSupportedOperationException.class,
        () -> provider.setCredentials(new DefaultCredentials("other", "other", "other")));
    assertEquals("key", provider.getCredentials().getAccessKeyId());
  }

  @Test
  void supplierCredentialsProviderRejectsANullSupplier() {
    assertThrows(InvalidArgumentException.class, () -> new SupplierCredentialsProvider(null));
  }
}
