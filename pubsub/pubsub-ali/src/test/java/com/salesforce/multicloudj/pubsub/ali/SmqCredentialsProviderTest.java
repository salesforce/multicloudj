package com.salesforce.multicloudj.pubsub.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.aliyuncs.auth.AlibabaCloudCredentials;
import com.aliyuncs.auth.AlibabaCloudCredentialsProvider;
import com.aliyuncs.auth.BasicSessionCredentials;
import com.aliyuncs.auth.StaticCredentialsProvider;
import com.aliyuncs.exceptions.ClientException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

public class SmqCredentialsProviderTest {

  private static CredentialsOverrider session(StsCredentials credentials) {
    return new CredentialsOverrider.Builder(CredentialsType.SESSION)
        .withSessionCredentials(credentials)
        .build();
  }

  @Test
  void nullOverriderReturnsNull() {
    assertNull(SmqCredentialsProvider.getCredentialsProvider(null));
  }

  @Test
  void nullTypeReturnsNull() {
    CredentialsOverrider overrider = new CredentialsOverrider.Builder(null).build();
    assertNull(SmqCredentialsProvider.getCredentialsProvider(overrider));
  }

  @Test
  void sessionMapsToStaticCredentialsProvider() throws Exception {
    AlibabaCloudCredentialsProvider provider =
        SmqCredentialsProvider.getCredentialsProvider(
            session(new StsCredentials("key", "secret", "token")));

    assertInstanceOf(StaticCredentialsProvider.class, provider);
    AlibabaCloudCredentials credentials = provider.getCredentials();
    assertEquals("key", credentials.getAccessKeyId());
    assertEquals("secret", credentials.getAccessKeySecret());
    assertInstanceOf(BasicSessionCredentials.class, credentials);
    assertEquals("token", ((BasicSessionCredentials) credentials).getSessionToken());
  }

  @Test
  void sessionValuesArePassedThroughWithoutValidation() throws Exception {
    // Blank/empty field values are not validated here; they are passed to the SDK, which
    // evaluates them at request time.
    AlibabaCloudCredentialsProvider provider =
        SmqCredentialsProvider.getCredentialsProvider(session(new StsCredentials("", "", "")));
    assertInstanceOf(StaticCredentialsProvider.class, provider);
    assertEquals("", provider.getCredentials().getAccessKeyId());
  }

  @Test
  void sessionWithoutCredentialsThrows() {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION).build();
    assertThrows(
        InvalidArgumentException.class,
        () -> SmqCredentialsProvider.getCredentialsProvider(overrider));
  }

  @Test
  void assumeRoleThrows() {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE)
            .withRole("acs:ram::123456:role/test-role")
            .withSessionName("test-session")
            .build();
    assertThrows(
        UnSupportedOperationException.class,
        () -> SmqCredentialsProvider.getCredentialsProvider(overrider));
  }

  @Test
  void assumeRoleWebIdentityThrows() {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE_WEB_IDENTITY).build();
    assertThrows(
        UnSupportedOperationException.class,
        () -> SmqCredentialsProvider.getCredentialsProvider(overrider));
  }

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  @Test
  void sessionWithASupplierServesTheSuppliedCredentials() throws ClientException {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(
                () -> expiring("key", "secret", "token"))
            .build();

    AlibabaCloudCredentialsProvider provider =
        SmqCredentialsProvider.getCredentialsProvider(overrider);

    assertInstanceOf(SupplierCredentialsProvider.class, provider);
    BasicSessionCredentials credentials = (BasicSessionCredentials) provider.getCredentials();
    assertEquals("key", credentials.getAccessKeyId());
    assertEquals("secret", credentials.getAccessKeySecret());
    assertEquals("token", credentials.getSessionToken());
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
            new SupplierCredentialsProvider(() -> expiring(" ", "secret", "token"))
                .getCredentials());
    assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", "", "token"))
                .getCredentials());
    assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", "secret", null))
                .getCredentials());
  }

  @Test
  void supplierFailureIsThrownFromTheProviderUnchanged() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    SupplierCredentialsProvider provider =
        new SupplierCredentialsProvider(
            () -> {
              throw failure;
            });

    assertSame(failure, assertThrows(UnAuthorizedException.class, provider::getCredentials));
  }

  @Test
  void supplierCredentialsProviderRejectsANullSupplier() {
    assertThrows(InvalidArgumentException.class, () -> new SupplierCredentialsProvider(null));
  }
}
