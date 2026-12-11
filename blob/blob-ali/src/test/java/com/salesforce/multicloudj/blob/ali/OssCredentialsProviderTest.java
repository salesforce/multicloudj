package com.salesforce.multicloudj.blob.ali;

import com.aliyun.sdk.service.oss2.credentials.Credentials;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class OssCredentialsProviderTest {

  @Test
  public void testSessionCredentialsProvider() {
    StsCredentials stsCredentials = new StsCredentials("key", "secret", "token");
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentials(stsCredentials)
            .build();
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(credentialsOverrider, "cn-shanghai");
    Assertions.assertNotNull(provider);
    Assertions.assertInstanceOf(StaticCredentialsProvider.class, provider);
    Assertions.assertEquals("key", provider.getCredentials().accessKeyId());
    Assertions.assertEquals("secret", provider.getCredentials().accessKeySecret());
    Assertions.assertEquals("token", provider.getCredentials().securityToken());
  }

  @Test
  public void testAssumeRoleCredentialsProvider() {
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE)
            .withRole("acs:ram::123456:role/test-role")
            .withSessionName("test-session")
            .withDurationSeconds(1800)
            .build();
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(credentialsOverrider, "cn-shanghai");
    Assertions.assertNotNull(provider);
    Assertions.assertInstanceOf(
        OssCredentialsProvider.AssumeRoleCredentialsProvider.class, provider);
  }

  private static CredentialsOverrider overriderWith(Supplier<StsCredentials> supplier) {
    return new CredentialsOverrider.Builder(CredentialsType.SESSION)
        .withSessionCredentialsSupplier(supplier)
        .build();
  }

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  @Test
  public void testSessionCredentialsSupplierServesCredentials() {
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(
            overriderWith(() -> expiring("key", "secret", "token")), "cn-shanghai");

    Assertions.assertInstanceOf(SupplierCredentialsProvider.class, provider);
    Credentials credentials = provider.getCredentials();
    Assertions.assertEquals("key", credentials.accessKeyId());
    Assertions.assertEquals("secret", credentials.accessKeySecret());
    Assertions.assertEquals("token", credentials.securityToken());
  }

  @Test
  public void testSupplierCredentialsAreResolvedOnEveryCall() {
    AtomicInteger calls = new AtomicInteger();
    CredentialsProvider provider =
        new SupplierCredentialsProvider(
            () -> expiring("key" + calls.incrementAndGet(), "secret", "token"));

    Assertions.assertEquals("key1", provider.getCredentials().accessKeyId());
    Assertions.assertEquals("key2", provider.getCredentials().accessKeyId());
  }

  @Test
  public void testSupplierCredentialsWithBlankFieldsAreRejected() {
    Assertions.assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring(" ", "secret", "token"))
                .getCredentials());
    Assertions.assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", "", "token")).getCredentials());
    Assertions.assertThrows(
        UnAuthorizedException.class,
        () ->
            new SupplierCredentialsProvider(() -> expiring("key", "secret", null))
                .getCredentials());
  }

  @Test
  public void testSupplierFailureReachesTheCallerUnchanged() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(
            overriderWith(
                () -> {
                  throw failure;
                }),
            "cn-shanghai");

    Assertions.assertSame(
        failure, Assertions.assertThrows(UnAuthorizedException.class, provider::getCredentials));
  }

  @Test
  public void testNullOverrider() {
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(null, "cn-shanghai");
    Assertions.assertNull(provider);
  }

  @Test
  public void testNullType() {
    CredentialsOverrider credentialsOverrider =
        new CredentialsOverrider.Builder(null).build();
    CredentialsProvider provider =
        OssCredentialsProvider.getCredentialsProvider(credentialsOverrider, "cn-shanghai");
    Assertions.assertNull(provider);
  }

  @Test
  public void testSupplierCredentialsProviderRejectsANullSupplier() {
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new SupplierCredentialsProvider(null));
  }
}
