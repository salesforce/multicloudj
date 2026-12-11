package com.salesforce.multicloudj.sts.ali;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.client.StsUtilities;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.SignedAuthRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class AliStsUtilitiesTest {

  private static StsUtilities mockStsUtilities;
  private static StsCredentials credentials;
  private static String region;

  @BeforeAll
  public static void setUp() {
    mockStsUtilities = Mockito.mock(StsUtilities.class);
    region = "cn-shanghai";
    credentials = new StsCredentials("testKeyId", "testSecret", "testToken");
  }

  @Test
  public void testAliStsInitialization() {
    AliStsUtilities utilities = new AliStsUtilities();
    Assertions.assertEquals("ali", utilities.getProviderId());
  }

  @Test
  void cloudNativeAuthSignedRequest() {
    String region = "cn-shanghai";
    String service = "sts";

    // the request object we want to sign
    HttpRequest fakeRequest =
        HttpRequest.newBuilder()
            .uri(URI.create("https://" + service + "." + region + ".aliyuncs.com"))
            .build();

    StsUtilities stsUtil =
        StsUtilities.builder("ali")
            .withRegion(region)
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentials(credentials)
                    .build())
            .build();

    SignedAuthRequest newSignedAuthRequest = stsUtil.newCloudNativeAuthSignedRequest(fakeRequest);
    Assertions.assertNotNull(newSignedAuthRequest.getRequest().headers());
    Assertions.assertTrue(newSignedAuthRequest.getRequest().uri().getQuery().contains("Signature"));
    Assertions.assertTrue(
        newSignedAuthRequest.getRequest().uri().getQuery().contains("SignatureNonce"));
    Assertions.assertEquals(
        credentials.getAccessKeyId(), newSignedAuthRequest.getCredentials().getAccessKeyId());
    Assertions.assertEquals(
        credentials.getAccessKeySecret(),
        newSignedAuthRequest.getCredentials().getAccessKeySecret());
    Assertions.assertEquals(
        credentials.getSecurityToken(), newSignedAuthRequest.getCredentials().getSecurityToken());
  }

  @Test
  void cloudNativeAuthSignedRequestWithNoCredentials() {
    String region = "cn-shanghai";
    String service = "sts";

    // the request object we want to sign
    HttpRequest fakeRequest =
        HttpRequest.newBuilder()
            .uri(URI.create("https://" + service + "." + region + ".aliyuncs.com"))
            .build();

    StsUtilities stsUtil = StsUtilities.builder("ali").withRegion(region).build();
    Assertions.assertThrows(
        UnAuthorizedException.class, () -> stsUtil.newCloudNativeAuthSignedRequest(fakeRequest));
  }

  @Test
  void endpointOverrideSetsSigningDomain() {
    StsUtilities stsUtil = endpointSigner("https://sts.cn-hangzhou.aliyuncs.com");

    SignedAuthRequest signed = stsUtil.newCloudNativeAuthSignedRequest(null);

    Assertions.assertEquals(
        "sts.cn-hangzhou.aliyuncs.com", URI.create(signed.getSignedIdentity()).getHost());
    Assertions.assertEquals("sts.cn-hangzhou.aliyuncs.com", signed.getRequest().uri().getHost());
  }

  @Test
  void endpointOverrideWithRootPathIsAccepted() {
    SignedAuthRequest signed =
        endpointSigner("https://sts.aliyuncs.com/").newCloudNativeAuthSignedRequest(null);

    Assertions.assertEquals("sts.aliyuncs.com", URI.create(signed.getSignedIdentity()).getHost());
  }

  @Test
  void stsEndpointHostsAreAccepted() {
    for (String endpoint :
        new String[] {
          "https://sts.aliyuncs.com",
          "https://sts.cn-hangzhou.aliyuncs.com",
          "https://sts-vpc.cn-hangzhou.aliyuncs.com",
          "https://STS.AP-SOUTHEAST-1.ALIYUNCS.COM"
        }) {
      Assertions.assertDoesNotThrow(() -> endpointSigner(endpoint), endpoint);
    }
  }

  @Test
  void nonStsEndpointHostIsRejectedAtBuild() {
    for (String endpoint :
        new String[] {
          "https://sts.example.com",
          "https://ecs.cn-hangzhou.aliyuncs.com",
          "https://sts.aliyuncs.com.evil.com",
          "https://evil.com"
        }) {
      InvalidArgumentException e =
          Assertions.assertThrows(
              InvalidArgumentException.class, () -> endpointSigner(endpoint), endpoint);
      Assertions.assertTrue(
          e.getMessage().contains("not an Alibaba Cloud STS endpoint"), e.getMessage());
    }
  }

  @Test
  void noEndpointKeepsRegionalDefault() {
    StsUtilities stsUtil = endpointSigner(null);

    SignedAuthRequest signed = stsUtil.newCloudNativeAuthSignedRequest(null);

    Assertions.assertEquals(
        "sts.cn-shanghai.aliyuncs.com", URI.create(signed.getSignedIdentity()).getHost());
  }

  @Test
  void endpointWithPathQueryFragmentOrHttpIsRejected() {
    for (String endpoint :
        new String[] {
          "https://sts.example.com/proxy",
          "https://sts.example.com/?a=b",
          "https://sts.example.com/#frag",
          "https://sts.example.com?a=b",
          "http://sts.example.com",
          "http://sts.example.com:443"
        }) {
      StsUtilities.StsUtilityBuilder builder = StsUtilities.builder("ali");
      Assertions.assertThrows(
          InvalidArgumentException.class,
          () -> builder.withEndpoint(URI.create(endpoint)),
          endpoint);
    }
  }

  private static StsUtilities supplierSigner(Supplier<StsCredentials> supplier) {
    return StsUtilities.builder("ali")
        .withRegion("cn-shanghai")
        .withCredentialsOverrider(
            new CredentialsOverrider.Builder(CredentialsType.SESSION)
                .withSessionCredentialsSupplier(supplier)
                .build())
        .build();
  }

  private static StsCredentials expiring(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plusSeconds(3600));
  }

  @Test
  void aSessionCredentialsSupplierSignsWithTheSuppliedCredentials() {
    StsUtilities stsUtil = supplierSigner(() -> expiring("supplierKey", "supplierSecret", "tok"));

    SignedAuthRequest signed = stsUtil.newCloudNativeAuthSignedRequest(null);

    Assertions.assertEquals("supplierKey", signed.getCredentials().getAccessKeyId());
    Assertions.assertEquals("supplierSecret", signed.getCredentials().getAccessKeySecret());
    Assertions.assertEquals("tok", signed.getCredentials().getSecurityToken());
    Assertions.assertTrue(signed.getRequest().uri().getQuery().contains("Signature"));
  }

  @Test
  void signingReusesTheSuppliedCredentialsUntilARefreshIsDue() {
    AtomicInteger calls = new AtomicInteger();
    StsUtilities stsUtil =
        supplierSigner(() -> expiring("key" + calls.incrementAndGet(), "secret", "tok"));

    stsUtil.newCloudNativeAuthSignedRequest(null);
    SignedAuthRequest second = stsUtil.newCloudNativeAuthSignedRequest(null);

    Assertions.assertEquals("key1", second.getCredentials().getAccessKeyId());
    Assertions.assertEquals(1, calls.get());
  }

  @Test
  void supplierCredentialsWithBlankFieldsAreRejectedInsteadOfSigned() {
    StsUtilities blankId = supplierSigner(() -> expiring(" ", "secret", "tok"));
    StsUtilities blankSecret = supplierSigner(() -> expiring("key", "", "tok"));
    StsUtilities missingToken = supplierSigner(() -> expiring("key", "secret", null));

    Assertions.assertThrows(
        UnAuthorizedException.class, () -> blankId.newCloudNativeAuthSignedRequest(null));
    Assertions.assertThrows(
        UnAuthorizedException.class, () -> blankSecret.newCloudNativeAuthSignedRequest(null));
    Assertions.assertThrows(
        UnAuthorizedException.class, () -> missingToken.newCloudNativeAuthSignedRequest(null));
  }

  @Test
  void supplierFailureReachesTheCallerUnchanged() {
    InvalidArgumentException failure = new InvalidArgumentException("bad issuer response");
    StsUtilities stsUtil =
        supplierSigner(
            () -> {
              throw failure;
            });

    Assertions.assertSame(
        failure,
        Assertions.assertThrows(
            InvalidArgumentException.class, () -> stsUtil.newCloudNativeAuthSignedRequest(null)));
  }

  private static StsUtilities endpointSigner(String endpoint) {
    StsUtilities.StsUtilityBuilder builder =
        StsUtilities.builder("ali")
            .withRegion("cn-shanghai")
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentials(credentials)
                    .build());
    if (endpoint != null) {
      builder.withEndpoint(URI.create(endpoint));
    }
    return builder.build();
  }

  @Test
  void theConstructedUtilitiesResolveTheSupplierCredentialsOnEverySigning() {
    AtomicInteger resolutions = new AtomicInteger();
    Supplier<StsCredentials> supplier =
        () ->
            new StsCredentials(
                "key" + resolutions.incrementAndGet(),
                "secret",
                "token",
                Instant.now().plusSeconds(3600));
    CredentialsOverrider overrider = Mockito.mock(CredentialsOverrider.class);
    Mockito.when(overrider.getType()).thenReturn(CredentialsType.SESSION);
    Mockito.when(overrider.getSessionCredentialsSupplier()).thenReturn(supplier);

    StsUtilities utilities =
        StsUtilities.builder("ali")
            .withRegion("cn-shanghai")
            .withCredentialsOverrider(overrider)
            .build();

    Assertions.assertEquals(0, resolutions.get());
    Assertions.assertEquals(
        "key1", utilities.newCloudNativeAuthSignedRequest(null).getCredentials().getAccessKeyId());
    Assertions.assertEquals(
        "key2", utilities.newCloudNativeAuthSignedRequest(null).getCredentials().getAccessKeyId());
    Assertions.assertEquals(2, resolutions.get());
  }
}
