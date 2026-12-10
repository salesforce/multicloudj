package com.salesforce.multicloudj.common.aws;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

public class RefreshableSessionCredentialsProviderTest {

  private static StsCredentials credentials(String id, String secret, String token) {
    return new StsCredentials(id, secret, token, Instant.now().plus(Duration.ofHours(1)));
  }

  private static AwsCredentialsProvider providerFor(Supplier<StsCredentials> supplier) {
    CredentialsOverrider overrider =
        new CredentialsOverrider.Builder(CredentialsType.SESSION)
            .withSessionCredentialsSupplier(supplier)
            .build();
    return CredentialsProvider.getCredentialsProvider(overrider, Region.US_WEST_2);
  }

  @Test
  public void testTheConstructorRequiresASupplier() {
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new RefreshableSessionCredentialsProvider(null));

    RefreshableSessionCredentialsProvider provider =
        new RefreshableSessionCredentialsProvider(() -> credentials("key", "secret", "token"));
    Assertions.assertEquals("key", provider.resolveCredentials().accessKeyId());
  }

  @Test
  public void testTokenProducesSessionCredentials() {
    AwsCredentials credentials =
        providerFor(() -> credentials("key", "secret", "token")).resolveCredentials();

    AwsSessionCredentials session =
        Assertions.assertInstanceOf(AwsSessionCredentials.class, credentials);
    Assertions.assertEquals("key", session.accessKeyId());
    Assertions.assertEquals("secret", session.secretAccessKey());
    Assertions.assertEquals("token", session.sessionToken());
    Assertions.assertTrue(session.expirationTime().isPresent());
  }

  @Test
  public void testMissingTokenIsAFailedFetchAndNotBasicCredentials() {
    for (String token : new String[] {null, "", "  "}) {
      AwsCredentialsProvider provider =
          providerFor(() -> credentials("key", "secret", token));

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, provider::resolveCredentials);

      Assertions.assertTrue(thrown.getMessage().contains("security token"));
    }
  }

  @Test
  public void testBlankOrNullAccessKeyIdOrSecretIsRejectedWithoutEchoingValues() {
    StsCredentials[] unusable = {
      credentials(null, "secret-value", "token-value"),
      credentials("", "secret-value", "token-value"),
      credentials("  ", "secret-value", "token-value"),
      credentials("key-id-value", null, "token-value"),
      credentials("key-id-value", "", "token-value"),
      credentials("key-id-value", "  ", "token-value")
    };
    for (int i = 0; i < unusable.length; i++) {
      StsCredentials credentials = unusable[i];
      String field = i < 3 ? "access key id" : "access key secret";
      AwsCredentialsProvider provider = providerFor(() -> credentials);

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, provider::resolveCredentials);

      Assertions.assertFalse(thrown.isRetryable());
      Assertions.assertTrue(thrown.getMessage().contains(field), thrown.getMessage());
      Assertions.assertFalse(thrown.getMessage().contains("secret-value"));
      Assertions.assertFalse(thrown.getMessage().contains("key-id-value"));
      Assertions.assertFalse(thrown.getMessage().contains("token-value"));
    }
  }

  @Test
  public void testRequireSigningFieldsRejectsBlankValuesAndAcceptsCompleteCredentials() {
    StsCredentials complete = new StsCredentials("key", "secret", "token");
    Assertions.assertSame(
        complete, RefreshableSessionCredentialsProvider.requireSigningFields(complete));

    String[][] unusable = {
      {null, "secret", "token"}, {" ", "secret", "token"},
      {"key", null, "token"}, {"key", "", "token"},
      {"key", "secret", null}, {"key", "secret", "  "}
    };
    for (String[] values : unusable) {
      StsCredentials credentials = new StsCredentials(values[0], values[1], values[2]);

      UnAuthorizedException thrown =
          Assertions.assertThrows(
              UnAuthorizedException.class,
              () -> RefreshableSessionCredentialsProvider.requireSigningFields(credentials));

      Assertions.assertFalse(thrown.isRetryable());
    }
  }

  @Test
  public void testExpiryIsCarriedOntoSessionCredentials() {
    Instant expiration = Instant.now().plus(Duration.ofHours(2));

    AwsCredentials credentials =
        providerFor(() -> new StsCredentials("key", "secret", "token", expiration))
            .resolveCredentials();

    AwsSessionCredentials session =
        Assertions.assertInstanceOf(AwsSessionCredentials.class, credentials);
    Assertions.assertEquals(expiration, session.expirationTime().orElseThrow());
  }

  @Test
  public void testCachingIsLeftToTheRefreshingSupplier() {
    AtomicInteger calls = new AtomicInteger();
    AwsCredentialsProvider provider =
        providerFor(() -> credentials("key" + calls.incrementAndGet(), "secret", "token"));

    AwsCredentials first = provider.resolveCredentials();
    AwsCredentials second = provider.resolveCredentials();

    Assertions.assertEquals(1, calls.get());
    Assertions.assertEquals("key1", first.accessKeyId());
    Assertions.assertEquals("key1", second.accessKeyId());
  }

  @Test
  public void testFirstFetchFailurePropagatesAndIsNotRetriedImmediately() {
    AtomicInteger calls = new AtomicInteger();
    AwsCredentialsProvider provider =
        providerFor(
            () -> {
              if (calls.incrementAndGet() == 1) {
                throw new IllegalStateException("issuer unavailable");
              }
              return credentials("key", "secret", "token");
            });

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, provider::resolveCredentials);
    Assertions.assertTrue(thrown.isRetryable());
    Assertions.assertInstanceOf(IllegalStateException.class, thrown.getCause());

    UnknownException repeated =
        Assertions.assertThrows(UnknownException.class, provider::resolveCredentials);
    Assertions.assertSame(thrown, repeated);
    Assertions.assertEquals(1, calls.get());
  }

  @Test
  public void testAlreadyExpiredCredentialsAreRejectedAndNotRetriedImmediately() {
    AtomicInteger calls = new AtomicInteger();
    AwsCredentialsProvider provider =
        providerFor(
            () -> {
              calls.incrementAndGet();
              return new StsCredentials(
                  "key", "secret", "token", Instant.now().minus(Duration.ofMinutes(1)));
            });

    Assertions.assertThrows(UnAuthorizedException.class, provider::resolveCredentials);
    Assertions.assertThrows(UnAuthorizedException.class, provider::resolveCredentials);
    Assertions.assertEquals(1, calls.get());
  }

  @Test
  public void testSdkClientSignsEveryCallWithTheSuppliedCredentials() {
    AtomicInteger supplierCalls = new AtomicInteger();
    AtomicInteger resolveCalls = new AtomicInteger();
    AwsCredentialsProvider refreshable =
        providerFor(
            () -> {
              supplierCalls.incrementAndGet();
              return credentials("AKIDSUPPLIED", "secret", "supplied-token");
            });
    AwsCredentialsProvider counting =
        () -> {
          resolveCalls.incrementAndGet();
          return refreshable.resolveCredentials();
        };
    List<SdkHttpRequest> requests = new ArrayList<>();

    try (S3Client s3 =
        S3Client.builder()
            .region(Region.US_WEST_2)
            .credentialsProvider(counting)
            .httpClient(new RecordingHttpClient(requests))
            .build()) {
      s3.headBucket(b -> b.bucket("bucket"));
      s3.headBucket(b -> b.bucket("bucket"));
    }

    Assertions.assertEquals(2, requests.size());
    Assertions.assertEquals(2, resolveCalls.get());
    Assertions.assertEquals(1, supplierCalls.get());
    for (SdkHttpRequest request : requests) {
      String authorization = request.firstMatchingHeader("Authorization").orElseThrow();
      Assertions.assertTrue(authorization.contains("Credential=AKIDSUPPLIED/"), authorization);
      Assertions.assertEquals(
          "supplied-token", request.firstMatchingHeader("x-amz-security-token").orElseThrow());
    }
  }

  private static final class RecordingHttpClient implements SdkHttpClient {
    private final List<SdkHttpRequest> requests;

    private RecordingHttpClient(List<SdkHttpRequest> requests) {
      this.requests = requests;
    }

    @Override
    public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
      requests.add(request.httpRequest());
      return new ExecutableHttpRequest() {
        @Override
        public HttpExecuteResponse call() {
          return HttpExecuteResponse.builder()
              .response(SdkHttpResponse.builder().statusCode(200).build())
              .build();
        }

        @Override
        public void abort() {}
      };
    }

    @Override
    public void close() {}
  }
}
