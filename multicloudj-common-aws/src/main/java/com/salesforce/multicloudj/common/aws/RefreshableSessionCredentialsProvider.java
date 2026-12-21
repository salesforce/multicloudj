package com.salesforce.multicloudj.common.aws;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

/**
 * An {@link AwsCredentialsProvider} that serves credentials from a refreshing supplier, normally
 * the one returned by {@code CredentialsOverrider#getSessionCredentialsSupplier}.
 *
 * <p>The AWS SDK resolves credentials from a plain {@link AwsCredentialsProvider} on every request,
 * so this provider asks the refreshing supplier on every call. Caching, refresh timing and failure
 * handling are the refreshing supplier's responsibility.
 *
 * <p>AWS request signing needs a non-blank access key id, access key secret and security token,
 * and the refreshing supplier itself checks only the token. A result missing the id or the secret
 * is rejected by this provider, and each request that resolves it fails with an {@link
 * UnAuthorizedException} naming the missing field, until the refreshing supplier refreshes.
 */
public class RefreshableSessionCredentialsProvider implements AwsCredentialsProvider {
  private final Supplier<StsCredentials> credentialsSupplier;

  public RefreshableSessionCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
    if (credentialsSupplier == null) {
      throw new InvalidArgumentException("credentialsSupplier must not be null");
    }
    this.credentialsSupplier = credentialsSupplier;
  }

  @Override
  public AwsCredentials resolveCredentials() {
    StsCredentials credentials = requireSigningFields(credentialsSupplier.get());
    AwsSessionCredentials.Builder session =
        AwsSessionCredentials.builder()
            .accessKeyId(credentials.getAccessKeyId())
            .secretAccessKey(credentials.getAccessKeySecret())
            .sessionToken(credentials.getSecurityToken());
    Instant expiration = credentials.getExpiration();
    if (expiration != null) {
      session.expirationTime(expiration);
    }
    return session.build();
  }

  /**
   * Returns the credentials after checking that the access key id, access key secret and security
   * token that AWS request signing needs are all non-blank. The AWS SDK only rejects null values,
   * so blank values would otherwise be used to sign requests.
   *
   * @param credentials the credentials returned by a refreshing supplier; must not be null
   * @throws UnAuthorizedException naming the missing field, never its value
   */
  public static StsCredentials requireSigningFields(StsCredentials credentials) {
    requireNotBlank(credentials.getAccessKeyId(), "access key id");
    requireNotBlank(credentials.getAccessKeySecret(), "access key secret");
    requireNotBlank(credentials.getSecurityToken(), "security token");
    return credentials;
  }

  private static void requireNotBlank(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new UnAuthorizedException(
          "The refreshable session credentials supplier returned credentials without an " + field);
    }
  }
}
