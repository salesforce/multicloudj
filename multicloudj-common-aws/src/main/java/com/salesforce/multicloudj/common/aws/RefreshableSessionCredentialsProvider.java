package com.salesforce.multicloudj.common.aws;

import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Instant;
import java.util.function.Supplier;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;

/**
 * An {@link AwsCredentialsProvider} that serves credentials from a supplier that applies the
 * refresh policy.
 *
 * <p>The AWS SDK resolves credentials on every API call and does not cache them for a plain {@link
 * AwsCredentialsProvider}, so this provider asks the supplier on every call. Caching, refresh
 * timing and failure handling are the supplier's responsibility.
 */
public class RefreshableSessionCredentialsProvider implements AwsCredentialsProvider {
  private final Supplier<StsCredentials> credentialsSupplier;

  public RefreshableSessionCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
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
