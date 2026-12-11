package com.salesforce.multicloudj.common.ali;

import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.StsCredentials;

/**
 * Checks the credentials that Alibaba Cloud request signing needs.
 *
 * <p>The refreshing supplier validates only the security token, while the Alibaba SDKs sign with
 * the access key id and access key secret as well. A request signed with a missing or blank value
 * would be sent unauthenticated or with a malformed signature, so every Alibaba adapter that
 * serves credentials from a supplier resolves them through this check and fails instead.
 *
 * <p>A result missing the access key id or secret has already been accepted by the refreshing
 * supplier, so it replaces the previous credentials: every request then fails with an {@code
 * UnAuthorizedException} naming the missing field until the supplier's next refresh. A supplier
 * must therefore return a non-blank access key id and secret as well as the security token.
 */
public final class SessionCredentialsValidator {

  private SessionCredentialsValidator() {}

  /**
   * Returns the credentials after checking that the access key id, access key secret and security
   * token are all non-blank.
   *
   * @param credentials the credentials returned by a refreshing supplier
   * @return the same credentials
   * @throws UnAuthorizedException naming the missing field, never its value
   */
  public static StsCredentials requireSigningFields(StsCredentials credentials) {
    if (credentials == null) {
      throw new UnAuthorizedException("The session credentials supplier returned no credentials");
    }
    requireNotBlank(credentials.getAccessKeyId(), "access key id");
    requireNotBlank(credentials.getAccessKeySecret(), "access key secret");
    requireNotBlank(credentials.getSecurityToken(), "security token");
    return credentials;
  }

  private static void requireNotBlank(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new UnAuthorizedException(
          "The session credentials supplier returned credentials with a blank or missing " + field);
    }
  }
}
