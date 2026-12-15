package com.salesforce.multicloudj.pubsub.ali;

import com.salesforce.multicloudj.common.ali.SessionCredentialsValidator;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.util.function.Supplier;

/**
 * Resolves the session credentials supplier before an SMQ request is handed to the SDK.
 *
 * <p>The SMQ SDK logs a failure thrown by its credentials provider and sends the request without a
 * key, so the supplier's failure would otherwise reach the caller as an opaque authentication
 * rejection. Resolving the supplier first makes its failure, or credentials with a blank access
 * key id, access key secret or security token, the failure of the call itself, before any request
 * is sent. The supplier caches its credentials, so the SDK's later resolution during signing
 * normally returns the same credentials; a supplier whose credentials expire between the two
 * resolutions still fails closed through the service's rejection of the unsigned request.
 *
 * <p>Without a session credentials supplier (fixed credentials, the default credential chain, or
 * no override) there is nothing to resolve and {@link #verify()} does nothing.
 */
final class SmqCredentialsPreCheck {
  private static final SmqCredentialsPreCheck NONE = new SmqCredentialsPreCheck(null);

  private final Supplier<StsCredentials> credentialsSupplier;

  private SmqCredentialsPreCheck(Supplier<StsCredentials> credentialsSupplier) {
    this.credentialsSupplier = credentialsSupplier;
  }

  static SmqCredentialsPreCheck of(CredentialsOverrider overrider) {
    if (overrider == null
        || overrider.getType() != CredentialsType.SESSION
        || overrider.getSessionCredentialsSupplier() == null) {
      return NONE;
    }
    return new SmqCredentialsPreCheck(overrider.getSessionCredentialsSupplier());
  }

  /**
   * Resolves and validates the supplier's credentials.
   *
   * @throws UnAuthorizedException if a signing field is blank or missing
   */
  void verify() {
    if (credentialsSupplier != null) {
      SessionCredentialsValidator.requireSigningFields(credentialsSupplier.get());
    }
  }
}
