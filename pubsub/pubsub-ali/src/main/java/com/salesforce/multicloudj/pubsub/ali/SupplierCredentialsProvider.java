package com.salesforce.multicloudj.pubsub.ali;

import com.aliyuncs.auth.AlibabaCloudCredentials;
import com.aliyuncs.auth.AlibabaCloudCredentialsProvider;
import com.aliyuncs.auth.BasicSessionCredentials;
import com.salesforce.multicloudj.common.ali.SessionCredentialsValidator;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.util.function.Supplier;

/**
 * An {@link AlibabaCloudCredentialsProvider} that serves credentials from a refreshing session
 * credentials supplier.
 *
 * <p>The SMQ SDK asks its provider for credentials every time it signs a request and does not
 * cache them, so this provider asks the supplier on every call; caching and refresh timing are the
 * supplier's responsibility. Credentials with a blank access key id, access key secret or security
 * token are rejected rather than signed.
 *
 * <p>The SMQ SDK does not propagate a failure thrown from {@link #getCredentials()}. It logs the
 * failure and signs the request with no key, so the request is still sent, carrying an {@code
 * Authorization} header with no access key id and no signature and no security token. The service
 * rejects such a request as unauthenticated. The SMQ publisher and subscription resolve the
 * supplier through {@link SmqCredentialsPreCheck} before each SDK call, so the supplier's failure
 * surfaces from the operation itself; only credentials that expire between that check and the
 * SDK's own resolution are rejected by the service. No other identity's credentials are ever used.
 */
class SupplierCredentialsProvider implements AlibabaCloudCredentialsProvider {
  private final Supplier<StsCredentials> credentialsSupplier;

  SupplierCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
    if (credentialsSupplier == null) {
      throw new InvalidArgumentException("credentialsSupplier must not be null");
    }
    this.credentialsSupplier = credentialsSupplier;
  }

  @Override
  public AlibabaCloudCredentials getCredentials() {
    StsCredentials credentials =
        SessionCredentialsValidator.requireSigningFields(credentialsSupplier.get());
    return new BasicSessionCredentials(
        credentials.getAccessKeyId(),
        credentials.getAccessKeySecret(),
        credentials.getSecurityToken());
  }
}
