package com.salesforce.multicloudj.blob.ali;

import com.aliyun.sdk.service.oss2.credentials.Credentials;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.salesforce.multicloudj.common.ali.SessionCredentialsValidator;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.util.function.Supplier;

/**
 * A {@link CredentialsProvider} that serves credentials from a refreshing session credentials
 * supplier.
 *
 * <p>The OSS SDK asks its provider for credentials every time it signs a request, including when
 * it creates a presigned URL, and does not cache them. This provider therefore asks the supplier
 * on every call; caching and refresh timing are the supplier's responsibility. Credentials with a
 * blank access key id, access key secret or security token are rejected rather than signed.
 *
 * <p>For a request, the SDK wraps a failure thrown from {@link #getCredentials()} in its own
 * credentials-fetch exception with the original failure as the cause. When creating a presigned
 * URL the failure propagates unchanged.
 */
class SupplierCredentialsProvider implements CredentialsProvider {
  private final Supplier<StsCredentials> credentialsSupplier;

  SupplierCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
    if (credentialsSupplier == null) {
      throw new InvalidArgumentException("credentialsSupplier must not be null");
    }
    this.credentialsSupplier = credentialsSupplier;
  }

  @Override
  public Credentials getCredentials() {
    StsCredentials credentials =
        SessionCredentialsValidator.requireSigningFields(credentialsSupplier.get());
    return new Credentials(
        credentials.getAccessKeyId(),
        credentials.getAccessKeySecret(),
        credentials.getSecurityToken());
  }
}
