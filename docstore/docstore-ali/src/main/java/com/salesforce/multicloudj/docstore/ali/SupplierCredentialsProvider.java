package com.salesforce.multicloudj.docstore.ali;

import com.alicloud.openservices.tablestore.core.auth.CredentialsProvider;
import com.alicloud.openservices.tablestore.core.auth.DefaultCredentials;
import com.alicloud.openservices.tablestore.core.auth.ServiceCredentials;
import com.salesforce.multicloudj.common.ali.SessionCredentialsValidator;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.util.function.Supplier;

/**
 * A Tablestore {@link CredentialsProvider} that serves credentials from a refreshing session
 * credentials supplier.
 *
 * <p>The Tablestore SDK asks its provider for credentials every time it sends a request and does
 * not cache them, so this provider asks the supplier on every call; caching and refresh timing are
 * the supplier's responsibility. A failure, including credentials with a blank access key id,
 * access key secret or security token, is thrown from the call that needed the credentials, before
 * any request is sent.
 */
class SupplierCredentialsProvider implements CredentialsProvider {
  private final Supplier<StsCredentials> credentialsSupplier;

  SupplierCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
    if (credentialsSupplier == null) {
      throw new InvalidArgumentException("credentialsSupplier must not be null");
    }
    this.credentialsSupplier = credentialsSupplier;
  }

  /** Required by the interface; the supplier owns the credentials, so they are never replaced. */
  @Override
  public void setCredentials(ServiceCredentials credentials) {
    throw new UnSupportedOperationException(
        "Credentials served by a session credentials supplier cannot be replaced");
  }

  @Override
  public ServiceCredentials getCredentials() {
    StsCredentials credentials =
        SessionCredentialsValidator.requireSigningFields(credentialsSupplier.get());
    return new DefaultCredentials(
        credentials.getAccessKeyId(),
        credentials.getAccessKeySecret(),
        credentials.getSecurityToken());
  }
}
