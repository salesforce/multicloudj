package com.salesforce.multicloudj.iam.ali;

import com.aliyun.credentials.Client;
import com.aliyun.credentials.models.CredentialModel;
import com.aliyun.credentials.provider.AlibabaCloudCredentialsProvider;
import com.aliyun.credentials.utils.AuthConstant;
import com.salesforce.multicloudj.common.ali.SessionCredentialsValidator;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.util.function.Supplier;

/**
 * An Alibaba credentials provider that serves credentials from a refreshing session credentials
 * supplier.
 *
 * <p>The RAM client signs each request with the credential model of the {@link Client} in its
 * configuration and asks that client for it every time, without caching it. Wrapping this provider
 * in a {@link Client} therefore asks the supplier on every request; caching and refresh timing are
 * the supplier's responsibility. The supplier must return a non-blank access key id, access key
 * secret and security token: otherwise every request fails with an {@code UnAuthorizedException}
 * naming the missing field, before any request is sent, until the supplier's next refresh.
 */
class SupplierCredentialsProvider implements AlibabaCloudCredentialsProvider {
  private static final String PROVIDER_NAME = "session_credentials_supplier";

  private final Supplier<StsCredentials> credentialsSupplier;

  SupplierCredentialsProvider(Supplier<StsCredentials> credentialsSupplier) {
    if (credentialsSupplier == null) {
      throw new InvalidArgumentException("credentialsSupplier must not be null");
    }
    this.credentialsSupplier = credentialsSupplier;
  }

  /** Returns the credentials client the RAM client configuration takes in place of static keys. */
  static Client credentialClient(Supplier<StsCredentials> credentialsSupplier) {
    return new Client(new SupplierCredentialsProvider(credentialsSupplier));
  }

  @Override
  public CredentialModel getCredentials() {
    StsCredentials credentials =
        SessionCredentialsValidator.requireSigningFields(credentialsSupplier.get());
    return CredentialModel.builder()
        .accessKeyId(credentials.getAccessKeyId())
        .accessKeySecret(credentials.getAccessKeySecret())
        .securityToken(credentials.getSecurityToken())
        .type(AuthConstant.STS)
        .build();
  }

  @Override
  public String getProviderName() {
    return PROVIDER_NAME;
  }

  @Override
  public void close() {
    // The supplier holds no resources owned by this provider.
  }
}
