package com.salesforce.multicloudj.dbcredentials.gcp;

import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;

/** Login-scoped ADC tokens preserve the database account selected for each connection. */
@AutoService(AbstractDbCredentials.class)
public final class GcpDbCredentials extends AbstractDbCredentials {
  private final GcpIamTokenProvider tokens;

  public GcpDbCredentials() {
    this(new Builder());
  }

  private GcpDbCredentials(Builder builder) {
    this(new GcpIamTokenProvider(), builder);
  }

  GcpDbCredentials(GcpIamTokenProvider tokens) {
    this(tokens, new Builder());
  }

  private GcpDbCredentials(GcpIamTokenProvider tokens, Builder builder) {
    super(builder);
    this.tokens = tokens;
  }

  @Override
  public String getProviderId() {
    return "gcp";
  }

  @Override
  protected DbCredentials doResolve(ConnectionContext target, RefreshMode mode) {
    String user = target.option("authUser") == null ? target.username() : target.option("authUser");
    if (user == null || user.isBlank()) {
      throw new IllegalArgumentException("An IAM database account is required");
    }
    return tokens.resolve(target, mode, user);
  }

  @Override
  public SubstrateSdkException mapException(Throwable failure) {
    return com.salesforce.multicloudj.common.exceptions.ExceptionHandler.build(
        ErrorCodeMapping.getException(failure), failure);
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  public static final class Builder
      extends AbstractDbCredentials.Builder<GcpDbCredentials, Builder> {
    public Builder() {
      providerId("gcp");
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public GcpDbCredentials build() {
      return new GcpDbCredentials(this);
    }
  }
}
