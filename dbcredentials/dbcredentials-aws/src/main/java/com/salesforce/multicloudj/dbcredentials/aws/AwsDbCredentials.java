package com.salesforce.multicloudj.dbcredentials.aws;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.dbcredentials.driver.AbstractDbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.ConnectionContext;
import com.salesforce.multicloudj.dbcredentials.driver.DbCredentials;
import com.salesforce.multicloudj.dbcredentials.driver.RefreshMode;
import java.time.Instant;
import java.util.function.Function;
import software.amazon.awssdk.core.exception.SdkClientException;

/** Signs short-lived database credentials using the standard SDK identity and region chains. */
public final class AwsDbCredentials extends AbstractDbCredentials {
  private final Function<ConnectionContext, String> tokens;

  public AwsDbCredentials() {
    this(new Builder());
  }

  private AwsDbCredentials(Builder builder) {
    this(target -> AwsRdsIamTokenProvider.INSTANCE.token(target), builder);
  }

  AwsDbCredentials(Function<ConnectionContext, String> tokens) {
    this(tokens, new Builder());
  }

  private AwsDbCredentials(Function<ConnectionContext, String> tokens, Builder builder) {
    super(builder);
    this.tokens = tokens;
  }

  @Override
  public String getProviderId() {
    return "aws";
  }

  @Override
  protected DbCredentials doResolve(ConnectionContext target, RefreshMode mode) {
    String user = target.option("authUser") == null ? target.username() : target.option("authUser");
    return new DbCredentials(user, tokens.apply(target), Instant.now().plusSeconds(900), null);
  }

  @Override
  public SubstrateSdkException mapException(Throwable failure) {
    if (failure instanceof IllegalArgumentException || failure instanceof IllegalStateException) {
      return new InvalidArgumentException("Invalid database authentication configuration");
    }
    if (failure instanceof SdkClientException) {
      return new UnAuthorizedException("Database identity could not be resolved");
    }
    return new UnknownException("Database credential operation failed");
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  public static final class Builder
      extends AbstractDbCredentials.Builder<AwsDbCredentials, Builder> {
    public Builder() {
      providerId("aws");
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public AwsDbCredentials build() {
      return new AwsDbCredentials(this);
    }
  }
}
