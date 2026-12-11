package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.tea.TeaException;
import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.ali.AliConstants;
import com.salesforce.multicloudj.common.ali.AliRetryClassifier;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import com.salesforce.multicloudj.iam.model.AttachInlinePolicyRequest;
import com.salesforce.multicloudj.iam.model.CreateIdentityRequest;
import com.salesforce.multicloudj.iam.model.DeleteIdentityRequest;
import com.salesforce.multicloudj.iam.model.GetAttachedPoliciesRequest;
import com.salesforce.multicloudj.iam.model.GetIdentityRequest;
import com.salesforce.multicloudj.iam.model.GetInlinePolicyDetailsRequest;
import com.salesforce.multicloudj.iam.model.RemovePolicyRequest;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.List;
import org.apache.commons.lang3.StringUtils;

/** Alibaba Cloud implementation of identity and access management, backed by the RAM client. */
@AutoService(AbstractIam.class)
public class AliIam extends AbstractIam {

  private static final int MAX_CAUSE_DEPTH = 8;

  /** Throttling is transient whatever HTTP status the service attaches to it. */
  private static final String THROTTLING_PREFIX = "Throttling";

  private final Client ramClient;
  private final RamGateway gateway;

  /** Constructor used by ServiceLoader; the instance is only good for {@link #builder()}. */
  public AliIam() {
    super(new Builder());
    this.ramClient = null;
    this.gateway = null;
  }

  public AliIam(Builder builder) {
    super(builder);
    this.ramClient =
        builder.ramClient != null ? builder.ramClient : RamClientFactory.create(builder);
    this.gateway = new RamGateway(ramClient);
  }

  Client getRamClient() {
    return ramClient;
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  @Override
  public SubstrateSdkException mapException(Throwable t) {
    if (t instanceof SubstrateSdkException) {
      return (SubstrateSdkException) t;
    }
    TeaException tea = ErrorCodeMapping.findTeaException(t);
    Boolean retryableHint = null;
    if (tea != null) {
      retryableHint =
          RamErrorCodes.startsWith(tea, THROTTLING_PREFIX)
              ? Boolean.TRUE
              : AliRetryClassifier.classifyByStatusCode(tea.getStatusCode());
    } else if (hasTransportTimeout(t)) {
      retryableHint = Boolean.TRUE;
    }
    return ExceptionHandler.build(ErrorCodeMapping.getException(t), t, retryableHint);
  }

  /**
   * Connect and read timeouts are retryable. A failure without a RAM error code is already
   * retryable by default, so this only makes the rule explicit.
   */
  private static boolean hasTransportTimeout(Throwable throwable) {
    Throwable current = throwable;
    for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (current instanceof SocketTimeoutException || current instanceof ConnectException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  /** The RAM client holds no closeable resources; HTTP connections are pooled process-wide. */
  @Override
  public void close() {}

  @Override
  protected String doCreateIdentity(CreateIdentityRequest request) {
    throw notYetImplemented("createIdentity");
  }

  @Override
  protected void doAttachInlinePolicy(AttachInlinePolicyRequest request) {
    throw notYetImplemented("attachInlinePolicy");
  }

  @Override
  protected String doGetInlinePolicyDetails(GetInlinePolicyDetailsRequest request) {
    throw notYetImplemented("getInlinePolicyDetails");
  }

  @Override
  protected List<String> doGetAttachedPolicies(GetAttachedPoliciesRequest request) {
    throw notYetImplemented("getAttachedPolicies");
  }

  @Override
  protected void doRemovePolicy(RemovePolicyRequest request) {
    throw notYetImplemented("removePolicy");
  }

  @Override
  protected void doDeleteIdentity(DeleteIdentityRequest request) {
    gateway.deleteRole(InputValidator.validateRoleName(request.getIdentityName()));
  }

  @Override
  protected String doGetIdentity(GetIdentityRequest request) {
    String roleName = InputValidator.validateRoleName(request.getIdentityName());
    String arn = gateway.getRole(roleName).getArn();
    if (StringUtils.isBlank(arn)) {
      throw new UnknownException("RAM returned a role without an ARN");
    }
    return arn;
  }

  private static UnSupportedOperationException notYetImplemented(String operation) {
    return new UnSupportedOperationException(operation + " is not yet implemented");
  }

  /**
   * Builder for {@link AliIam}. A null credentials overrider, or one with a null credentials type,
   * uses the ambient default credential chain; static session credentials are the only explicit
   * credentials supported.
   */
  public static class Builder extends AbstractIam.Builder<AliIam, Builder> {
    private Client ramClient;

    public Builder() {
      providerId(AliConstants.PROVIDER_ID);
    }

    /**
     * Supplies a preconfigured RAM client, which takes precedence over region, endpoint,
     * credentials and retry settings.
     *
     * @param ramClient the client to use
     * @return An instance of self
     */
    public Builder withRamClient(Client ramClient) {
      this.ramClient = ramClient;
      return this;
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public AliIam build() {
      return new AliIam(this);
    }
  }
}
