package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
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
import com.salesforce.multicloudj.iam.model.CreateOptions;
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

  private static final String ROLE_ALREADY_EXISTS = "EntityAlreadyExists.Role";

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
    if (tea == null || tea.getCode() == null) {
      SubstrateSdkException inner = findSubstrateException(t);
      if (inner != null) {
        return inner;
      }
    }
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
   * A failure thrown by a credentials supplier is already a MultiCloudJ exception and may arrive
   * wrapped by the client, so one found in the cause chain is returned as is.
   */
  private static SubstrateSdkException findSubstrateException(Throwable throwable) {
    Throwable current = throwable.getCause();
    for (int depth = 1; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (current instanceof SubstrateSdkException substrate) {
        return substrate;
      }
      current = current.getCause();
    }
    return null;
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

  /**
   * Creates the role, or reconciles it when it already exists. Reconciling replaces the trust
   * policy of the existing role (and its description and maximum session duration when supplied),
   * including a role this client did not create. Only the fields that differ are updated, and
   * options the caller leaves unset never reset the existing role. {@code path} and {@code
   * permissionBoundary} are ignored.
   *
   * <p>When the trust configuration lists no principals, the role trusts the account root of the
   * tenant, so every identity in that account that is allowed {@code sts:AssumeRole} on it can
   * assume the role. Blank principals are dropped by {@code TrustConfiguration} before they reach
   * the provider.
   */
  @Override
  protected String doCreateIdentity(CreateIdentityRequest request) {
    String roleName = InputValidator.validateRoleName(request.getIdentityName());
    String trustDocument =
        TrustPolicyBuilder.build(request.getTrustConfig(), request.getTenantId());
    String description =
        StringUtils.isNotBlank(request.getDescription()) ? request.getDescription() : null;
    Long maxSessionDuration =
        request
            .getOptions()
            .map(CreateOptions::getMaxSessionDuration)
            .map(Integer::longValue)
            .orElse(null);
    try {
      return requireArn(
          gateway.createRole(roleName, trustDocument, description, maxSessionDuration).getArn());
    } catch (RuntimeException e) {
      if (!RamErrorCodes.is(e, ROLE_ALREADY_EXISTS)) {
        throw e;
      }
      return reconcileExistingRole(roleName, trustDocument, description, maxSessionDuration);
    }
  }

  private String reconcileExistingRole(
      String roleName, String trustDocument, String description, Long maxSessionDuration) {
    GetRoleResponseBodyRole existing = gateway.getRole(roleName);
    String arn = requireArn(existing.getArn());
    String newTrust =
        TrustPolicyBuilder.sameDocument(existing.getAssumeRolePolicyDocument(), trustDocument)
            ? null
            : trustDocument;
    Long newDuration =
        maxSessionDuration != null && !maxSessionDuration.equals(existing.getMaxSessionDuration())
            ? maxSessionDuration
            : null;
    String newDescription =
        description != null && !description.equals(existing.getDescription()) ? description : null;
    if (newTrust != null || newDuration != null || newDescription != null) {
      gateway.updateRole(roleName, newTrust, newDuration, newDescription);
    }
    return arn;
  }

  private static String requireArn(String arn) {
    if (StringUtils.isBlank(arn)) {
      throw new UnknownException("RAM returned a role without an ARN");
    }
    return arn;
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
    return requireArn(gateway.getRole(roleName).getArn());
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
