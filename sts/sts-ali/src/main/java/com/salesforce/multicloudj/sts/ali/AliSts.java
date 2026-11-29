package com.salesforce.multicloudj.sts.ali;

import com.aliyuncs.AcsRequest;
import com.aliyuncs.DefaultAcsClient;
import com.aliyuncs.IAcsClient;
import com.aliyuncs.auth.AlibabaCloudCredentialsProvider;
import com.aliyuncs.auth.AnonymousCredentials;
import com.aliyuncs.auth.BasicSessionCredentials;
import com.aliyuncs.auth.DefaultCredentialsProvider;
import com.aliyuncs.exceptions.ClientException;
import com.aliyuncs.http.HttpClientConfig;
import com.aliyuncs.policy.retry.RetryPolicy;
import com.aliyuncs.policy.retry.RetryPolicyContext;
import com.aliyuncs.policy.retry.backoff.BackoffStrategy;
import com.aliyuncs.policy.retry.backoff.EqualJitterBackoffStrategy;
import com.aliyuncs.profile.DefaultProfile;
import com.aliyuncs.sts.model.v20150401.AssumeRoleRequest;
import com.aliyuncs.sts.model.v20150401.AssumeRoleResponse;
import com.aliyuncs.sts.model.v20150401.AssumeRoleWithOIDCRequest;
import com.aliyuncs.sts.model.v20150401.AssumeRoleWithOIDCResponse;
import com.aliyuncs.sts.model.v20150401.GetCallerIdentityRequest;
import com.aliyuncs.sts.model.v20150401.GetCallerIdentityResponse;
import com.aliyuncs.utils.EnvironmentUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.sts.driver.AbstractSts;
import com.salesforce.multicloudj.sts.model.AssumeRoleWebIdentityRequest;
import com.salesforce.multicloudj.sts.model.AssumedRoleRequest;
import com.salesforce.multicloudj.sts.model.CallerIdentity;
import com.salesforce.multicloudj.sts.model.CredentialScope;
import com.salesforce.multicloudj.sts.model.GetAccessTokenRequest;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@AutoService(AbstractSts.class)
public class AliSts extends AbstractSts {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private IAcsClient stsClient;
  private IAcsClient oidcClient;

  private static final int DEFAULT_MAX_ATTEMPTS = 3;

  private RetryPolicy retryPolicy;

  /** Per-request connect and read timeout derived from RetryConfig.attemptTimeout, or null. */
  private Integer attemptTimeoutMillis;

  public AliSts(Builder builder) {
    super(builder);

    DefaultProfile clientProfile;
    if (builder.getEndpoint() != null) {
      clientProfile = getClientProfile(builder.getEndpoint());
    } else {
      clientProfile = DefaultProfile.getProfile(builder.getRegion());
    }

    // Configure the HTTP client if any proxy settings are provided
    RetryConfig retryConfig = builder.getRetryConfig();
    if (builder.getProxyEndpoint() != null
        || builder.getUseSystemPropertyProxyValues() != null
        || builder.getUseEnvironmentVariableProxyValues() != null) {
      HttpClientConfig httpClientConfig = buildHttpClientConfig(builder);
      clientProfile.setHttpClientConfig(httpClientConfig);
    }

    // Workaround for SDK limitation: When environment variables should be disabled,
    // set EnvironmentUtils to empty strings to prevent auto-detection during requests
    if (Boolean.FALSE.equals(builder.getUseEnvironmentVariableProxyValues())) {
      EnvironmentUtils.setHttpProxy("");
      EnvironmentUtils.setHttpsProxy("");
      EnvironmentUtils.setNoProxy("");
    }

    // Attach the SDK's default credential chain so the client can authenticate from the ambient
    // environment: a bare DefaultProfile has no credentials, so a client built without this fails
    // every request with MissingAccessKeyId. DefaultCredentialsProvider resolves — and refreshes —
    // per request across system properties, env vars (long-term AK/SK), OIDC/RRSA (re-reads the
    // token file), profile file, and ECS instance RAM role.
    this.stsClient = new DefaultAcsClient(clientProfile, buildCredentialsProvider());
    // Federation authenticates with the supplied identity token, without ambient access keys.
    this.oidcClient = new DefaultAcsClient(clientProfile, () -> new AnonymousCredentials());
    this.retryPolicy = retryConfig != null ? toRetryPolicy(retryConfig) : null;
    this.attemptTimeoutMillis = toAttemptTimeoutMillis(retryConfig);
  }

  public AliSts(Builder builder, IAcsClient stsClient) {
    super(builder);
    RetryConfig retryConfig = builder.getRetryConfig();
    this.stsClient = stsClient;
    this.oidcClient = stsClient;
    this.retryPolicy = retryConfig != null ? toRetryPolicy(retryConfig) : null;
    this.attemptTimeoutMillis = toAttemptTimeoutMillis(retryConfig);
  }

  public AliSts() {
    super(new Builder());
  }

  /**
   * Translates a RetryConfig into the SDK's RetryPolicy. The SDK otherwise defaults to no retries.
   * Unset maxAttempts defaults to 3 attempts; other unset fields keep the SDK's RetryPolicy
   * builder defaults.
   *
   * <p>EXPONENTIAL uses the SDK's EqualJitterBackoffStrategy, which waits between half and all of
   * {@code min(base * 2^retry, maxDelayMillis)} before each retry, counting the first retry as 1.
   * The base is half of initialDelayMillis so the first retry waits at most initialDelayMillis and
   * each later retry at most {@code initialDelayMillis * 2^(retry - 1)}. The SDK always doubles, so
   * RetryConfig.multiplier is not applied.
   *
   * <p>The SDK stops retrying when a computed delay exceeds {@code maxDelayTimeMillis}, so that
   * limit is set to the largest delay the configured mode can produce.
   *
   * <p>RetryConfig.totalTimeout is not applied: the SDK's retry loop has no deadline across
   * attempts.
   */
  static RetryPolicy toRetryPolicy(RetryConfig retryConfig) {
    RetryPolicy.Builder policy = RetryPolicy.builder();
    // The SDK always makes the initial attempt, then up to maxNumberOfRetries more. The default is
    // 3 total attempts.
    int maxAttempts =
        retryConfig.getMaxAttempts() != null ? retryConfig.getMaxAttempts() : DEFAULT_MAX_ATTEMPTS;
    policy.maxNumberOfRetries(maxAttempts - 1);
    if (retryConfig.getMode() == RetryConfig.Mode.EXPONENTIAL) {
      int maxDelayMillis = toIntMillis(retryConfig.getMaxDelayMillis());
      int baseDelayMillis = Math.max(1, toIntMillis(retryConfig.getInitialDelayMillis()) / 2);
      policy.backoffStrategy(
          new EqualJitterBackoffStrategy(baseDelayMillis, maxDelayMillis, new Random()));
      policy.maxDelayTimeMillis(maxDelayMillis);
    } else if (retryConfig.getMode() == RetryConfig.Mode.FIXED) {
      int fixedDelayMillis = toIntMillis(retryConfig.getFixedDelayMillis());
      policy.backoffStrategy(new FixedBackoffStrategy(fixedDelayMillis));
      policy.maxDelayTimeMillis(fixedDelayMillis);
    }
    return policy.build();
  }

  private static Integer toAttemptTimeoutMillis(RetryConfig retryConfig) {
    if (retryConfig == null || retryConfig.getAttemptTimeout() == null) {
      return null;
    }
    return toIntMillis(retryConfig.getAttemptTimeout());
  }

  /**
   * Applies the retry policy and per-attempt timeouts to a single request. The SDK's HTTP client
   * is a JVM-wide singleton initialized once from the first HttpClientConfig, so settings carried
   * there cannot be relied on; request-level settings are honored on every call. The wait for a
   * pooled connection is governed only by that shared client configuration and is not capped by
   * attemptTimeout.
   */
  private void applyRetryConfig(AcsRequest<?> request) {
    if (retryPolicy == null) {
      return;
    }
    request.setSysRetryPolicy(retryPolicy);
    if (attemptTimeoutMillis != null) {
      request.setSysConnectTimeout(attemptTimeoutMillis);
      request.setSysReadTimeout(attemptTimeoutMillis);
    }
  }

  private static int toIntMillis(long millis) {
    return (int) Math.min(millis, Integer.MAX_VALUE);
  }

  /** The SDK ships no constant-delay strategy, so FIXED mode supplies one. */
  private static final class FixedBackoffStrategy extends BackoffStrategy {
    private final int delayMillis;

    FixedBackoffStrategy(int delayMillis) {
      this.delayMillis = delayMillis;
    }

    @Override
    public int computeDelayBeforeNextRetry(RetryPolicyContext context) {
      return delayMillis;
    }
  }

  /**
   * Builds the SDK default credential chain for the public-builder client path. Resolution is lazy:
   * the returned provider is invoked per request by the client, so credentials are resolved — and
   * refreshed — per request rather than snapshotted at build time. The chain covers system
   * properties, env vars (long-term AK/SK), OIDC/RRSA (re-reading the token file on expiry), the
   * profile file, and the ECS instance RAM role. If nothing resolves, it throws
   * {@code ClientException("not found credentials")} at request time, surfaced via
   * {@link #mapException(Throwable)}.
   *
   * @return the SDK default credentials provider
   */
  static AlibabaCloudCredentialsProvider buildCredentialsProvider() {
    try {
      // The DefaultCredentialsProvider ctor (aliyun-java-sdk-core 4.7.2) does no credential I/O —
      // it only assembles the sub-provider list; resolution (incl. the ECS RAM-role IMDS fetch and
      // the OIDC token-file read) happens lazily in getCredentials(). Its only constructor throw is
      // for an empty ALIBABA_CLOUD_ECS_METADATA; surface that as an actionable argument error.
      return new DefaultCredentialsProvider();
    } catch (ClientException e) {
      throw new InvalidArgumentException(
          "Invalid Alibaba credentials configuration in the environment "
              + "(check ALIBABA_CLOUD_ECS_METADATA)",
          e);
    }
  }

  // Alibaba STS client doesn't directly support the endpoints override but
  // have the chained endpoint resolver which resolved endpoint based on the
  // IClientProfile.
  static DefaultProfile getClientProfile(URI endpoint) {
    DefaultProfile profile;
    // Regex pattern to match the first part and the region part
    // <product>.<region>.aliyuncs.com
    // product can be sts or sts-vpc
    String regex = "^([^.]+)\\.([^.]+)\\.([^.]+)\\.([^.]+)$";
    Pattern pattern = Pattern.compile(regex);
    Matcher matcher = pattern.matcher(endpoint.getHost());

    if (matcher.matches()) {
      String product = matcher.group(1);
      String region = matcher.group(2);
      profile = DefaultProfile.getProfile(region);
      if (product.endsWith("-vpc")) {
        profile.enableUsingVpcEndpoint();
      }
    } else {
      throw new InvalidArgumentException("The endpoint is invalid");
    }

    return profile;
  }

  /**
   * Builds HttpClientConfig with proxy configuration.
   *
   * <p><b>SDK Limitation:</b> The Alibaba SDK (aliyun-java-sdk-core 4.7.2) does not provide API
   * methods to control proxy auto-detection from system properties or environment variables. The
   * SDK automatically reads:
   *
   * <ul>
   *   <li>Environment variables: HTTP_PROXY, HTTPS_PROXY, NO_PROXY (via EnvironmentUtils)
   *   <li>System properties: NOT read by Alibaba SDK (does not call useSystemProperties())
   * </ul>
   *
   * <p><b>Behavior by Configuration:</b>
   *
   * <ul>
   *   <li>Explicit proxyEndpoint: Used for both HTTP and HTTPS, overrides all auto-detection
   *   <li>useSystemPropertyProxyValues=false: HONORED (no-op, SDK does not read sys props anyway)
   *   <li>useEnvironmentVariableProxyValues=false: WORKAROUND - Sets EnvironmentUtils to empty
   *       strings to prevent env var reading
   *   <li>Default (all null): SDK automatically reads environment variables
   * </ul>
   *
   * <p><b>Workaround Implementation:</b> When useEnvironmentVariableProxyValues=false, the
   * constructor calls EnvironmentUtils.setHttpProxy("") to override the SDK's environment variable
   * reading. This is not a true disable (SDK limitation), but prevents proxy usage in practice.
   *
   * @param builder The builder containing proxy configuration
   * @return Configured HttpClientConfig
   */
  static HttpClientConfig buildHttpClientConfig(Builder builder) {
    HttpClientConfig clientConfig = HttpClientConfig.getDefault();

    // Priority 1: Explicit proxy endpoint (overrides system properties and env vars)
    if (builder.getProxyEndpoint() != null) {
      String proxyUrl = builder.getProxyEndpoint().toString();
      // Set both HTTP and HTTPS proxy to the same endpoint
      // Alibaba SDK determines which to use based on the target endpoint protocol
      clientConfig.setHttpProxy(proxyUrl);
      clientConfig.setHttpsProxy(proxyUrl);
    }

    // Priority 2 & 3: System properties and environment variables
    // System properties: NOT read by Alibaba SDK (no useSystemProperties() call)
    // Environment variables: Handled by EnvironmentUtils workaround in constructor
    //   - When useEnvironmentVariableProxyValues=false, constructor sets EnvironmentUtils to ""
    //   - When null/true, SDK automatically reads HTTP_PROXY/HTTPS_PROXY via EnvironmentUtils

    return clientConfig;
  }

  @Override
  public Builder builder() {
    return new Builder();
  }

  @Override
  protected StsCredentials getSTSCredentialsWithAssumeRole(AssumedRoleRequest request) {
    AssumeRoleRequest roleRequest = new AssumeRoleRequest();
    roleRequest.setRoleArn(request.getRole());
    roleRequest.setRoleSessionName(request.getSessionName());
    if (request.getExpiration() > 0) {
      roleRequest.setDurationSeconds((long) request.getExpiration());
    }
    // If a credential scope is supplied, downscope the assumed role with an inline RAM policy.
    if (request.getCredentialScope() != null) {
      roleRequest.setPolicy(convertToRamPolicy(request.getCredentialScope()));
    }

    applyRetryConfig(roleRequest);
    try {
      AssumeRoleResponse response = stsClient.getAcsResponse(roleRequest);
      AssumeRoleResponse.Credentials credentials = response.getCredentials();
      return new StsCredentials(
          credentials.getAccessKeyId(),
          credentials.getAccessKeySecret(),
          credentials.getSecurityToken(),
          parseExpiration(credentials.getExpiration()));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Translates a cloud-agnostic {@link CredentialScope} into an Alibaba RAM policy document (JSON)
   * suitable for the AssumeRole {@code Policy} parameter.
   *
   * <p>Each scope rule becomes up to two RAM statements, because OSS restricts object access and
   * list access differently:
   *
   * <ul>
   *   <li><b>Object operations</b> ({@code oss:GetObject}/{@code PutObject}/{@code DeleteObject})
   *       are restricted to a key prefix by encoding the prefix directly in the resource ARN
   *       ({@code acs:oss:*:*:bucket/prefix/*}).
   *   <li><b>List</b> ({@code oss:ListObjects}) must target the bucket resource
   *       ({@code acs:oss:*:*:bucket}); the prefix is enforced with an {@code oss:Prefix} condition
   *       because OSS evaluates the listable scope from the request prefix parameter, not the ARN.
   * </ul>
   *
   * <p>Region and account fields use the {@code *} wildcard: the bucket name is the meaningful
   * selector for OSS, and the policy is intersected with an already-assumed role for that account.
   */
  private String convertToRamPolicy(CredentialScope credentialScope) {
    List<Map<String, Object>> statements = new ArrayList<>();
    for (CredentialScope.ScopeRule rule : credentialScope.getRules()) {
      String bucket = extractBucket(rule.getAvailableResource());
      String prefix = extractPrefix(rule.getAvailabilityCondition(), bucket);

      List<String> objectActions = new ArrayList<>();
      List<String> listActions = new ArrayList<>();
      for (String permission : rule.getAvailablePermissions()) {
        String action = toOssAction(permission);
        if ("oss:ListObjects".equals(action)) {
          listActions.add(action);
        } else {
          objectActions.add(action);
        }
      }

      if (!objectActions.isEmpty()) {
        Map<String, Object> statement = new LinkedHashMap<>();
        statement.put("Effect", "Allow");
        statement.put("Action", objectActions);
        statement.put("Resource", objectResourceArn(bucket, prefix));
        statements.add(statement);
      }

      if (!listActions.isEmpty()) {
        Map<String, Object> statement = new LinkedHashMap<>();
        statement.put("Effect", "Allow");
        statement.put("Action", listActions);
        statement.put("Resource", "acs:oss:*:*:" + bucket);
        if (prefix != null && !prefix.isEmpty()) {
          Map<String, Object> stringLike = new LinkedHashMap<>();
          stringLike.put("oss:Prefix", List.of(prefix, prefix + "*"));
          Map<String, Object> condition = new LinkedHashMap<>();
          condition.put("StringLike", stringLike);
          statement.put("Condition", condition);
        }
        statements.add(statement);
      }
    }

    // Throw on a scope with no statements so the caller gets an actionable error instead of an
    // opaque AccessDenied: OSS treats an empty inline policy as deny-all.
    if (statements.isEmpty()) {
      throw new InvalidArgumentException(
          "credential scope produced no RAM statements; supply at least one rule with a resource "
              + "and permissions");
    }

    Map<String, Object> policy = new LinkedHashMap<>();
    policy.put("Version", "1");
    policy.put("Statement", statements);
    return toJsonString(policy);
  }

  // Extracts the bucket name from a cloud-agnostic resource, e.g. "storage://my-bucket" or
  // "storage://my-bucket/*" -> "my-bucket".
  private String extractBucket(String availableResource) {
    String remainder = availableResource.substring("storage://".length());
    int slash = remainder.indexOf('/');
    return slash >= 0 ? remainder.substring(0, slash) : remainder;
  }

  // Extracts the object-key prefix from the availability condition, relative to the bucket, e.g.
  // "storage://my-bucket/documents/" -> "documents/". Returns null when no prefix is scoped (no
  // condition or no resourcePrefix). A resourcePrefix that IS present but does not name this rule's
  // bucket is rejected rather than ignored: silently returning null would widen the grant to the
  // whole bucket (the unsafe direction), defeating the downscoping.
  private String extractPrefix(CredentialScope.AvailabilityCondition condition, String bucket) {
    if (condition == null || condition.getResourcePrefix() == null) {
      return null;
    }
    String path = condition.getResourcePrefix().substring("storage://".length());
    String bucketSegment = bucket + "/";
    if (!path.startsWith(bucketSegment)) {
      throw new InvalidArgumentException(
          "credential scope resourcePrefix must be under the rule's bucket 'storage://"
              + bucket
              + "/'. Found: "
              + condition.getResourcePrefix());
    }
    String prefix = path.substring(bucketSegment.length());
    // RAM treats '*' and '?' as wildcards in both the resource ARN and the oss:Prefix StringLike
    // condition, so a literal-looking prefix such as "priv*" would match every key starting with
    // "priv" — widening the grant beyond what the caller asked for. Reject them (fail closed)
    // rather than silently broadening the scope.
    if (prefix.indexOf('*') >= 0 || prefix.indexOf('?') >= 0) {
      throw new InvalidArgumentException(
          "credential scope resourcePrefix must not contain wildcard characters ('*' or '?'); "
              + "they would widen the grant. Found: " + condition.getResourcePrefix());
    }
    return prefix;
  }

  // Builds the OSS object resource ARN, encoding the key prefix when one is scoped:
  // "acs:oss:*:*:bucket/prefix/*", or "acs:oss:*:*:bucket/*" for the whole bucket.
  private String objectResourceArn(String bucket, String prefix) {
    if (prefix != null && !prefix.isEmpty()) {
      return "acs:oss:*:*:" + bucket + "/" + prefix + "*";
    }
    return "acs:oss:*:*:" + bucket + "/*";
  }

  // Maps a cloud-agnostic "storage:<Action>" permission to its OSS action. Object actions map by
  // suffix (GetObject/PutObject/DeleteObject -> oss:GetObject/...); the list action is renamed
  // (ListBucket -> oss:ListObjects, the RAM action behind the OSS GetBucket API).
  private String toOssAction(String permission) {
    String action = permission.substring("storage:".length());
    if ("ListBucket".equals(action)) {
      return "oss:ListObjects";
    }
    return "oss:" + action;
  }

  private String toJsonString(Map<String, Object> map) {
    try {
      return OBJECT_MAPPER.writeValueAsString(map);
    } catch (JsonProcessingException e) {
      throw new InvalidArgumentException("scoped credentials is not in right format", e);
    }
  }

  @Override
  protected CallerIdentity getCallerIdentityFromProvider(
      com.salesforce.multicloudj.sts.model.GetCallerIdentityRequest request) {
    GetCallerIdentityRequest callerIdentityRequest = new GetCallerIdentityRequest();
    applyRetryConfig(callerIdentityRequest);
    try {
      GetCallerIdentityResponse response = stsClient.getAcsResponse(callerIdentityRequest);
      return new CallerIdentity(
          response.getPrincipalId(), response.getArn(), response.getAccountId());
    } catch (ClientException e) {
      throw new RuntimeException(e);
    }
  }

  /*
   * TODO: The correct implementation of GetAccessToken is to use the acs
   * request GenerateSessionAccessKey. This is only available to japan region
   * so far. We should follow up with alibaba if this feature will be
   * available to cn-shanghai.
   */
  @Override
  protected StsCredentials getAccessTokenFromProvider(GetAccessTokenRequest request) {
    try {

      DefaultCredentialsProvider credentialsProvider = new DefaultCredentialsProvider();
      BasicSessionCredentials credentials =
          (BasicSessionCredentials) credentialsProvider.getCredentials();
      return new StsCredentials(
          credentials.getAccessKeyId(),
          credentials.getAccessKeySecret(),
          credentials.getSessionToken());
    } catch (ClientException e) {
      throw new RuntimeException(e);
    }
  }

  // Env var the Aliyun SDK's own OIDCCredentialsProvider reads for the OIDC provider ARN when one
  // is not supplied explicitly; mirrored here so callers can configure it out-of-band.
  static final String OIDC_PROVIDER_ARN_ENV = "ALIBABA_CLOUD_OIDC_PROVIDER_ARN";

  @Override
  protected StsCredentials getSTSCredentialsWithAssumeRoleWebIdentity(
      AssumeRoleWebIdentityRequest request) {
    // AssumeRoleWithOIDC requires the OIDC provider ARN to be named explicitly on the request; it
    // cannot be derived from the token. Take it from the request, else fall back to the env var the
    // Aliyun SDK itself uses, else reject.
    String providerArn = request.getWebIdentityProviderArn();
    if (providerArn == null || providerArn.isEmpty()) {
      providerArn = System.getenv(OIDC_PROVIDER_ARN_ENV);
    }
    if (providerArn == null || providerArn.isEmpty()) {
      throw new InvalidArgumentException(
          "webIdentityProviderArn is required for AssumeRoleWithOIDC; set it on the request or via "
              + "the " + OIDC_PROVIDER_ARN_ENV + " environment variable");
    }

    AssumeRoleWithOIDCRequest oidcRequest = new BodyOidcRequest();
    oidcRequest.setRoleArn(request.getRole());
    oidcRequest.setOIDCProviderArn(providerArn);
    oidcRequest.setOIDCToken(request.getWebIdentityToken());
    oidcRequest.setRoleSessionName(request.getSessionName());
    if (request.getExpiration() > 0) {
      oidcRequest.setDurationSeconds((long) request.getExpiration());
    }

    applyRetryConfig(oidcRequest);
    try {
      AssumeRoleWithOIDCResponse response = oidcClient.getAcsResponse(oidcRequest);
      AssumeRoleWithOIDCResponse.Credentials credentials = response.getCredentials();
      return new StsCredentials(
          credentials.getAccessKeyId(),
          credentials.getAccessKeySecret(),
          credentials.getSecurityToken(),
          parseExpiration(credentials.getExpiration()));
    } catch (ClientException e) {
      throw mapException(e);
    }
  }

  /** Keeps identity tokens out of URLs even though the generated SDK setter uses the query. */
  static final class BodyOidcRequest extends AssumeRoleWithOIDCRequest {
    @Override
    public Map<String, String> getSysQueryParameters() {
      Map<String, String> query = new HashMap<>(super.getSysQueryParameters());
      query.remove("OIDCToken");
      return query;
    }

    @Override
    public Map<String, String> getSysBodyParameters() {
      Map<String, String> body = new HashMap<>(super.getSysBodyParameters());
      body.put("OIDCToken", getOIDCToken());
      return body;
    }
  }

  /**
   * Parses the UTC ISO-8601 expiry (for example {@code 2015-04-09T11:52:19Z}) that Alibaba STS
   * returns with temporary credentials. An absent or unparseable value is reported as unknown
   * rather than failing an otherwise successful credential request.
   */
  static Instant parseExpiration(String expiration) {
    if (expiration == null || expiration.isEmpty()) {
      return null;
    }
    try {
      return Instant.parse(expiration);
    } catch (DateTimeParseException e) {
      return null;
    }
  }

  @Override
  public SubstrateSdkException mapException(Throwable t) {
    Class<? extends SubstrateSdkException> exceptionClass = UnknownException.class;
    // ali-yun has a wierd chain where ServerException extends the ClientException
    if (t instanceof ClientException) {
      String errorCode = ((ClientException) t).getErrCode();
      // A ClientException can carry a null error code (e.g. the SDK's own "not found credentials").
      // Only look up when a code is present; otherwise keep the UnknownException default.
      if (errorCode != null) {
        exceptionClass = ERROR_MAPPING.getOrDefault(errorCode, UnknownException.class);
      }
    }
    // aliyuncs ClientException has no status/retry signal; rely on type-default retryability.
    return ExceptionHandler.build(exceptionClass, t, null);
  }

  // The common error codes as source of truth is here:
  // https://docs.ali.amazon.com/STS/latest/APIReference/CommonErrors.html
  private static final Map<String, Class<? extends SubstrateSdkException>> ERROR_MAPPING =
      Map.of(
          "SDK.InvalidAccessKeySecret", InvalidArgumentException.class,
          "InvalidSecurityToken.MismatchWithAccessKey", InvalidArgumentException.class,
          "InvalidSecurityToken.Malformed", InvalidArgumentException.class,
          "InvalidAccessKeyId.NotFound", InvalidArgumentException.class,
          "SignatureNotMatch", UnAuthorizedException.class,
          "Unauthorized", UnAuthorizedException.class,
          "InternalServerError", UnknownException.class,
          "ServerBusy", UnknownException.class,
          "MissingRoleSessionName", InvalidArgumentException.class
          // Add more mappings as needed
          );

  public static class Builder extends AbstractSts.Builder<AliSts, Builder> {
    protected Builder() {
      providerId("ali");
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public AliSts build() {
      return new AliSts(this);
    }

    public AliSts build(DefaultAcsClient stsClient) {
      return new AliSts(this, stsClient);
    }
  }
}
