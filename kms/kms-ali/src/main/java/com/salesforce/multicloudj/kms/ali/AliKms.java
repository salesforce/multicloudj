package com.salesforce.multicloudj.kms.ali;

import com.aliyun.kms20160120.Client;
import com.aliyun.kms20160120.models.CreateAliasRequest;
import com.aliyun.kms20160120.models.CreateKeyResponseBody.CreateKeyResponseBodyKeyMetadata;
import com.aliyun.kms20160120.models.DecryptRequest;
import com.aliyun.kms20160120.models.DecryptResponseBody;
import com.aliyun.kms20160120.models.DisableKeyRequest;
import com.aliyun.kms20160120.models.EnableKeyRequest;
import com.aliyun.kms20160120.models.EncryptRequest;
import com.aliyun.kms20160120.models.EncryptResponseBody;
import com.aliyun.kms20160120.models.GetKeyPolicyRequest;
import com.aliyun.kms20160120.models.GetParametersForImportRequest;
import com.aliyun.kms20160120.models.GetParametersForImportResponseBody;
import com.aliyun.kms20160120.models.ImportKeyMaterialRequest;
import com.aliyun.kms20160120.models.SetKeyPolicyRequest;
import com.aliyun.kms20160120.models.TagResourceRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.teaopenapi.models.Config;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.auto.service.AutoService;
import com.salesforce.multicloudj.common.ali.AliConstants;
import com.salesforce.multicloudj.common.ali.AliRetryClassifier;
import com.salesforce.multicloudj.common.exceptions.ExceptionHandler;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.common.retries.RetryExecutor;
import com.salesforce.multicloudj.kms.driver.AbstractKms;
import com.salesforce.multicloudj.kms.model.ConditionAttribute;
import com.salesforce.multicloudj.kms.model.CreateKeyRequest;
import com.salesforce.multicloudj.kms.model.CreateKeyResponse;
import com.salesforce.multicloudj.kms.model.DecryptResponse;
import com.salesforce.multicloudj.kms.model.EncryptResponse;
import com.salesforce.multicloudj.kms.model.ExpirationModel;
import com.salesforce.multicloudj.kms.model.GetImportParametersRequest;
import com.salesforce.multicloudj.kms.model.ImportParameters;
import com.salesforce.multicloudj.kms.model.KeyOrigin;
import com.salesforce.multicloudj.kms.model.KeyPolicy;
import com.salesforce.multicloudj.kms.model.KeyRef;
import com.salesforce.multicloudj.kms.model.KeyState;
import com.salesforce.multicloudj.kms.model.PolicyCapabilities;
import com.salesforce.multicloudj.kms.model.PrincipalType;
import com.salesforce.multicloudj.kms.model.ProtectionLevel;
import com.salesforce.multicloudj.kms.model.WrappingAlgorithm;
import com.salesforce.multicloudj.kms.model.WrappingKeySpec;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.net.URI;
import java.time.Instant;
import java.util.Base64;
import java.util.EnumSet;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.LongUnaryOperator;
import java.util.function.Predicate;

/** Alibaba Cloud implementation of key management, backed by the KMS OpenAPI client. */
@AutoService(AbstractKms.class)
public class AliKms extends AbstractKms {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String POLICY_NAME = "default";
  private static final String ALIAS_PREFIX = "alias/";
  private static final String ORIGIN_KMS = "Aliyun_KMS";
  private static final String ORIGIN_EXTERNAL = "EXTERNAL";
  private static final int MAX_TIMEOUT_MILLIS = Integer.MAX_VALUE;

  private final Client kmsClient;
  private final Sleeper sleeper;
  private final LongSupplier nanoClock;
  private final LongUnaryOperator jitter;

  /** Constructor used by ServiceLoader; the instance is only good for {@link #builder()}. */
  public AliKms() {
    super(new Builder());
    this.kmsClient = null;
    this.sleeper = Thread::sleep;
    this.nanoClock = System::nanoTime;
    this.jitter = RetryExecutor::equalJitter;
  }

  public AliKms(Builder builder) {
    super(builder);
    this.kmsClient = builder.kmsClient != null ? builder.kmsClient : createClient(builder);
    this.sleeper = builder.sleeper;
    this.nanoClock = builder.nanoClock;
    this.jitter = builder.jitter;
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
    Boolean retryableHint =
        tea == null ? null : AliRetryClassifier.classifyByStatusCode(tea.getStatusCode());
    return ExceptionHandler.build(ErrorCodeMapping.getException(t), t, retryableHint);
  }

  @Override
  public PolicyCapabilities getPolicyCapabilities() {
    return PolicyCapabilities.builder()
        .supportsDeny(true)
        .supportedConditionAttributes(EnumSet.of(ConditionAttribute.ENCRYPTION_CONTEXT))
        .supportedPrincipalTypes(EnumSet.of(PrincipalType.IDENTITY, PrincipalType.ACCOUNT))
        .supportedActions(AliKeyPolicyTranslator.supportedActions())
        .build();
  }

  @Override
  protected CreateKeyResponse doCreateKey(CreateKeyRequest request) {
    com.aliyun.kms20160120.models.CreateKeyRequest nativeRequest =
        new com.aliyun.kms20160120.models.CreateKeyRequest()
            .setKeySpec("Aliyun_AES_256")
            .setKeyUsage("ENCRYPT/DECRYPT")
            .setOrigin(request.getOrigin() == KeyOrigin.EXTERNAL ? ORIGIN_EXTERNAL : ORIGIN_KMS)
            .setProtectionLevel(
                request.getProtectionLevel() == ProtectionLevel.HSM ? "HSM" : "SOFTWARE");
    if (request.getDescription() != null) {
      nativeRequest.setDescription(request.getDescription());
    }
    if (!request.getTags().isEmpty()) {
      nativeRequest.setTags(toTagsJson(request.getTags()));
    }
    if (keyContainer != null) {
      nativeRequest.setDKMSInstanceId(keyContainer);
    }
    if (request.getPolicy() != null) {
      nativeRequest.setPolicy(AliKeyPolicyTranslator.toPolicyJson(request.getPolicy()));
    }

    CreateKeyResponseBodyKeyMetadata metadata =
        invoke(() -> kmsClient.createKey(nativeRequest), AliKms::isThrottled)
            .getBody()
            .getKeyMetadata();
    if (request.getKeyName() != null) {
      CreateAliasRequest aliasRequest =
          new CreateAliasRequest()
              .setAliasName(ALIAS_PREFIX + request.getKeyName())
              .setKeyId(metadata.getKeyId());
      invoke(() -> kmsClient.createAlias(aliasRequest), AliKms::isThrottled);
    }
    return CreateKeyResponse.builder()
        .keyRef(keyRef(metadata.getKeyId(), metadata.getArn(), null))
        .keyState(toKeyState(metadata.getKeyState()))
        .creationTime(parseInstant(metadata.getCreationDate()))
        .description(metadata.getDescription())
        .build();
  }

  @Override
  protected void doEnableKey(KeyRef keyRef) {
    EnableKeyRequest request = new EnableKeyRequest().setKeyId(keyRef.getKeyId());
    invoke(() -> kmsClient.enableKey(request));
  }

  @Override
  protected void doDisableKey(KeyRef keyRef) {
    DisableKeyRequest request = new DisableKeyRequest().setKeyId(keyRef.getKeyId());
    invoke(() -> kmsClient.disableKey(request));
  }

  @Override
  protected ImportParameters doGetImportParameters(GetImportParametersRequest request) {
    if (request.getWrappingAlgorithm() != WrappingAlgorithm.RSAES_OAEP_SHA_256) {
      throw new UnSupportedOperationException(
          "wrapping algorithm " + request.getWrappingAlgorithm() + " is not supported by KMS");
    }
    WrappingKeySpec spec =
        request.getWrappingKeySpec() != null
            ? request.getWrappingKeySpec()
            : WrappingKeySpec.RSA_2048;
    if (spec != WrappingKeySpec.RSA_2048) {
      throw new UnSupportedOperationException(
          "wrapping key spec " + spec + " is not supported by KMS; only RSA_2048 is");
    }
    GetParametersForImportRequest nativeRequest =
        new GetParametersForImportRequest()
            .setKeyId(request.getKeyRef().getKeyId())
            .setWrappingAlgorithm("RSAES_OAEP_SHA_256")
            .setWrappingKeySpec(spec.name());

    GetParametersForImportResponseBody body =
        invoke(() -> kmsClient.getParametersForImport(nativeRequest)).getBody();
    return ImportParameters.builder()
        .keyRef(request.getKeyRef())
        .wrappingPublicKey(Base64.getDecoder().decode(body.getPublicKey()))
        .importToken(body.getImportToken())
        .wrappingAlgorithm(WrappingAlgorithm.RSAES_OAEP_SHA_256)
        .wrappingKeySpec(spec)
        .tokenExpiry(parseInstant(body.getTokenExpireTime()))
        .build();
  }

  @Override
  protected KeyRef doImportKeyMaterial(
      com.salesforce.multicloudj.kms.model.ImportKeyMaterialRequest request) {
    long expireUnix =
        request.getExpirationModel() == ExpirationModel.KEY_MATERIAL_EXPIRES
            ? request.getValidTo().getEpochSecond()
            : 0L;
    ImportKeyMaterialRequest nativeRequest =
        new ImportKeyMaterialRequest()
            .setKeyId(request.getKeyRef().getKeyId())
            .setImportToken(request.getImportToken())
            .setEncryptedKeyMaterial(
                Base64.getEncoder().encodeToString(request.getWrappedKeyMaterial()))
            .setKeyMaterialExpireUnix(expireUnix);
    invoke(() -> kmsClient.importKeyMaterial(nativeRequest));
    return request.getKeyRef();
  }

  @Override
  protected void doSetKeyPolicy(KeyRef keyRef, KeyPolicy policy) {
    SetKeyPolicyRequest request =
        new SetKeyPolicyRequest()
            .setKeyId(keyRef.getKeyId())
            .setPolicyName(POLICY_NAME)
            .setPolicy(AliKeyPolicyTranslator.toPolicyJson(policy));
    invoke(() -> kmsClient.setKeyPolicy(request));
  }

  @Override
  protected KeyPolicy doGetKeyPolicy(KeyRef keyRef) {
    GetKeyPolicyRequest request =
        new GetKeyPolicyRequest().setKeyId(keyRef.getKeyId()).setPolicyName(POLICY_NAME);
    String policy = invoke(() -> kmsClient.getKeyPolicy(request)).getBody().getPolicy();
    return AliKeyPolicyTranslator.fromPolicyJson(policy);
  }

  @Override
  protected void doTagKey(KeyRef keyRef, Map<String, String> tags) {
    TagResourceRequest request =
        new TagResourceRequest().setKeyId(keyRef.getKeyId()).setTags(toTagsJson(tags));
    invoke(() -> kmsClient.tagResource(request));
  }

  /**
   * The Encrypt API carries the plaintext as a string, so arbitrary bytes are sent base64-encoded
   * and Decrypt's result is base64-decoded. Ciphertexts therefore round-trip only through this
   * implementation.
   */
  @Override
  protected EncryptResponse doEncrypt(com.salesforce.multicloudj.kms.model.EncryptRequest request) {
    EncryptRequest nativeRequest =
        new EncryptRequest()
            .setKeyId(request.getKeyRef().getKeyId())
            .setPlaintext(Base64.getEncoder().encodeToString(request.getPlaintext()));
    if (!request.getEncryptionContext().isEmpty()) {
      nativeRequest.setEncryptionContext(request.getEncryptionContext());
    }
    EncryptResponseBody body = invoke(() -> kmsClient.encrypt(nativeRequest)).getBody();
    return EncryptResponse.builder()
        .ciphertext(Base64.getDecoder().decode(body.getCiphertextBlob()))
        .keyRef(keyRef(body.getKeyId(), null, body.getKeyVersionId()))
        .build();
  }

  @Override
  protected DecryptResponse doDecrypt(com.salesforce.multicloudj.kms.model.DecryptRequest request) {
    DecryptRequest nativeRequest =
        new DecryptRequest()
            .setCiphertextBlob(Base64.getEncoder().encodeToString(request.getCiphertext()));
    if (!request.getEncryptionContext().isEmpty()) {
      nativeRequest.setEncryptionContext(request.getEncryptionContext());
    }
    DecryptResponseBody body = invoke(() -> kmsClient.decrypt(nativeRequest)).getBody();
    return DecryptResponse.builder()
        .plaintext(Base64.getDecoder().decode(body.getPlaintext()))
        .keyRef(keyRef(body.getKeyId(), null, body.getKeyVersionId()))
        .build();
  }

  /** The KMS client holds no closeable resources; HTTP connections are pooled process-wide. */
  @Override
  public void close() {}

  private KeyRef keyRef(String keyId, String arn, String versionId) {
    return KeyRef.builder()
        .region(region)
        .keyId(keyId)
        .resourceName(arn)
        .versionId(versionId)
        .build();
  }

  private static KeyState toKeyState(String nativeState) {
    if (nativeState == null) {
      return KeyState.UNKNOWN;
    }
    return switch (nativeState) {
      case "Enabled" -> KeyState.ENABLED;
      case "Disabled" -> KeyState.DISABLED;
      case "PendingDeletion" -> KeyState.PENDING_DELETION;
      case "PendingImport" -> KeyState.PENDING_IMPORT;
      default -> KeyState.UNKNOWN;
    };
  }

  private static Instant parseInstant(String value) {
    return value == null || value.isBlank() ? null : Instant.parse(value);
  }

  private static String toTagsJson(Map<String, String> tags) {
    ArrayNode array = MAPPER.createArrayNode();
    tags.forEach(
        (key, value) -> {
          ObjectNode tag = array.addObject();
          tag.put("TagKey", key);
          tag.put("TagValue", value);
        });
    try {
      return MAPPER.writeValueAsString(array);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("failed to serialize tags", e);
    }
  }

  /** A call into the KMS client, whose methods declare the checked {@link Exception}. */
  @FunctionalInterface
  private interface KmsCall<T> {
    T call() throws Exception;
  }

  /** Pauses between retry attempts. */
  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  private <T> T invoke(KmsCall<T> call) {
    return invoke(call, AliKms::isRetryable);
  }

  /**
   * Runs a client call, retrying failures that {@code retryable} accepts as the {@link
   * RetryConfig} allows. Without a RetryConfig the call is attempted once, because the KMS client
   * does not retry by default. The last failure propagates unchanged once retries stop.
   *
   * <p>An unset maxAttempts means {@value RetryExecutor#DEFAULT_MAX_ATTEMPTS} attempts. An unset
   * mode backs off exponentially from {@value RetryExecutor#DEFAULT_INITIAL_DELAY_MILLIS} ms,
   * multiplying by {@value RetryExecutor#DEFAULT_MULTIPLIER} up to {@value
   * RetryExecutor#DEFAULT_MAX_DELAY_MILLIS} ms, and an unset EXPONENTIAL multiplier is also
   * {@value RetryExecutor#DEFAULT_MULTIPLIER}. Exponential delays get equal jitter so that clients
   * throttled together do not retry in lockstep; fixed delays are used as configured. A retry is
   * skipped when its delay would not end before totalTimeout or when totalTimeout has passed by the
   * time the delay ends, and an interrupt during the delay stops retrying with the interrupt flag
   * restored.
   */
  private <T> T invoke(KmsCall<T> call, Predicate<Throwable> retryable) {
    if (retryConfig == null) {
      return invokeOnce(call);
    }
    int maxAttempts =
        retryConfig.getMaxAttempts() != null
            ? retryConfig.getMaxAttempts()
            : RetryExecutor.DEFAULT_MAX_ATTEMPTS;
    long startNanos = nanoClock.getAsLong();
    for (int attempt = 1; ; attempt++) {
      try {
        return invokeOnce(call);
      } catch (RuntimeException e) {
        if (attempt >= maxAttempts || !retryable.test(e)) {
          throw e;
        }
        long delayMillis = retryDelayMillis(retryConfig, attempt);
        if (retryConfig.getMode() != RetryConfig.Mode.FIXED) {
          delayMillis = jitter.applyAsLong(delayMillis);
        }
        if (retryConfig.getTotalTimeout() != null) {
          long elapsedMillis = (nanoClock.getAsLong() - startNanos) / 1_000_000;
          if (delayMillis >= retryConfig.getTotalTimeout() - elapsedMillis) {
            throw e;
          }
        }
        try {
          sleeper.sleep(delayMillis);
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw e;
        }
        if (totalTimeoutReached(startNanos)) {
          throw e;
        }
      }
    }
  }

  /** A pause can overrun its delay, so the budget is checked again before the next attempt. */
  private boolean totalTimeoutReached(long startNanos) {
    Long totalTimeout = retryConfig.getTotalTimeout();
    return totalTimeout != null
        && (nanoClock.getAsLong() - startNanos) / 1_000_000 >= totalTimeout;
  }

  /**
   * Runs a client call once. Unchecked failures, including {@link TeaException}, propagate
   * unchanged; checked ones are wrapped with the original as the cause so that classification stays
   * in {@link #mapException}.
   */
  private static <T> T invokeOnce(KmsCall<T> call) {
    try {
      return call.call();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new KmsCallException(e);
    }
  }

  /**
   * A failure is retryable when the request did not get a response ({@link
   * TeaRetryableException}, which the client wraps in a {@code TeaUnretryableException} once its
   * own retries are disabled), when the error code reports throttling, or when the HTTP status is
   * 5xx, 408 or 429.
   */
  static boolean isRetryable(Throwable t) {
    TeaException tea = ErrorCodeMapping.findTeaException(t);
    if (tea == null) {
      return false;
    }
    if (tea instanceof TeaRetryableException) {
      return true;
    }
    if (isThrottlingCode(tea)) {
      return true;
    }
    return Boolean.TRUE.equals(AliRetryClassifier.classifyByStatusCode(tea.getStatusCode()));
  }

  /**
   * A failure is throttled when the error code reports throttling or the HTTP status is 429. KMS
   * rejects a throttled request before processing it, so a non-idempotent call such as createKey
   * or createAlias can be retried without creating a duplicate key or failing on an alias the
   * first attempt already created. Other failures, such as a 5xx or a lost response, can follow a
   * request that succeeded, so those calls are not retried on them.
   */
  static boolean isThrottled(Throwable t) {
    TeaException tea = ErrorCodeMapping.findTeaException(t);
    return tea != null
        && (isThrottlingCode(tea)
            || Integer.valueOf(AliRetryClassifier.HTTP_TOO_MANY_REQUESTS)
                .equals(tea.getStatusCode()));
  }

  /** The error code reports throttling when {@link ErrorCodeMapping} maps it to exhaustion. */
  private static boolean isThrottlingCode(TeaException tea) {
    return ErrorCodeMapping.getException(tea) == ResourceExhaustedException.class;
  }

  /** Returns the delay before the retry that follows the given failed attempt, counting from 1. */
  static long retryDelayMillis(RetryConfig retryConfig, int failedAttempt) {
    if (retryConfig.getMode() == RetryConfig.Mode.FIXED) {
      return retryConfig.getFixedDelayMillis();
    }
    if (retryConfig.getMode() == RetryConfig.Mode.EXPONENTIAL) {
      double multiplier =
          retryConfig.getMultiplier() == 0.0
              ? RetryExecutor.DEFAULT_MULTIPLIER
              : retryConfig.getMultiplier();
      return exponentialDelayMillis(
          retryConfig.getInitialDelayMillis(),
          multiplier,
          retryConfig.getMaxDelayMillis(),
          failedAttempt);
    }
    return exponentialDelayMillis(
        RetryExecutor.DEFAULT_INITIAL_DELAY_MILLIS,
        RetryExecutor.DEFAULT_MULTIPLIER,
        RetryExecutor.DEFAULT_MAX_DELAY_MILLIS,
        failedAttempt);
  }

  private static long exponentialDelayMillis(
      long initialDelayMillis, double multiplier, long maxDelayMillis, int failedAttempt) {
    double delay = initialDelayMillis * Math.pow(multiplier, failedAttempt - 1);
    return (long) Math.min(delay, maxDelayMillis);
  }

  /** Carries a checked exception thrown by the KMS client. */
  static final class KmsCallException extends RuntimeException {
    KmsCallException(Throwable cause) {
      super(cause);
    }
  }

  private static Client createClient(Builder builder) {
    if (builder.getRegion() == null && builder.getEndpoint() == null) {
      throw new InvalidArgumentException("region or endpoint is required");
    }
    Config config = new Config();
    URI endpoint = builder.getEndpoint();
    if (endpoint != null) {
      config.setEndpoint(endpoint.getAuthority());
      if (endpoint.getScheme() != null) {
        config.setProtocol(endpoint.getScheme());
      }
    } else {
      config.setEndpoint("kms." + builder.getRegion() + ".aliyuncs.com");
    }
    if (builder.getRegion() != null) {
      config.setRegionId(builder.getRegion());
    }
    URI proxy = builder.getProxyEndpoint();
    if (proxy != null) {
      config.setHttpProxy(proxy.toString());
      config.setHttpsProxy(proxy.toString());
    }
    RetryConfig retryConfig = builder.getRetryConfig();
    if (retryConfig != null && retryConfig.getAttemptTimeout() != null) {
      int timeout = (int) Math.min(retryConfig.getAttemptTimeout(), MAX_TIMEOUT_MILLIS);
      config.setConnectTimeout(timeout);
      config.setReadTimeout(timeout);
    }
    applyCredentials(config, builder.getCredentialsOverrider());
    try {
      return new Client(config);
    } catch (Exception e) {
      throw new KmsCallException(e);
    }
  }

  /** Without an override the SDK's default credential chain resolves credentials per request. */
  private static void applyCredentials(Config config, CredentialsOverrider overrider) {
    if (overrider == null || overrider.getType() == null) {
      try {
        config.setCredential(new com.aliyun.credentials.Client());
      } catch (Exception e) {
        throw new KmsCallException(e);
      }
      return;
    }
    if (overrider.getType() != CredentialsType.SESSION) {
      throw new UnSupportedOperationException(
          "credentials type " + overrider.getType() + " is not supported");
    }
    if (overrider.getSessionCredentialsSupplier() != null) {
      throw new UnSupportedOperationException(
          "A session credentials supplier is not supported yet for KMS");
    }
    StsCredentials credentials = overrider.getSessionCredentials();
    config.setAccessKeyId(credentials.getAccessKeyId());
    config.setAccessKeySecret(credentials.getAccessKeySecret());
    if (credentials.getSecurityToken() != null) {
      config.setSecurityToken(credentials.getSecurityToken());
      config.setType("sts");
    }
  }

  public static class Builder extends AbstractKms.Builder<AliKms, Builder> {
    private Client kmsClient;
    private Sleeper sleeper = Thread::sleep;
    private LongSupplier nanoClock = System::nanoTime;
    private LongUnaryOperator jitter = RetryExecutor::equalJitter;

    public Builder() {
      providerId(AliConstants.PROVIDER_ID);
    }

    /**
     * Supplies a preconfigured KMS client, which takes precedence over region, endpoint,
     * credentials and the retry configuration's attemptTimeout. Retries still follow the retry
     * configuration.
     *
     * @param kmsClient the client to use
     * @return An instance of self
     */
    public Builder withKmsClient(Client kmsClient) {
      this.kmsClient = kmsClient;
      return this;
    }

    Builder withSleeper(Sleeper sleeper) {
      this.sleeper = sleeper;
      return this;
    }

    Builder withNanoClock(LongSupplier nanoClock) {
      this.nanoClock = nanoClock;
      return this;
    }

    Builder withJitter(LongUnaryOperator jitter) {
      this.jitter = jitter;
      return this;
    }

    @Override
    public Builder self() {
      return this;
    }

    @Override
    public AliKms build() {
      return new AliKms(this);
    }
  }
}
