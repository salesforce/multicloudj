package com.salesforce.multicloudj.kms.ali;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.kms20160120.Client;
import com.aliyun.kms20160120.models.CreateAliasRequest;
import com.aliyun.kms20160120.models.CreateAliasResponse;
import com.aliyun.kms20160120.models.CreateKeyRequest;
import com.aliyun.kms20160120.models.CreateKeyResponse;
import com.aliyun.kms20160120.models.CreateKeyResponseBody;
import com.aliyun.kms20160120.models.CreateKeyResponseBody.CreateKeyResponseBodyKeyMetadata;
import com.aliyun.kms20160120.models.DecryptRequest;
import com.aliyun.kms20160120.models.DecryptResponse;
import com.aliyun.kms20160120.models.DecryptResponseBody;
import com.aliyun.kms20160120.models.DisableKeyRequest;
import com.aliyun.kms20160120.models.EnableKeyRequest;
import com.aliyun.kms20160120.models.EncryptRequest;
import com.aliyun.kms20160120.models.EncryptResponse;
import com.aliyun.kms20160120.models.EncryptResponseBody;
import com.aliyun.kms20160120.models.GetKeyPolicyRequest;
import com.aliyun.kms20160120.models.GetKeyPolicyResponse;
import com.aliyun.kms20160120.models.GetKeyPolicyResponseBody;
import com.aliyun.kms20160120.models.GetParametersForImportRequest;
import com.aliyun.kms20160120.models.GetParametersForImportResponse;
import com.aliyun.kms20160120.models.GetParametersForImportResponseBody;
import com.aliyun.kms20160120.models.ImportKeyMaterialRequest;
import com.aliyun.kms20160120.models.SetKeyPolicyRequest;
import com.aliyun.kms20160120.models.TagResourceRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.tea.TeaUnretryableException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.retries.RetryConfig;
import com.salesforce.multicloudj.kms.client.KmsClient;
import com.salesforce.multicloudj.kms.model.ExpirationModel;
import com.salesforce.multicloudj.kms.model.GetImportParametersRequest;
import com.salesforce.multicloudj.kms.model.ImportParameters;
import com.salesforce.multicloudj.kms.model.KeyAction;
import com.salesforce.multicloudj.kms.model.KeyGrant;
import com.salesforce.multicloudj.kms.model.KeyOrigin;
import com.salesforce.multicloudj.kms.model.KeyPolicy;
import com.salesforce.multicloudj.kms.model.KeyPrincipal;
import com.salesforce.multicloudj.kms.model.KeyRef;
import com.salesforce.multicloudj.kms.model.KeyState;
import com.salesforce.multicloudj.kms.model.PrincipalType;
import com.salesforce.multicloudj.kms.model.ProtectionLevel;
import com.salesforce.multicloudj.kms.model.WrappingAlgorithm;
import com.salesforce.multicloudj.kms.model.WrappingKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.function.LongUnaryOperator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class AliKmsTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String REGION = "cn-shanghai";
  private static final KeyRef KEY = KeyRef.builder().keyId("key-1").build();

  private Client client;
  private AliKms kms;

  @BeforeEach
  void setUp() {
    client = mock(Client.class);
    kms = new AliKms.Builder().withRegion(REGION).withKmsClient(client).build();
  }

  private static CreateKeyResponse createKeyResponse(String state) {
    return new CreateKeyResponse()
        .setBody(
            new CreateKeyResponseBody()
                .setKeyMetadata(
                    new CreateKeyResponseBodyKeyMetadata()
                        .setKeyId("key-1")
                        .setArn("acs:kms:cn-shanghai:1:key/key-1")
                        .setKeyState(state)
                        .setCreationDate("2024-05-01T10:15:30Z")
                        .setDescription("desc")));
  }

  @Test
  void providerIdAndBuilder() {
    assertEquals("ali", kms.getProviderId());
    assertEquals(AliKms.Builder.class, kms.builder().getClass());
    assertEquals("ali", new AliKms().getProviderId());
  }

  @Test
  void createKeyMapsRequestAndResponse() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("Enabled"));
    AliKms scoped =
        new AliKms.Builder()
            .withRegion(REGION)
            .withKeyContainer("kst-instance")
            .withKmsClient(client)
            .build();

    com.salesforce.multicloudj.kms.model.CreateKeyResponse response =
        scoped.createKey(
            com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder()
                .description("desc")
                .protectionLevel(ProtectionLevel.HSM)
                .tag("env", "test")
                .build());

    ArgumentCaptor<CreateKeyRequest> captor = ArgumentCaptor.forClass(CreateKeyRequest.class);
    verify(client).createKey(captor.capture());
    CreateKeyRequest sent = captor.getValue();
    assertEquals("Aliyun_AES_256", sent.getKeySpec());
    assertEquals("ENCRYPT/DECRYPT", sent.getKeyUsage());
    assertEquals("Aliyun_KMS", sent.getOrigin());
    assertEquals("HSM", sent.getProtectionLevel());
    assertEquals("desc", sent.getDescription());
    assertEquals("kst-instance", sent.getDKMSInstanceId());
    JsonNode tags = MAPPER.readTree(sent.getTags());
    assertEquals("env", tags.get(0).get("TagKey").asText());
    assertEquals("test", tags.get(0).get("TagValue").asText());
    verify(client, never()).createAlias(any());
    assertEquals(REGION, response.getKeyRef().getRegion());
    assertEquals("key-1", response.getKeyRef().getKeyId());
    assertEquals("acs:kms:cn-shanghai:1:key/key-1", response.getKeyRef().getResourceName());
    assertEquals(KeyState.ENABLED, response.getKeyState());
    assertEquals(Instant.parse("2024-05-01T10:15:30Z"), response.getCreationTime());
    assertEquals("desc", response.getDescription());
  }

  @Test
  void createKeyDefaultsOmitOptionalFields() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("PendingImport"));

    com.salesforce.multicloudj.kms.model.CreateKeyResponse response =
        kms.createKey(
            com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder()
                .origin(KeyOrigin.EXTERNAL)
                .build());

    ArgumentCaptor<CreateKeyRequest> captor = ArgumentCaptor.forClass(CreateKeyRequest.class);
    verify(client).createKey(captor.capture());
    assertEquals("EXTERNAL", captor.getValue().getOrigin());
    assertEquals("SOFTWARE", captor.getValue().getProtectionLevel());
    assertNull(captor.getValue().getDKMSInstanceId());
    assertNull(captor.getValue().getTags());
    assertNull(captor.getValue().getDescription());
    assertEquals(KeyState.PENDING_IMPORT, response.getKeyState());
  }

  @Test
  void createKeyRegistersAliasForKeyName() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("Enabled"));
    when(client.createAlias(any())).thenReturn(new CreateAliasResponse());

    kms.createKey(
        com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder().keyName("my-key").build());

    ArgumentCaptor<CreateAliasRequest> captor = ArgumentCaptor.forClass(CreateAliasRequest.class);
    verify(client).createAlias(captor.capture());
    assertEquals("alias/my-key", captor.getValue().getAliasName());
    assertEquals("key-1", captor.getValue().getKeyId());
  }

  @Test
  void createKeyMapsKeyStates() throws Exception {
    Map<String, KeyState> expected =
        Map.of(
            "Disabled", KeyState.DISABLED,
            "PendingDeletion", KeyState.PENDING_DELETION,
            "Mystery", KeyState.UNKNOWN);
    for (Map.Entry<String, KeyState> entry : expected.entrySet()) {
      when(client.createKey(any())).thenReturn(createKeyResponse(entry.getKey()));
      assertEquals(
          entry.getValue(),
          kms.createKey(com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder().build())
              .getKeyState());
    }
  }

  @Test
  void createKeySendsPolicyDocument() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("Enabled"));

    kms.createKey(
        com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder()
            .policy(
                KeyPolicy.builder()
                    .grant(
                        KeyGrant.builder()
                            .principal(KeyPrincipal.of(PrincipalType.ACCOUNT, "1234"))
                            .action(KeyAction.ALL)
                            .build())
                    .build())
            .build());

    ArgumentCaptor<CreateKeyRequest> captor = ArgumentCaptor.forClass(CreateKeyRequest.class);
    verify(client).createKey(captor.capture());
    JsonNode policy = MAPPER.readTree(captor.getValue().getPolicy());
    assertEquals("acs:ram::1234:*", policy.at("/Statement/0/Principal/RAM/0").asText());
    assertEquals("kms:*", policy.at("/Statement/0/Action/0").asText());
  }

  @Test
  void createKeyWithoutPolicyOmitsPolicy() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("Enabled"));

    kms.createKey(com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder().build());

    ArgumentCaptor<CreateKeyRequest> captor = ArgumentCaptor.forClass(CreateKeyRequest.class);
    verify(client).createKey(captor.capture());
    assertNull(captor.getValue().getPolicy());
  }

  @Test
  void createKeyRejectsMultiRegion() {
    assertThrows(
        UnSupportedOperationException.class,
        () ->
            kms.createKey(
                com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder()
                    .multiRegion(true)
                    .build()));
    verifyNoInteractions(client);
  }

  @Test
  void enableAndDisableUseKeyId() throws Exception {
    kms.enableKey(KEY);
    kms.disableKey(KEY);

    ArgumentCaptor<EnableKeyRequest> enable = ArgumentCaptor.forClass(EnableKeyRequest.class);
    ArgumentCaptor<DisableKeyRequest> disable = ArgumentCaptor.forClass(DisableKeyRequest.class);
    verify(client).enableKey(enable.capture());
    verify(client).disableKey(disable.capture());
    assertEquals("key-1", enable.getValue().getKeyId());
    assertEquals("key-1", disable.getValue().getKeyId());
  }

  @Test
  void enableAndDisableActOnTheWholeKeyEvenWithAVersion() throws Exception {
    KeyRef versioned = KEY.toBuilder().versionId("v1").build();

    kms.enableKey(versioned);
    kms.disableKey(versioned);

    ArgumentCaptor<EnableKeyRequest> enable = ArgumentCaptor.forClass(EnableKeyRequest.class);
    ArgumentCaptor<DisableKeyRequest> disable = ArgumentCaptor.forClass(DisableKeyRequest.class);
    verify(client).enableKey(enable.capture());
    verify(client).disableKey(disable.capture());
    assertEquals(KEY.getKeyId(), enable.getValue().getKeyId());
    assertEquals(KEY.getKeyId(), disable.getValue().getKeyId());
  }

  @Test
  void getImportParametersDefaultsToRsa2048AndDecodesPublicKey() throws Exception {
    byte[] der = {1, 2, 3, 4};
    when(client.getParametersForImport(any()))
        .thenReturn(
            new GetParametersForImportResponse()
                .setBody(
                    new GetParametersForImportResponseBody()
                        .setPublicKey(Base64.getEncoder().encodeToString(der))
                        .setImportToken("token")
                        .setTokenExpireTime("2030-01-02T03:04:05Z")));

    ImportParameters parameters =
        kms.getImportParameters(GetImportParametersRequest.builder().keyRef(KEY).build());

    ArgumentCaptor<GetParametersForImportRequest> captor =
        ArgumentCaptor.forClass(GetParametersForImportRequest.class);
    verify(client).getParametersForImport(captor.capture());
    assertEquals("key-1", captor.getValue().getKeyId());
    assertEquals("RSAES_OAEP_SHA_256", captor.getValue().getWrappingAlgorithm());
    assertEquals("RSA_2048", captor.getValue().getWrappingKeySpec());
    assertArrayEquals(der, parameters.getWrappingPublicKey());
    assertEquals("token", parameters.getImportToken());
    assertEquals(Instant.parse("2030-01-02T03:04:05Z"), parameters.getTokenExpiry());
    assertEquals(WrappingAlgorithm.RSAES_OAEP_SHA_256, parameters.getWrappingAlgorithm());
    assertEquals(WrappingKeySpec.RSA_2048, parameters.getWrappingKeySpec());
    assertSame(KEY, parameters.getKeyRef());
  }

  @Test
  void getImportParametersAcceptsExplicitRsa2048() throws Exception {
    when(client.getParametersForImport(any()))
        .thenReturn(
            new GetParametersForImportResponse()
                .setBody(
                    new GetParametersForImportResponseBody()
                        .setPublicKey(Base64.getEncoder().encodeToString(new byte[] {1}))
                        .setImportToken("t")));

    ImportParameters parameters =
        kms.getImportParameters(
            GetImportParametersRequest.builder()
                .keyRef(KEY)
                .wrappingKeySpec(WrappingKeySpec.RSA_2048)
                .build());

    assertEquals(WrappingKeySpec.RSA_2048, parameters.getWrappingKeySpec());
    assertNull(parameters.getTokenExpiry());
  }

  @Test
  void getImportParametersRejectsLargerWrappingKeySpecs() {
    for (WrappingKeySpec spec :
        new WrappingKeySpec[] {WrappingKeySpec.RSA_3072, WrappingKeySpec.RSA_4096}) {
      assertThrows(
          UnSupportedOperationException.class,
          () ->
              kms.getImportParameters(
                  GetImportParametersRequest.builder().keyRef(KEY).wrappingKeySpec(spec).build()));
    }
    verifyNoInteractions(client);
  }

  @Test
  void getImportParametersRejectsAesKeyWrap() {
    assertThrows(
        UnSupportedOperationException.class,
        () ->
            kms.getImportParameters(
                GetImportParametersRequest.builder()
                    .keyRef(KEY)
                    .wrappingAlgorithm(WrappingAlgorithm.RSA_AES_KEY_WRAP_SHA_256)
                    .build()));
    verifyNoInteractions(client);
  }

  @Test
  void importKeyMaterialEncodesMaterialAndExpiry() throws Exception {
    byte[] wrapped = {9, 8, 7};
    Instant validTo = Instant.ofEpochSecond(1_900_000_000L);

    KeyRef result =
        kms.importKeyMaterial(
            com.salesforce.multicloudj.kms.model.ImportKeyMaterialRequest.builder()
                .keyRef(KEY)
                .importToken("token")
                .wrappedKeyMaterial(wrapped)
                .expirationModel(ExpirationModel.KEY_MATERIAL_EXPIRES)
                .validTo(validTo)
                .build());

    ArgumentCaptor<ImportKeyMaterialRequest> captor =
        ArgumentCaptor.forClass(ImportKeyMaterialRequest.class);
    verify(client).importKeyMaterial(captor.capture());
    assertEquals("key-1", captor.getValue().getKeyId());
    assertEquals("token", captor.getValue().getImportToken());
    assertEquals(
        Base64.getEncoder().encodeToString(wrapped), captor.getValue().getEncryptedKeyMaterial());
    assertEquals(1_900_000_000L, captor.getValue().getKeyMaterialExpireUnix());
    assertSame(KEY, result);
  }

  @Test
  void importKeyMaterialWithoutExpiryUsesZero() throws Exception {
    kms.importKeyMaterial(
        com.salesforce.multicloudj.kms.model.ImportKeyMaterialRequest.builder()
            .keyRef(KEY)
            .importToken("token")
            .wrappedKeyMaterial(new byte[] {1})
            .build());

    ArgumentCaptor<ImportKeyMaterialRequest> captor =
        ArgumentCaptor.forClass(ImportKeyMaterialRequest.class);
    verify(client).importKeyMaterial(captor.capture());
    assertEquals(0L, captor.getValue().getKeyMaterialExpireUnix());
  }

  @Test
  void setAndGetKeyPolicyRoundTripThroughNativeDocument() throws Exception {
    KeyPolicy policy =
        KeyPolicy.builder()
            .grant(
                KeyGrant.builder()
                    .principal(KeyPrincipal.of(PrincipalType.IDENTITY, "acs:ram::1:role/a"))
                    .action(KeyAction.ENCRYPT)
                    .action(KeyAction.DECRYPT)
                    .build())
            .build();

    kms.setKeyPolicy(KEY, policy);

    ArgumentCaptor<SetKeyPolicyRequest> captor = ArgumentCaptor.forClass(SetKeyPolicyRequest.class);
    verify(client).setKeyPolicy(captor.capture());
    assertEquals("key-1", captor.getValue().getKeyId());
    assertEquals("default", captor.getValue().getPolicyName());

    when(client.getKeyPolicy(any()))
        .thenReturn(
            new GetKeyPolicyResponse()
                .setBody(new GetKeyPolicyResponseBody().setPolicy(captor.getValue().getPolicy())));
    assertEquals(policy, kms.getKeyPolicy(KEY));

    ArgumentCaptor<GetKeyPolicyRequest> get = ArgumentCaptor.forClass(GetKeyPolicyRequest.class);
    verify(client).getKeyPolicy(get.capture());
    assertEquals("key-1", get.getValue().getKeyId());
    assertEquals("default", get.getValue().getPolicyName());
  }

  @Test
  void policyCapabilitiesAllowOnlyEncryptionContextConditions() {
    var capabilities = kms.getPolicyCapabilities();

    assertTrue(capabilities.isSupportsDeny());
    assertEquals(
        java.util.EnumSet.of(
            com.salesforce.multicloudj.kms.model.ConditionAttribute.ENCRYPTION_CONTEXT),
        capabilities.getSupportedConditionAttributes());
    assertEquals(
        java.util.EnumSet.of(PrincipalType.IDENTITY, PrincipalType.ACCOUNT),
        capabilities.getSupportedPrincipalTypes());
    assertEquals(
        java.util.EnumSet.of(
            KeyAction.ENCRYPT,
            KeyAction.DECRYPT,
            KeyAction.GENERATE_DATA_KEY,
            KeyAction.REENCRYPT,
            KeyAction.DESCRIBE,
            KeyAction.MANAGE,
            KeyAction.MANAGE_STATE,
            KeyAction.MANAGE_POLICY,
            KeyAction.MANAGE_TAGS,
            KeyAction.IMPORT_KEY_MATERIAL,
            KeyAction.ALL),
        capabilities.getSupportedActions());
    assertEquals(false, kms.supportsMultiRegionKeys());
  }

  @Test
  void setKeyPolicyRejectsConditions() {
    KeyPolicy policy =
        KeyPolicy.builder()
            .grant(
                KeyGrant.builder()
                    .principal(KeyPrincipal.of(PrincipalType.IDENTITY, "r"))
                    .action(KeyAction.DECRYPT)
                    .condition(
                        com.salesforce.multicloudj.kms.model.KeyCondition.builder()
                            .operator(
                                com.salesforce.multicloudj.kms.model.ConditionOperator
                                    .STRING_EQUALS)
                            .attribute(
                                com.salesforce.multicloudj.kms.model.ConditionAttribute.NATIVE)
                            .key("k")
                            .value("v")
                            .build())
                    .build())
            .build();

    assertThrows(UnSupportedOperationException.class, () -> kms.setKeyPolicy(KEY, policy));
    verifyNoInteractions(client);
  }

  @Test
  void tagKeySendsTagsAsJsonArray() throws Exception {
    kms.tagKey(KEY, Map.of("env", "prod"));

    ArgumentCaptor<TagResourceRequest> captor = ArgumentCaptor.forClass(TagResourceRequest.class);
    verify(client).tagResource(captor.capture());
    assertEquals("key-1", captor.getValue().getKeyId());
    JsonNode tags = MAPPER.readTree(captor.getValue().getTags());
    assertEquals(1, tags.size());
    assertEquals("env", tags.get(0).get("TagKey").asText());
    assertEquals("prod", tags.get(0).get("TagValue").asText());
  }

  @Test
  void encryptBase64EncodesPlaintextAndDecodesCiphertext() throws Exception {
    byte[] plaintext = "secret".getBytes(StandardCharsets.UTF_8);
    byte[] ciphertext = {5, 6, 7, 8};
    when(client.encrypt(any()))
        .thenReturn(
            new EncryptResponse()
                .setBody(
                    new EncryptResponseBody()
                        .setKeyId("key-1")
                        .setKeyVersionId("ver-1")
                        .setCiphertextBlob(Base64.getEncoder().encodeToString(ciphertext))));

    com.salesforce.multicloudj.kms.model.EncryptResponse response =
        kms.encrypt(
            com.salesforce.multicloudj.kms.model.EncryptRequest.builder()
                .keyRef(KEY)
                .plaintext(plaintext)
                .encryptionContextEntry("purpose", "test")
                .build());

    ArgumentCaptor<EncryptRequest> captor = ArgumentCaptor.forClass(EncryptRequest.class);
    verify(client).encrypt(captor.capture());
    assertEquals("key-1", captor.getValue().getKeyId());
    assertEquals(Base64.getEncoder().encodeToString(plaintext), captor.getValue().getPlaintext());
    assertEquals(Map.of("purpose", "test"), captor.getValue().getEncryptionContext());
    assertArrayEquals(ciphertext, response.getCiphertext());
    assertEquals("key-1", response.getKeyRef().getKeyId());
    assertEquals("ver-1", response.getKeyRef().getVersionId());
  }

  @Test
  void encryptOmitsEmptyEncryptionContext() throws Exception {
    when(client.encrypt(any()))
        .thenReturn(
            new EncryptResponse()
                .setBody(
                    new EncryptResponseBody()
                        .setKeyId("key-1")
                        .setCiphertextBlob(Base64.getEncoder().encodeToString(new byte[] {1}))));

    kms.encrypt(
        com.salesforce.multicloudj.kms.model.EncryptRequest.builder()
            .keyRef(KEY)
            .plaintext(new byte[] {1})
            .build());

    ArgumentCaptor<EncryptRequest> captor = ArgumentCaptor.forClass(EncryptRequest.class);
    verify(client).encrypt(captor.capture());
    assertNull(captor.getValue().getEncryptionContext());
  }

  @Test
  void decryptReEncodesCiphertextAndDecodesPlaintext() throws Exception {
    byte[] plaintext = {0, 1, 2, (byte) 0xff};
    byte[] ciphertext = {5, 6, 7, 8};
    when(client.decrypt(any()))
        .thenReturn(
            new DecryptResponse()
                .setBody(
                    new DecryptResponseBody()
                        .setKeyId("key-1")
                        .setKeyVersionId("ver-1")
                        .setPlaintext(Base64.getEncoder().encodeToString(plaintext))));

    com.salesforce.multicloudj.kms.model.DecryptResponse response =
        kms.decrypt(
            com.salesforce.multicloudj.kms.model.DecryptRequest.builder()
                .ciphertext(ciphertext)
                .encryptionContextEntry("purpose", "test")
                .build());

    ArgumentCaptor<DecryptRequest> captor = ArgumentCaptor.forClass(DecryptRequest.class);
    verify(client).decrypt(captor.capture());
    assertEquals(
        Base64.getEncoder().encodeToString(ciphertext), captor.getValue().getCiphertextBlob());
    assertEquals(Map.of("purpose", "test"), captor.getValue().getEncryptionContext());
    assertArrayEquals(plaintext, response.getPlaintext());
    assertEquals("key-1", response.getKeyRef().getKeyId());
    assertEquals("ver-1", response.getKeyRef().getVersionId());
  }

  @Test
  void teaExceptionsPropagateFromDriverAndAreMappedByClient() throws Exception {
    TeaException notFound = new TeaException();
    notFound.setCode("Forbidden.KeyNotFound");
    notFound.setStatusCode(404);
    org.mockito.Mockito.doThrow(notFound).when(client).enableKey(any());

    assertSame(notFound, assertThrows(TeaException.class, () -> kms.enableKey(KEY)));

    try (KmsClient publicClient = new KmsClient(kms) {}) {
      assertThrows(ResourceNotFoundException.class, () -> publicClient.enableKey(KEY));
    }
  }

  @Test
  void checkedExceptionsAreWrappedWithOriginalCause() throws Exception {
    TeaException notFound = new TeaException();
    notFound.setCode("EntityNotExist.Key");
    Exception checked = new Exception("checked", notFound);
    org.mockito.Mockito.doThrow(checked).when(client).disableKey(any());

    RuntimeException thrown = assertThrows(RuntimeException.class, () -> kms.disableKey(KEY));

    assertEquals(AliKms.KmsCallException.class, thrown.getClass());
    assertSame(checked, thrown.getCause());
    SubstrateSdkException mapped = kms.mapException(thrown);
    assertEquals(ResourceNotFoundException.class, mapped.getClass());
  }

  @Test
  void publicClientValidationErrorsAreInvalidArgument() throws Exception {
    try (KmsClient publicClient = new KmsClient(kms) {}) {
      assertThrows(
          InvalidArgumentException.class, () -> publicClient.enableKey(KeyRef.builder().build()));
    }
  }

  @Test
  void setKeyPolicyRejectsServicePrincipals() {
    KeyPolicy policy =
        KeyPolicy.builder()
            .grant(
                KeyGrant.builder()
                    .principal(KeyPrincipal.of(PrincipalType.IDENTITY, "ecs.aliyuncs.com"))
                    .action(KeyAction.DECRYPT)
                    .build())
            .build();

    assertThrows(UnSupportedOperationException.class, () -> kms.setKeyPolicy(KEY, policy));
    verifyNoInteractions(client);
  }

  @Test
  void buildWithoutRegionOrEndpointFails() {
    assertThrows(InvalidArgumentException.class, () -> new AliKms.Builder().build());
  }

  @Test
  void closeDoesNotFail() {
    kms.close();
  }

  // ---- retry configuration ----

  private static TeaException teaError(String code, int status) {
    TeaException e = new TeaException();
    e.setCode(code);
    e.setStatusCode(status);
    return e;
  }

  private AliKms retryingKms(RetryConfig retryConfig, List<Long> sleeps) {
    return retryingKms(retryConfig, sleeps, LongUnaryOperator.identity());
  }

  private AliKms retryingKms(
      RetryConfig retryConfig, List<Long> sleeps, LongUnaryOperator jitter) {
    return new AliKms.Builder()
        .withRegion(REGION)
        .withKmsClient(client)
        .withRetryConfig(retryConfig)
        .withSleeper(sleeps::add)
        .withJitter(jitter)
        .build();
  }

  @Test
  void failuresAreNotRetriedWithoutRetryConfig() throws Exception {
    doThrow(teaError("InternalFailure", 503)).when(client).enableKey(any());

    assertThrows(TeaException.class, () -> kms.enableKey(KEY));

    verify(client, times(1)).enableKey(any());
  }

  @Test
  void exponentialRetriesUseDefaultMultiplierCappedAtMaxDelay() throws Exception {
    doThrow(teaError("InternalFailure", 503))
        .doThrow(teaError("ServiceUnavailable", 500))
        .doThrow(teaError("InternalFailure", 503))
        .doReturn(null)
        .when(client)
        .enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder()
                .mode(RetryConfig.Mode.EXPONENTIAL)
                .maxAttempts(4)
                .initialDelayMillis(100)
                .maxDelayMillis(300)
                .build(),
            sleeps);

    retrying.enableKey(KEY);

    verify(client, times(4)).enableKey(any());
    assertEquals(List.of(100L, 200L, 300L), sleeps);
  }

  @Test
  void fixedRetriesStopAtMaxAttemptsAndRethrowLastFailure() throws Exception {
    TeaException last = teaError("InternalFailure", 503);
    doThrow(teaError("InternalFailure", 503)).doThrow(last).when(client).enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder()
                .mode(RetryConfig.Mode.FIXED)
                .maxAttempts(2)
                .fixedDelayMillis(50)
                .build(),
            sleeps);

    assertSame(last, assertThrows(TeaException.class, () -> retrying.enableKey(KEY)));

    verify(client, times(2)).enableKey(any());
    assertEquals(List.of(50L), sleeps);
  }

  @Test
  void unsetMaxAttemptsMakesThreeAttempts() throws Exception {
    doThrow(teaError("InternalFailure", 503)).when(client).enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder().mode(RetryConfig.Mode.FIXED).fixedDelayMillis(10).build(),
            sleeps);

    assertThrows(TeaException.class, () -> retrying.enableKey(KEY));

    verify(client, times(3)).enableKey(any());
  }

  @Test
  void nonRetryableFailuresAreAttemptedOnce() throws Exception {
    doThrow(teaError("InvalidParameter", 400)).when(client).enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder()
                .mode(RetryConfig.Mode.FIXED)
                .maxAttempts(3)
                .fixedDelayMillis(10)
                .build(),
            sleeps);

    assertThrows(TeaException.class, () -> retrying.enableKey(KEY));

    verify(client, times(1)).enableKey(any());
    assertTrue(sleeps.isEmpty());
  }

  @Test
  void throttlingAndNetworkFailuresAreRetried() throws Exception {
    doThrow(teaError("Throttling.User", 400))
        .doThrow(new TeaUnretryableException(new TeaRetryableException()))
        .doReturn(null)
        .when(client)
        .enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder()
                .mode(RetryConfig.Mode.FIXED)
                .maxAttempts(3)
                .fixedDelayMillis(10)
                .build(),
            sleeps);

    retrying.enableKey(KEY);

    verify(client, times(3)).enableKey(any());
  }

  @Test
  void retriesStopWhenTheNextDelayWouldExceedTotalTimeout() throws Exception {
    doThrow(teaError("InternalFailure", 503)).when(client).enableKey(any());
    long[] nowNanos = {0};
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        new AliKms.Builder()
            .withRegion(REGION)
            .withKmsClient(client)
            .withRetryConfig(
                RetryConfig.builder()
                    .mode(RetryConfig.Mode.FIXED)
                    .maxAttempts(10)
                    .fixedDelayMillis(100)
                    .totalTimeout(250L)
                    .build())
            .withNanoClock(() -> nowNanos[0])
            .withSleeper(
                millis -> {
                  sleeps.add(millis);
                  nowNanos[0] += millis * 1_000_000;
                })
            .build();

    assertThrows(TeaException.class, () -> retrying.enableKey(KEY));

    verify(client, times(3)).enableKey(any());
    assertEquals(List.of(100L, 100L), sleeps);
  }

  @Test
  void retriesStopWhenADelayOverrunsTotalTimeout() throws Exception {
    TeaException failure = teaError("InternalFailure", 503);
    doThrow(failure).doReturn(null).when(client).enableKey(any());
    long[] nowNanos = {0};
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        new AliKms.Builder()
            .withRegion(REGION)
            .withKmsClient(client)
            .withRetryConfig(
                RetryConfig.builder()
                    .mode(RetryConfig.Mode.FIXED)
                    .maxAttempts(3)
                    .fixedDelayMillis(50)
                    .totalTimeout(200L)
                    .build())
            .withNanoClock(() -> nowNanos[0])
            .withSleeper(
                millis -> {
                  sleeps.add(millis);
                  nowNanos[0] += (millis + 500) * 1_000_000;
                })
            .build();

    assertSame(failure, assertThrows(TeaException.class, () -> retrying.enableKey(KEY)));

    verify(client, times(1)).enableKey(any());
    assertEquals(List.of(50L), sleeps);
  }

  @Test
  void interruptDuringRetryDelayStopsRetrying() throws Exception {
    TeaException failure = teaError("InternalFailure", 503);
    doThrow(failure).when(client).enableKey(any());
    AliKms retrying =
        new AliKms.Builder()
            .withRegion(REGION)
            .withKmsClient(client)
            .withRetryConfig(
                RetryConfig.builder()
                    .mode(RetryConfig.Mode.FIXED)
                    .maxAttempts(3)
                    .fixedDelayMillis(100)
                    .build())
            .withSleeper(
                millis -> {
                  throw new InterruptedException();
                })
            .build();

    try {
      assertSame(failure, assertThrows(TeaException.class, () -> retrying.enableKey(KEY)));
      assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    verify(client, times(1)).enableKey(any());
  }

  @Test
  void unsetModeBacksOffExponentiallyFromTheDefaultDelay() throws Exception {
    doThrow(teaError("InternalFailure", 503))
        .doThrow(teaError("InternalFailure", 503))
        .doThrow(teaError("InternalFailure", 503))
        .doReturn(null)
        .when(client)
        .enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying = retryingKms(RetryConfig.builder().maxAttempts(4).build(), sleeps);

    retrying.enableKey(KEY);

    verify(client, times(4)).enableKey(any());
    assertEquals(List.of(100L, 200L, 400L), sleeps);
  }

  @Test
  void jitterAppliesToExponentialDelays() throws Exception {
    doThrow(teaError("InternalFailure", 503))
        .doThrow(teaError("InternalFailure", 503))
        .doReturn(null)
        .when(client)
        .enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(RetryConfig.builder().maxAttempts(3).build(), sleeps, delay -> delay / 2);

    retrying.enableKey(KEY);

    assertEquals(List.of(50L, 100L), sleeps);
  }

  @Test
  void jitterDoesNotApplyToFixedDelays() throws Exception {
    doThrow(teaError("InternalFailure", 503)).doReturn(null).when(client).enableKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying =
        retryingKms(
            RetryConfig.builder()
                .mode(RetryConfig.Mode.FIXED)
                .maxAttempts(2)
                .fixedDelayMillis(50)
                .build(),
            sleeps,
            delay -> delay / 2);

    retrying.enableKey(KEY);

    assertEquals(List.of(50L), sleeps);
  }

  @Test
  void createKeyIsRetriedOnlyWhileThrottled() throws Exception {
    TeaException serverError = teaError("InternalFailure", 503);
    doThrow(teaError("Throttling.User", 400))
        .doThrow(teaError("TooManyRequests", 429))
        .doThrow(serverError)
        .when(client)
        .createKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying = retryingKms(RetryConfig.builder().maxAttempts(5).build(), sleeps);

    assertSame(
        serverError,
        assertThrows(
            TeaException.class,
            () ->
                retrying.createKey(
                    com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder().build())));

    verify(client, times(3)).createKey(any());
  }

  @Test
  void createKeyIsNotRetriedOnNetworkFailure() throws Exception {
    doThrow(new TeaUnretryableException(new TeaRetryableException()))
        .when(client)
        .createKey(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying = retryingKms(RetryConfig.builder().maxAttempts(3).build(), sleeps);

    assertThrows(
        TeaUnretryableException.class,
        () ->
            retrying.createKey(
                com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder().build()));

    verify(client, times(1)).createKey(any());
    assertTrue(sleeps.isEmpty());
  }

  @Test
  void createAliasIsRetriedOnlyWhileThrottled() throws Exception {
    when(client.createKey(any())).thenReturn(createKeyResponse("Enabled"));
    TeaException serverError = teaError("InternalFailure", 503);
    doThrow(teaError("Throttling.User", 400)).doThrow(serverError).when(client).createAlias(any());
    List<Long> sleeps = new ArrayList<>();
    AliKms retrying = retryingKms(RetryConfig.builder().maxAttempts(5).build(), sleeps);

    assertSame(
        serverError,
        assertThrows(
            TeaException.class,
            () ->
                retrying.createKey(
                    com.salesforce.multicloudj.kms.model.CreateKeyRequest.builder()
                        .keyName("my-key")
                        .build())));

    verify(client, times(1)).createKey(any());
    verify(client, times(2)).createAlias(any());
  }
}
