package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.CreateRoleRequest;
import com.aliyun.ram20150501.models.CreateRoleResponse;
import com.aliyun.ram20150501.models.CreateRoleResponseBody;
import com.aliyun.ram20150501.models.CreateRoleResponseBody.CreateRoleResponseBodyRole;
import com.aliyun.ram20150501.models.DeleteRoleRequest;
import com.aliyun.ram20150501.models.GetRoleRequest;
import com.aliyun.ram20150501.models.GetRoleResponse;
import com.aliyun.ram20150501.models.GetRoleResponseBody;
import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.UpdateRoleRequest;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.tea.TeaUnretryableException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnSupportedOperationException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.client.IamClient;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import com.salesforce.multicloudj.iam.model.CreateOptions;
import com.salesforce.multicloudj.iam.model.TrustConfiguration;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class AliIamTest {

  @Test
  void providerIdIsAli() {
    assertEquals("ali", new AliIam().getProviderId());
    assertEquals("ali", new AliIam.Builder().build().getProviderId());
  }

  @Test
  void builderReturnsAliBuilder() {
    assertEquals(AliIam.Builder.class, new AliIam().builder().getClass());
  }

  @Test
  void serviceLoaderDiscoversAliIam() {
    boolean found = false;
    for (AbstractIam provider : ServiceLoader.load(AbstractIam.class)) {
      found |= provider instanceof AliIam;
    }
    assertTrue(found);
    assertDoesNotThrow(() -> IamClient.builder("ali"));
  }

  @Test
  void injectedClientIsRetained() {
    Client client = mock(Client.class);
    AliIam iam = new AliIam.Builder().withRamClient(client).build();
    assertSame(client, iam.getRamClient());
    verifyNoInteractions(client);
  }

  @Test
  void clientIsConstructedWhenNoneIsInjected() {
    assertNotNull(
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.SESSION)
                    .withSessionCredentials(new StsCredentials("id", "secret", null))
                    .build())
            .build()
            .getRamClient());
  }

  @Test
  void injectedClientSuppressesConstructionAndCredentialValidation() {
    Client client = mock(Client.class);
    AliIam iam =
        new AliIam.Builder()
            .withRamClient(client)
            .withEndpoint(URI.create("not-a-valid-endpoint"))
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).build())
            .build();

    assertSame(client, iam.getRamClient());
  }

  @Test
  void unsupportedCredentialsFailBuildWhenNoClientIsInjected() {
    AliIam.Builder builder =
        new AliIam.Builder()
            .withCredentialsOverrider(
                new CredentialsOverrider.Builder(CredentialsType.ASSUME_ROLE).build());

    assertThrows(UnSupportedOperationException.class, builder::build);
  }

  @Test
  void closeIsIdempotentWithAndWithoutInjectedClient() {
    Client client = mock(Client.class);
    AliIam withClient = new AliIam.Builder().withRamClient(client).build();
    AliIam withoutClient = new AliIam.Builder().build();
    assertDoesNotThrow(
        () -> {
          withClient.close();
          withClient.close();
          withoutClient.close();
          withoutClient.close();
        });
    verifyNoInteractions(client);
  }

  private static AliIam newIam() {
    return new AliIam.Builder().build();
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  @Test
  void mapExceptionReturnsSubstrateExceptionUnchanged() {
    InvalidArgumentException original = new InvalidArgumentException("bad");
    assertSame(original, newIam().mapException(original));
  }

  @Test
  void mapExceptionClassifiesTeaExceptionThrownByMockedClient() throws Exception {
    Client client = mock(Client.class);
    TeaException thrown = tea("EntityNotExist.Role", 404);
    when(client.getRole(any())).thenThrow(thrown);

    RuntimeException caught =
        assertThrows(RuntimeException.class, () -> client.getRole(new GetRoleRequest()));
    SubstrateSdkException mapped = newIam().mapException(caught);

    assertEquals(ResourceNotFoundException.class, mapped.getClass());
    assertSame(thrown, mapped.getCause());
    assertFalse(mapped.isRetryable());
  }

  @Test
  void mapExceptionClassifiesTeaExceptionInsideCarrierAndDeeperChain() {
    TeaException thrown = tea("LimitExceeded.Role.Policy", 409);
    SubstrateSdkException viaCarrier = newIam().mapException(new RamCallException(thrown));
    SubstrateSdkException viaChain =
        newIam().mapException(new RuntimeException(new IllegalStateException(thrown)));

    assertEquals(ResourceExhaustedException.class, viaCarrier.getClass());
    assertEquals(ResourceExhaustedException.class, viaChain.getClass());
    assertFalse(viaCarrier.isRetryable());
  }

  @Test
  void mapExceptionBeyondDepthBoundIsUnknown() {
    Throwable chain = tea("EntityNotExist.Role", 404);
    for (int i = 0; i < 8; i++) {
      chain = new RuntimeException(chain);
    }
    assertEquals(UnknownException.class, newIam().mapException(chain).getClass());
  }

  @Test
  void mapExceptionReturnsASubstrateExceptionFoundInTheCauseChain() {
    UnAuthorizedException failure = new UnAuthorizedException("token service unavailable");

    assertSame(failure, newIam().mapException(new RuntimeException(failure)));
    assertSame(
        failure, newIam().mapException(new RuntimeException(new IllegalStateException(failure))));
    TeaException codeless = new TeaException();
    codeless.setStatusCode(500);
    codeless.initCause(failure);
    assertSame(failure, newIam().mapException(codeless));
  }

  @Test
  void mapExceptionPrefersACodedTeaExceptionOverADeeperSubstrateException() {
    TeaException coded = tea("EntityNotExist.Role", 404);
    coded.initCause(new UnAuthorizedException("unrelated"));

    SubstrateSdkException mapped = newIam().mapException(new RuntimeException(coded));

    assertEquals(ResourceNotFoundException.class, mapped.getClass());
  }

  @Test
  void mapExceptionIgnoresASubstrateExceptionBeyondTheDepthBound() {
    Throwable chain = new UnAuthorizedException("too deep");
    for (int i = 0; i < 8; i++) {
      chain = new RuntimeException(chain);
    }

    assertEquals(UnknownException.class, newIam().mapException(chain).getClass());
  }

  @Test
  void mapExceptionKeepsThePlainRuntimeExceptionCauseWhenNoSubstrateExceptionExists() {
    RuntimeException supplierFailure = new IllegalStateException("supplier broke");
    RuntimeException wrapped = new RuntimeException(supplierFailure);

    SubstrateSdkException mapped = newIam().mapException(wrapped);

    assertEquals(UnknownException.class, mapped.getClass());
    assertSame(wrapped, mapped.getCause());
  }

  @Test
  void mapExceptionPlainRuntimeExceptionIsUnknown() {
    RuntimeException original = new RuntimeException("boom");
    SubstrateSdkException mapped = newIam().mapException(original);
    assertEquals(UnknownException.class, mapped.getClass());
    assertSame(original, mapped.getCause());
  }

  @Test
  void mapExceptionCodelessTeaChainIsUnknownWithStatusHint() {
    SubstrateSdkException mapped = newIam().mapException(new RamCallException(tea(null, 407)));
    assertEquals(UnknownException.class, mapped.getClass());
    assertFalse(mapped.isRetryable());
  }

  @ParameterizedTest
  @CsvSource({
    "LimitExceeded.Role.Policy,409,false",
    "DeleteConflict.Policy.Role,409,false",
    "EntityNotExist.Role,404,false",
    "InvalidParameter,400,false",
    "InternalError,500,true",
    "InternalError,429,true"
  })
  void mapExceptionRetryHintComesFromStatusForNonThrottlingCodes(
      String code, int status, boolean retryable) {
    SubstrateSdkException mapped = newIam().mapException(tea(code, status));
    assertEquals(retryable, mapped.isRetryable());
  }

  @ParameterizedTest
  @CsvSource({
    "Throttling,400",
    "Throttling,403",
    "Throttling,409",
    "Throttling,429",
    "Throttling,503",
    "Throttling.User,400",
    "Throttling.User,429",
    "Throttling.User,503"
  })
  void mapExceptionThrottlingIsRetryableRegardlessOfStatus(String code, int status) {
    SubstrateSdkException mapped = newIam().mapException(tea(code, status));
    assertEquals(ResourceExhaustedException.class, mapped.getClass());
    assertTrue(mapped.isRetryable());
  }

  @Test
  void mapExceptionThrottlingInsideCarrierIsRetryable() {
    SubstrateSdkException mapped =
        newIam().mapException(new RamCallException(new Exception(tea("Throttling.Api", 400))));
    assertTrue(mapped.isRetryable());
  }

  @Test
  void mapExceptionConflictAndLimitAreNotRetryable() {
    SubstrateSdkException conflict = newIam().mapException(tea("DeleteConflict.Policy.Role", 409));
    SubstrateSdkException limit = newIam().mapException(tea("LimitExceeded.Role.Policy", 409));
    assertEquals(ResourceConflictException.class, conflict.getClass());
    assertFalse(conflict.isRetryable());
    assertEquals(ResourceExhaustedException.class, limit.getClass());
    assertFalse(limit.isRetryable());
  }

  /**
   * The Tea client reports a timed-out or refused request as a TeaUnretryableException wrapping a
   * code-less TeaRetryableException wrapping the transport failure. It has no error code or status,
   * so the failure maps to UnknownException, which is retryable by default.
   */
  @ParameterizedTest
  @MethodSource("transportFailures")
  void mapExceptionTransportFailureFromTheTeaClientIsRetryable(IOException transport) {
    TeaRetryableException retryable = new TeaRetryableException(transport);
    TeaUnretryableException failure = new TeaUnretryableException(retryable);

    SubstrateSdkException mapped = newIam().mapException(failure);

    assertEquals(UnknownException.class, mapped.getClass());
    assertTrue(mapped.isRetryable());
    assertSame(failure, mapped.getCause());
  }

  static Stream<IOException> transportFailures() {
    return Stream.of(
        new SocketTimeoutException("Read timed out"),
        new ConnectException("Connect timed out"));
  }

  @Test
  void mapExceptionTeaExceptionWinsOverTimeoutHint() {
    TeaException tea = tea("InvalidParameter", 400);
    tea.initCause(new SocketTimeoutException("x"));
    assertFalse(newIam().mapException(tea).isRetryable());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "InvalidAccessKeyId.NotFound",
        "InvalidSecurityToken.Expired",
        "SignatureDoesNotMatch",
        "Forbidden.RAM",
        "NoPermission",
        "AuthenticationFail"
      })
  void mapExceptionAuthCodesAreUnauthorized(String code) {
    assertEquals(UnAuthorizedException.class, newIam().mapException(tea(code, 403)).getClass());
  }

  static Stream<String> invalidRoleNames() {
    return Stream.of(null, "", " ", "has space", "ünï", "a".repeat(65));
  }

  private static IamClient clientFor(Client ramClient) {
    return new IamClient(new AliIam.Builder().withRamClient(ramClient).build()) {};
  }

  private static GetRoleResponse role(String arn) {
    return new GetRoleResponse()
        .setBody(new GetRoleResponseBody().setRole(new GetRoleResponseBodyRole().setArn(arn)));
  }

  @Test
  void getIdentityReturnsTheRoleArn() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenReturn(role("acs:ram::1234567890:role/r"));

    String arn = clientFor(ram).getIdentity("r", "1234567890", null);

    assertEquals("acs:ram::1234567890:role/r", arn);

    ArgumentCaptor<GetRoleRequest> captor = ArgumentCaptor.forClass(GetRoleRequest.class);
    verify(ram).getRole(captor.capture());
    assertEquals("r", captor.getValue().getRoleName());
  }

  @Test
  void getIdentityOfMissingRoleMapsToNotFound() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));

    assertThrows(
        ResourceNotFoundException.class, () -> clientFor(ram).getIdentity("r", "1234567890", null));
  }

  @ParameterizedTest
  @MethodSource("invalidRoleNames")
  void getIdentityRejectsInvalidRoleNamesBeforeAnyRamCall(String name) {
    Client ram = mock(Client.class);

    assertThrows(
        InvalidArgumentException.class, () -> clientFor(ram).getIdentity(name, "1234567890", null));
    verifyNoInteractions(ram);
  }

  @Test
  void getIdentityFailsClosedWhenTheArnIsMissing() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenReturn(role(null)).thenReturn(role(" ")).thenReturn(null);

    for (int i = 0; i < 3; i++) {
      assertThrows(
          UnknownException.class, () -> clientFor(ram).getIdentity("r", "1234567890", null));
    }
  }

  @Test
  void deleteIdentityIssuesOneDeleteRoleForTheRole() throws Exception {
    Client ram = mock(Client.class);

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    ArgumentCaptor<DeleteRoleRequest> captor = ArgumentCaptor.forClass(DeleteRoleRequest.class);
    verify(ram).deleteRole(captor.capture());
    assertEquals("r", captor.getValue().getRoleName());
    verifyNoMoreInteractions(ram);
  }

  @Test
  void deleteIdentityMapsMissingRoleAndRemainingPolicies() throws Exception {
    Client ram = mock(Client.class);
    when(ram.deleteRole(any()))
        .thenThrow(tea("EntityNotExist.Role", 404))
        .thenThrow(tea("DeleteConflict.Role.Policy", 409));

    IamClient client = clientFor(ram);

    assertThrows(
        ResourceNotFoundException.class, () -> client.deleteIdentity("r", "1234567890", null));
    assertThrows(
        ResourceConflictException.class, () -> client.deleteIdentity("r", "1234567890", null));
  }

  @ParameterizedTest
  @MethodSource("invalidRoleNames")
  void deleteIdentityRejectsInvalidRoleNamesBeforeAnyRamCall(String name) {
    Client ram = mock(Client.class);

    assertThrows(
        InvalidArgumentException.class,
        () -> clientFor(ram).deleteIdentity(name, "1234567890", null));
    verifyNoInteractions(ram);
  }

  private static final String TENANT = "1234567890";
  private static final String ROLE_ARN = "acs:ram::1234567890:role/r";

  private static CreateRoleResponse created(String arn) {
    return new CreateRoleResponse()
        .setBody(
            new CreateRoleResponseBody().setRole(new CreateRoleResponseBodyRole().setArn(arn)));
  }

  private static GetRoleResponse existingRole(String trust, String description, Long duration) {
    return new GetRoleResponse()
        .setBody(
            new GetRoleResponseBody()
                .setRole(
                    new GetRoleResponseBodyRole()
                        .setArn(ROLE_ARN)
                        .setRoleName("r")
                        .setAssumeRolePolicyDocument(trust)
                        .setDescription(description)
                        .setMaxSessionDuration(duration)));
  }

  private static String trustFor(String... principals) {
    TrustConfiguration.Builder builder = TrustConfiguration.builder();
    for (String principal : principals) {
      builder.addTrustedPrincipal(principal);
    }
    return TrustPolicyBuilder.build(Optional.of(builder.build()), TENANT);
  }

  private static Client conflictingClient(GetRoleResponse existing) throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenThrow(tea("EntityAlreadyExists.Role", 409));
    when(ram.getRole(any())).thenReturn(existing);
    return ram;
  }

  private static String create(
      IamClient client, String description, Optional<CreateOptions> options) {
    return client.createIdentity("r", description, TENANT, null, Optional.empty(), options);
  }

  @Test
  void createIdentitySendsRoleTrustDescriptionAndDurationAndReturnsTheArn() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenReturn(created(ROLE_ARN));
    TrustConfiguration trust =
        TrustConfiguration.builder().addTrustedPrincipal("111122223333").build();

    String arn =
        clientFor(ram)
            .createIdentity(
                "r",
                "desc",
                TENANT,
                null,
                Optional.of(trust),
                Optional.of(CreateOptions.builder().maxSessionDuration(7200).build()));

    assertEquals(ROLE_ARN, arn);
    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(ram).createRole(captor.capture());
    CreateRoleRequest sent = captor.getValue();
    assertEquals("r", sent.getRoleName());
    assertEquals("desc", sent.getDescription());
    assertEquals(7200L, sent.getMaxSessionDuration());
    assertTrue(sent.getAssumeRolePolicyDocument().contains("acs:ram::111122223333:root"));
    verify(ram, never()).getRole(any());
    verify(ram, never()).updateRole(any());
  }

  @Test
  void createIdentityWithoutTrustConfigTrustsTheTenantRoot() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenReturn(created(ROLE_ARN));

    create(clientFor(ram), null, Optional.empty());

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(ram).createRole(captor.capture());
    assertTrue(
        TrustPolicyBuilder.sameDocument(
            trustFor(), captor.getValue().getAssumeRolePolicyDocument()));
    String sentTrust = captor.getValue().getAssumeRolePolicyDocument();
    assertTrue(sentTrust.contains("acs:ram::1234567890:root"));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "  "})
  void createIdentityDoesNotSendABlankDescription(String description) throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenReturn(created(ROLE_ARN));

    create(clientFor(ram), description, Optional.empty());

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(ram).createRole(captor.capture());
    assertNull(captor.getValue().getDescription());
    assertNull(captor.getValue().getMaxSessionDuration());
  }

  @Test
  void createIdentityIgnoresPathAndPermissionBoundary() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenReturn(created(ROLE_ARN));

    create(clientFor(ram), "d", Optional.empty());
    create(
        clientFor(ram),
        "d",
        Optional.of(CreateOptions.builder().path("/p/").permissionBoundary("boundary").build()));

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(ram, times(2)).createRole(captor.capture());
    assertEquals(captor.getAllValues().get(0).toMap(), captor.getAllValues().get(1).toMap());
  }

  @Test
  void createIdentityFailsClosedWhenTheArnIsMissing() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenReturn(created(null)).thenReturn(created(" "));

    for (int i = 0; i < 2; i++) {
      assertThrows(
          UnknownException.class, () -> create(clientFor(ram), null, Optional.empty()));
    }
  }

  @Test
  void createIdentityRejectsBadInputsBeforeAnyRamCall() throws Exception {
    Client ram = mock(Client.class);
    IamClient client = clientFor(ram);
    TrustConfiguration wildcard = TrustConfiguration.builder().addTrustedPrincipal("*").build();
    TrustConfiguration setOperator =
        TrustConfiguration.builder()
            .addCondition("ForAllValues:StringEquals", "sts:k", "v")
            .build();
    TrustConfiguration emptyKeys = TrustConfiguration.builder().build();
    emptyKeys.getConditions().put("StringEquals", new HashMap<>());

    for (TrustConfiguration bad : new TrustConfiguration[] {wildcard, setOperator, emptyKeys}) {
      assertThrows(
          InvalidArgumentException.class,
          () -> client.createIdentity("r", null, TENANT, null, Optional.of(bad), Optional.empty()));
    }
    assertThrows(
        InvalidArgumentException.class,
        () ->
            client.createIdentity(
                "bad name", null, TENANT, null, Optional.empty(), Optional.empty()));
    verifyNoInteractions(ram);
  }

  @Test
  void duplicateRoleWithNothingDifferentMakesNoUpdate() throws Exception {
    String trust = trustFor();
    Client ram = conflictingClient(existingRole(trust, "d", 7200L));

    String arn =
        create(
            clientFor(ram),
            "d",
            Optional.of(CreateOptions.builder().maxSessionDuration(7200).build()));

    assertEquals(ROLE_ARN, arn);
    verify(ram, never()).updateRole(any());
  }

  @Test
  void ramStoredVariantsOfTheSameTrustDocumentCauseNoUpdate() throws Exception {
    String stored =
        "{\n  \"Statement\": [\n    {\n      \"Action\": \"sts:AssumeRole\",\n"
            + "      \"Effect\": \"Allow\",\n      \"Principal\": {\n"
            + "        \"RAM\": \"acs:ram::1234567890:root\",\n"
            + "        \"Service\": \"ecs.aliyuncs.com\"\n      }\n    }\n  ],\n"
            + "  \"Version\": \"1\"\n}";
    Client ram = conflictingClient(existingRole(stored, null, null));
    TrustConfiguration trust =
        TrustConfiguration.builder()
            .addTrustedPrincipals(List.of("ECS.ALIYUNCS.COM", TENANT))
            .build();

    clientFor(ram).createIdentity("r", null, TENANT, null, Optional.of(trust), Optional.empty());

    verify(ram, never()).updateRole(any());
  }

  @Test
  void uppercasePrefixPrincipalAgainstLowercaseStoredTrustCausesNoUpdate() throws Exception {
    String stored = trustFor("acs:ram::1111122222:user/Alice");
    Client ram = conflictingClient(existingRole(stored, null, null));
    TrustConfiguration trust =
        TrustConfiguration.builder()
            .addTrustedPrincipal("ACS:RAM::1111122222:user/Alice")
            .build();

    clientFor(ram).createIdentity("r", null, TENANT, null, Optional.of(trust), Optional.empty());

    verify(ram, never()).updateRole(any());
  }

  @Test
  void uppercasePrefixPrincipalThatReallyDiffersStillUpdates() throws Exception {
    String stored = trustFor("acs:ram::1111122222:user/Alice");
    Client ram = conflictingClient(existingRole(stored, null, null));
    TrustConfiguration trust =
        TrustConfiguration.builder()
            .addTrustedPrincipal("ACS:RAM::1111122222:user/alice")
            .build();

    clientFor(ram).createIdentity("r", null, TENANT, null, Optional.of(trust), Optional.empty());

    UpdateRoleRequest sent = onlyUpdate(ram);
    assertTrue(sent.getNewAssumeRolePolicyDocument().contains("acs:ram::1111122222:user/alice"));
  }

  @Test
  void differingTrustAloneUpdatesOnlyTheTrust() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor("999988887777"), "d", 3600L));

    create(
        clientFor(ram),
        "d",
        Optional.of(CreateOptions.builder().maxSessionDuration(3600).build()));

    UpdateRoleRequest sent = onlyUpdate(ram);
    assertEquals(trustFor(), sent.getNewAssumeRolePolicyDocument());
    assertNull(sent.getNewDescription());
    assertNull(sent.getNewMaxSessionDuration());
  }

  @Test
  void differingDescriptionAloneUpdatesOnlyTheDescription() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor(), "old", null));

    create(clientFor(ram), "new", Optional.empty());

    UpdateRoleRequest sent = onlyUpdate(ram);
    assertEquals("new", sent.getNewDescription());
    assertNull(sent.getNewAssumeRolePolicyDocument());
    assertNull(sent.getNewMaxSessionDuration());
  }

  @Test
  void differingDurationAloneUpdatesOnlyTheDuration() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor(), "d", 3600L));

    create(
        clientFor(ram),
        "d",
        Optional.of(CreateOptions.builder().maxSessionDuration(7200).build()));

    UpdateRoleRequest sent = onlyUpdate(ram);
    assertEquals(7200L, sent.getNewMaxSessionDuration());
    assertNull(sent.getNewAssumeRolePolicyDocument());
    assertNull(sent.getNewDescription());
  }

  @Test
  void severalDifferencesProduceOneUpdate() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor("999988887777"), "old", 3600L));

    create(
        clientFor(ram),
        "new",
        Optional.of(CreateOptions.builder().maxSessionDuration(7200).build()));

    UpdateRoleRequest sent = onlyUpdate(ram);
    assertEquals("r", sent.getRoleName());
    assertEquals(trustFor(), sent.getNewAssumeRolePolicyDocument());
    assertEquals("new", sent.getNewDescription());
    assertEquals(7200L, sent.getNewMaxSessionDuration());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "  "})
  void unsetOrBlankCallerOptionsNeverResetAnExistingRole(String description) throws Exception {
    Client ram = conflictingClient(existingRole(trustFor(), "kept", 7200L));

    create(clientFor(ram), description, Optional.empty());

    verify(ram, never()).updateRole(any());
  }

  @Test
  void upsertReturnsTheExistingRoleArn() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor("999988887777"), null, null));

    assertEquals(ROLE_ARN, create(clientFor(ram), null, Optional.empty()));
  }

  @Test
  void otherAlreadyExistsCodesAreNotTheUpsertTrigger() throws Exception {
    String[] codes = {"EntityAlreadyExists.Policy", "EntityAlreadyExists.Role.Policy"};
    for (String code : codes) {
      Client ram = mock(Client.class);
      when(ram.createRole(any())).thenThrow(tea(code, 409));

      assertThrows(
          ResourceAlreadyExistsException.class,
          () -> create(clientFor(ram), null, Optional.empty()));
      verify(ram, never()).getRole(any());
      verify(ram, never()).updateRole(any());
    }
  }

  @Test
  void nonConflictFailuresPropagateMappedWithoutAnUpsert() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any()))
        .thenThrow(tea("LimitExceeded.Role", 409))
        .thenThrow(tea("MalformedPolicyDocument", 400))
        .thenThrow(tea("NoPermission", 403))
        .thenThrow(new IllegalStateException("boom"));

    IamClient client = clientFor(ram);
    assertThrows(
        ResourceExhaustedException.class, () -> create(client, null, Optional.empty()));
    assertThrows(InvalidArgumentException.class, () -> create(client, null, Optional.empty()));
    assertThrows(UnAuthorizedException.class, () -> create(client, null, Optional.empty()));
    assertThrows(UnknownException.class, () -> create(client, null, Optional.empty()));
    verify(ram, never()).getRole(any());
  }

  @Test
  void roleVanishingBetweenCreateAndGetPropagatesAsNotFound() throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenThrow(tea("EntityAlreadyExists.Role", 409));
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));

    assertThrows(
        ResourceNotFoundException.class, () -> create(clientFor(ram), null, Optional.empty()));
    verify(ram, never()).updateRole(any());
    verify(ram, times(1)).createRole(any());
  }

  @Test
  void updateFailurePropagatesMapped() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor("999988887777"), null, null));
    when(ram.updateRole(any())).thenThrow(tea("InvalidParameter.MaxSessionDuration", 400));

    assertThrows(
        InvalidArgumentException.class, () -> create(clientFor(ram), null, Optional.empty()));
    verify(ram, times(1)).updateRole(any());
  }

  @Test
  void upsertFailsClosedWhenTheExistingRoleHasNoArn() throws Exception {
    Client ram = conflictingClient(existingRole(trustFor(), null, null));
    when(ram.getRole(any()))
        .thenReturn(
            new GetRoleResponse()
                .setBody(new GetRoleResponseBody().setRole(new GetRoleResponseBodyRole())));

    assertThrows(UnknownException.class, () -> create(clientFor(ram), null, Optional.empty()));
  }

  private static UpdateRoleRequest onlyUpdate(Client ram) throws Exception {
    ArgumentCaptor<UpdateRoleRequest> captor = ArgumentCaptor.forClass(UpdateRoleRequest.class);
    verify(ram).updateRole(captor.capture());
    return captor.getValue();
  }
}
