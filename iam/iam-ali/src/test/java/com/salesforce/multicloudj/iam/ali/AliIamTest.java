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
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.Client;
import com.aliyun.ram20150501.models.AttachPolicyToRoleRequest;
import com.aliyun.ram20150501.models.CreatePolicyRequest;
import com.aliyun.ram20150501.models.CreateRoleRequest;
import com.aliyun.ram20150501.models.CreateRoleResponse;
import com.aliyun.ram20150501.models.CreateRoleResponseBody;
import com.aliyun.ram20150501.models.CreateRoleResponseBody.CreateRoleResponseBodyRole;
import com.aliyun.ram20150501.models.DeletePolicyRequest;
import com.aliyun.ram20150501.models.DeletePolicyVersionRequest;
import com.aliyun.ram20150501.models.DeleteRoleRequest;
import com.aliyun.ram20150501.models.DetachPolicyFromRoleRequest;
import com.aliyun.ram20150501.models.GetPolicyResponse;
import com.aliyun.ram20150501.models.GetPolicyResponseBody;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyDefaultPolicyVersion;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyPolicy;
import com.aliyun.ram20150501.models.GetRoleRequest;
import com.aliyun.ram20150501.models.GetRoleResponse;
import com.aliyun.ram20150501.models.GetRoleResponseBody;
import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponse;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRoles;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRolesRole;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponse;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPolicies;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponse;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPolicies;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicyTags;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicyTagsTag;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponse;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersions;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion;
import com.aliyun.ram20150501.models.ListTagResourcesRequest;
import com.aliyun.ram20150501.models.ListTagResourcesResponse;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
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
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import com.salesforce.multicloudj.iam.client.IamClient;
import com.salesforce.multicloudj.iam.driver.AbstractIam;
import com.salesforce.multicloudj.iam.model.Action;
import com.salesforce.multicloudj.iam.model.AttachInlinePolicyRequest;
import com.salesforce.multicloudj.iam.model.CreateOptions;
import com.salesforce.multicloudj.iam.model.Effect;
import com.salesforce.multicloudj.iam.model.GetAttachedPoliciesRequest;
import com.salesforce.multicloudj.iam.model.GetInlinePolicyDetailsRequest;
import com.salesforce.multicloudj.iam.model.PolicyDocument;
import com.salesforce.multicloudj.iam.model.Statement;
import com.salesforce.multicloudj.iam.model.TrustConfiguration;
import com.salesforce.multicloudj.sts.model.CredentialsOverrider;
import com.salesforce.multicloudj.sts.model.CredentialsType;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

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
  @MethodSource("blankRoleNames")
  void getIdentityRejectsBlankRoleNamesBeforeAnyRamCall(String name) {
    Client ram = mock(Client.class);

    assertThrows(
        InvalidArgumentException.class, () -> clientFor(ram).getIdentity(name, "1234567890", null));
    verifyNoInteractions(ram);
  }

  @ParameterizedTest
  @MethodSource("unusualRoleNames")
  void getIdentityPassesANonBlankNameToRamUnchangedAndMapsItsError(String name) throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));

    assertThrows(
        ResourceNotFoundException.class,
        () -> clientFor(ram).getIdentity(name, "1234567890", null));

    ArgumentCaptor<GetRoleRequest> captor = ArgumentCaptor.forClass(GetRoleRequest.class);
    verify(ram).getRole(captor.capture());
    assertEquals(name, captor.getValue().getRoleName());
    verifyNoMoreInteractions(ram);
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

  static Stream<String> blankRoleNames() {
    return Stream.of(null, "", " ");
  }

  static Stream<String> unusualRoleNames() {
    return Stream.of("has space", "ünï", "a".repeat(65));
  }

  private static Client roleWithoutPolicies() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenReturn(namedRole("r"));
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo());
    when(ram.listPolicies(any())).thenReturn(ownedPoliciesPage());
    return ram;
  }

  @Test
  void deleteIdentityOfARoleWithoutPoliciesChecksThemThenDeletesTheCanonicalRole()
      throws Exception {
    Client ram = roleWithoutPolicies();
    when(ram.getRole(any())).thenReturn(namedRole("canonical-r"));

    clientFor(ram).deleteIdentity("R", "1234567890", null);

    InOrder order = inOrder(ram);
    order.verify(ram).getRole(any());
    order.verify(ram).listPoliciesForRole(any());
    order.verify(ram).listPolicies(any());
    ArgumentCaptor<DeleteRoleRequest> captor = ArgumentCaptor.forClass(DeleteRoleRequest.class);
    order.verify(ram).deleteRole(captor.capture());
    assertEquals("canonical-r", captor.getValue().getRoleName());
    verifyNoMoreInteractions(ram);
  }

  @Test
  void deleteIdentityMapsAMissingRoleToNotFoundWithNothingDeleted() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceNotFoundException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram, never()).listPoliciesForRole(any());
    verify(ram, never()).deleteRole(any());
  }

  @Test
  void aRoleThatGainedAForeignPolicyDuringDeletionIsAConflictAfterTheOwnedOnesWereRemoved()
      throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.deleteRole(any())).thenThrow(tea("DeleteConflict.Role.Policy", 409));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceConflictException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram).deletePolicy(any());
    verify(ram, times(1)).deleteRole(any());
  }

  private static Client roleWithOwnedPolicy() throws Exception {
    Client ram = mock(Client.class);
    String name = InlinePolicyNaming.nativeName("r", "MyPolicy");
    when(ram.getRole(any())).thenReturn(namedRole("r"));
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(name));
    when(ram.listPolicies(any())).thenReturn(ownedPoliciesPage(ownedBy("r", name, "MyPolicy")));
    when(ram.listTagResources(any())).thenReturn(markerTags(name, "r", "MyPolicy"));
    when(ram.listEntitiesForPolicy(any())).thenReturn(noEntities());
    when(ram.listPolicyVersions(any())).thenReturn(versions("v2", "v1"));
    return ram;
  }

  @Test
  void deleteIdentityRemovesOwnedPoliciesStrictlyBeforeDeletingTheRole() throws Exception {
    Client ram = roleWithOwnedPolicy();

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    InOrder order = inOrder(ram);
    order.verify(ram).getRole(any());
    order.verify(ram).listPoliciesForRole(any());
    order.verify(ram).listTagResources(any());
    order.verify(ram).listPolicies(any());
    order.verify(ram).detachPolicyFromRole(any());
    order.verify(ram).listEntitiesForPolicy(any());
    order.verify(ram).listPolicyVersions(any());
    order.verify(ram).deletePolicyVersion(any());
    order.verify(ram).deletePolicy(any());
    order.verify(ram).deleteRole(any());
  }

  @Test
  void aForeignAttachmentIsAConflictAndNothingIsRemovedOrDeleted() throws Exception {
    Client ram = roleWithOwnedPolicy();
    String owned = InlinePolicyNaming.nativeName("r", "MyPolicy");
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(owned, "ForeignCustomPolicy"));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceConflictException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram, never()).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicyVersion(any());
    verify(ram, never()).deletePolicy(any());
    verify(ram, never()).deleteRole(any());
  }

  @Test
  void aDeniedTagReadIsUnauthorizedAndNothingIsRemovedOrDeleted() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listTagResources(any())).thenThrow(tea("NoPermission", 403));
    IamClient client = clientFor(ram);

    assertThrows(
        UnAuthorizedException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram, never()).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicy(any());
    verify(ram, never()).deleteRole(any());
  }

  @Test
  void anOwnedPolicyStillUsedByAnotherRoleIsLeftAndTheRoleIsStillDeleted() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listEntitiesForPolicy(any()))
        .thenReturn(
            new ListEntitiesForPolicyResponse()
                .setBody(
                    new ListEntitiesForPolicyResponseBody()
                        .setRoles(
                            new ListEntitiesForPolicyResponseBodyRoles()
                                .setRole(
                                    List.of(
                                        new ListEntitiesForPolicyResponseBodyRolesRole()
                                            .setRoleName("other-role"))))));

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    verify(ram).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicy(any());
    verify(ram).deleteRole(any());
  }

  @ParameterizedTest
  @MethodSource("blankRoleNames")
  void deleteIdentityRejectsBlankRoleNamesBeforeAnyRamCall(String name) {
    Client ram = mock(Client.class);

    assertThrows(
        InvalidArgumentException.class,
        () -> clientFor(ram).deleteIdentity(name, "1234567890", null));
    verifyNoInteractions(ram);
  }

  @ParameterizedTest
  @MethodSource("unusualRoleNames")
  void deleteIdentityPassesANonBlankNameToGetRoleUnchangedAndMapsItsError(String name)
      throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));

    assertThrows(
        ResourceNotFoundException.class,
        () -> clientFor(ram).deleteIdentity(name, "1234567890", null));

    ArgumentCaptor<GetRoleRequest> captor = ArgumentCaptor.forClass(GetRoleRequest.class);
    verify(ram).getRole(captor.capture());
    assertEquals(name, captor.getValue().getRoleName());
    verifyNoMoreInteractions(ram);
  }

  @Test
  void blankIdentityNamesAreRejectedByEveryPolicyOperationBeforeAnyRamCall() throws Exception {
    Client ram = mock(Client.class);
    IamClient client = clientFor(ram);

    assertThrows(
        InvalidArgumentException.class,
        () -> client.removePolicy(" ", "MyPolicy", "1234567890", "cn-hangzhou"));
    assertThrows(
        InvalidArgumentException.class,
        () ->
            client.attachInlinePolicy(
                AttachInlinePolicyRequest.builder()
                    .identityName(" ")
                    .policyDocument(attachRequest().getPolicyDocument())
                    .build()));
    assertThrows(
        InvalidArgumentException.class,
        () -> client.getAttachedPolicies(GetAttachedPoliciesRequest.builder().build()));
    assertThrows(
        InvalidArgumentException.class,
        () ->
            client.getInlinePolicyDetails(
                GetInlinePolicyDetailsRequest.builder().policyName("MyPolicy").build()));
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
    verifyNoInteractions(ram);
  }

  @ParameterizedTest
  @MethodSource("unusualRoleNames")
  void createIdentityPassesANonBlankNameToRamUnchangedAndMapsItsError(String name)
      throws Exception {
    Client ram = mock(Client.class);
    when(ram.createRole(any())).thenThrow(tea("InvalidParameter.RoleName", 400));
    IamClient client = clientFor(ram);

    assertThrows(
        InvalidArgumentException.class,
        () -> client.createIdentity(name, null, TENANT, null, Optional.empty(), Optional.empty()));

    ArgumentCaptor<CreateRoleRequest> captor = ArgumentCaptor.forClass(CreateRoleRequest.class);
    verify(ram).createRole(captor.capture());
    assertEquals(name, captor.getValue().getRoleName());
    verifyNoMoreInteractions(ram);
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

  private static AttachInlinePolicyRequest attachRequest() {
    PolicyDocument document =
        PolicyDocument.builder()
            .name("MyPolicy")
            .statement(
                Statement.builder()
                    .effect(Effect.ALLOW)
                    .action(Action.of("storage:GetObject"))
                    .resource("storage://bucket/*")
                    .build())
            .build();
    return AttachInlinePolicyRequest.builder()
        .identityName("App-Role")
        .policyDocument(document)
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  private static Client clientForAttach() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any()))
        .thenReturn(
            new GetRoleResponse()
                .setBody(
                    new GetRoleResponseBody()
                        .setRole(new GetRoleResponseBodyRole().setRoleName("app-role"))));
    when(ram.getPolicy(any())).thenThrow(tea("EntityNotExist.Policy", 404));
    return ram;
  }

  @Test
  void attachInlinePolicyCreatesAnOwnedTaggedPolicyAndAttachesItToTheCanonicalRole()
      throws Exception {
    Client ram = clientForAttach();

    clientFor(ram).attachInlinePolicy(attachRequest());

    ArgumentCaptor<CreatePolicyRequest> created =
        ArgumentCaptor.forClass(CreatePolicyRequest.class);
    verify(ram).createPolicy(created.capture());
    String expectedName = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    assertEquals(expectedName, created.getValue().getPolicyName());
    assertEquals(3, created.getValue().getTag().size());
    ArgumentCaptor<AttachPolicyToRoleRequest> attached =
        ArgumentCaptor.forClass(AttachPolicyToRoleRequest.class);
    verify(ram).attachPolicyToRole(attached.capture());
    assertEquals("app-role", attached.getValue().getRoleName());
    assertEquals(expectedName, attached.getValue().getPolicyName());
    assertEquals("Custom", attached.getValue().getPolicyType());
  }

  @Test
  void aFullRoleSurfacesAsResourceExhaustedAndRollsBackTheNewPolicyWithoutCascade()
      throws Exception {
    Client ram = clientForAttach();
    when(ram.attachPolicyToRole(any())).thenThrow(tea("LimitExceeded.Role.Policy", 409));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceExhaustedException.class, () -> client.attachInlinePolicy(attachRequest()));

    ArgumentCaptor<DeletePolicyRequest> deleted =
        ArgumentCaptor.forClass(DeletePolicyRequest.class);
    verify(ram).deletePolicy(deleted.capture());
    assertEquals(false, deleted.getValue().getCascadingDelete());
  }

  @Test
  void attachInlinePolicyForAMissingRoleIsNotFoundAndCreatesNothing() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenThrow(tea("EntityNotExist.Role", 404));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceNotFoundException.class, () -> client.attachInlinePolicy(attachRequest()));

    verify(ram, never()).createPolicy(any());
    verify(ram, never()).attachPolicyToRole(any());
  }

  private static final String STORED_DOCUMENT = "{ \"Version\": \"1\",\n \"Statement\": [] }";

  private static GetRoleResponse namedRole(String name) {
    return new GetRoleResponse()
        .setBody(
            new GetRoleResponseBody().setRole(new GetRoleResponseBodyRole().setRoleName(name)));
  }

  private static GetPolicyResponse customPolicy(String nativeName) {
    return new GetPolicyResponse()
        .setBody(
            new GetPolicyResponseBody()
                .setPolicy(
                    new GetPolicyResponseBodyPolicy()
                        .setPolicyType("Custom")
                        .setPolicyName(nativeName))
                .setDefaultPolicyVersion(
                    new GetPolicyResponseBodyDefaultPolicyVersion()
                        .setPolicyDocument(STORED_DOCUMENT)));
  }

  private static ListTagResourcesResponse markerTags(
      String nativeName, String role, String policy) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    for (PolicyTag tag : InlinePolicyNaming.tagsFor(role, policy)) {
      rows.add(
          new ListTagResourcesResponseBodyTagResources()
              .setResourceName(nativeName)
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    return new ListTagResourcesResponse()
        .setBody(new ListTagResourcesResponseBody().setTagResources(rows));
  }

  private static ListPoliciesForRoleResponse attachedTo(String... names) {
    List<ListPoliciesForRoleResponseBodyPoliciesPolicy> rows = new ArrayList<>();
    for (String name : names) {
      rows.add(
          new ListPoliciesForRoleResponseBodyPoliciesPolicy()
              .setPolicyType("Custom")
              .setPolicyName(name));
    }
    return new ListPoliciesForRoleResponse()
        .setBody(
            new ListPoliciesForRoleResponseBody()
                .setPolicies(new ListPoliciesForRoleResponseBodyPolicies().setPolicy(rows)));
  }

  private static GetInlinePolicyDetailsRequest detailsRequest() {
    return GetInlinePolicyDetailsRequest.builder()
        .identityName("App-Role")
        .policyName("MyPolicy")
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  @Test
  void getInlinePolicyDetailsReturnsTheStoredDocumentOfAnOwnedAttachedPolicy() throws Exception {
    Client ram = mock(Client.class);
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    when(ram.getRole(any())).thenReturn(namedRole("app-role"));
    when(ram.getPolicy(any())).thenReturn(customPolicy(name));
    when(ram.listTagResources(any())).thenReturn(markerTags(name, "app-role", "MyPolicy"));
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(name));

    assertEquals(STORED_DOCUMENT, clientFor(ram).getInlinePolicyDetails(detailsRequest()));
  }

  @Test
  void getInlinePolicyDetailsForMissingForeignAndUnattachedPoliciesIsNotFound() throws Exception {
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    Client missing = mock(Client.class);
    when(missing.getRole(any())).thenReturn(namedRole("app-role"));
    when(missing.getPolicy(any())).thenThrow(tea("EntityNotExist.Policy", 404));
    Client foreign = mock(Client.class);
    when(foreign.getRole(any())).thenReturn(namedRole("app-role"));
    when(foreign.getPolicy(any())).thenReturn(customPolicy(name));
    when(foreign.listTagResources(any()))
        .thenReturn(
            new ListTagResourcesResponse().setBody(new ListTagResourcesResponseBody()));
    Client unattached = mock(Client.class);
    when(unattached.getRole(any())).thenReturn(namedRole("app-role"));
    when(unattached.getPolicy(any())).thenReturn(customPolicy(name));
    when(unattached.listTagResources(any())).thenReturn(markerTags(name, "app-role", "MyPolicy"));
    when(unattached.listPoliciesForRole(any())).thenReturn(attachedTo());

    for (Client ram : List.of(missing, foreign, unattached)) {
      ResourceNotFoundException e =
          assertThrows(
              ResourceNotFoundException.class,
              () -> clientFor(ram).getInlinePolicyDetails(detailsRequest()));
      assertEquals("inline policy not found", e.getMessage());
    }
  }

  @Test
  void aDeniedTagReadIsUnauthorizedAndReturnsNoDocument() throws Exception {
    Client ram = mock(Client.class);
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    when(ram.getRole(any())).thenReturn(namedRole("app-role"));
    when(ram.getPolicy(any())).thenReturn(customPolicy(name));
    when(ram.listTagResources(any())).thenThrow(tea("NoPermission", 403));

    assertThrows(
        UnAuthorizedException.class, () -> clientFor(ram).getInlinePolicyDetails(detailsRequest()));
  }

  @Test
  void getAttachedPoliciesReturnsTheSortedOwnedAttachedNamesOnly() throws Exception {
    Client ram = mock(Client.class);
    String zeta = InlinePolicyNaming.nativeName("app-role", "Zeta");
    String alpha = InlinePolicyNaming.nativeName("app-role", "Alpha");
    String unattached = InlinePolicyNaming.nativeName("app-role", "Unattached");
    when(ram.getRole(any())).thenReturn(namedRole("app-role"));
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(zeta, alpha, "ForeignPolicy"));
    when(ram.listPolicies(any()))
        .thenReturn(
            ownedPoliciesPage(
                owned(zeta, "Zeta"), owned(unattached, "Unattached"), owned(alpha, "Alpha")));

    List<String> names =
        clientFor(ram)
            .getAttachedPolicies(
                GetAttachedPoliciesRequest.builder()
                    .roleName("App-Role")
                    .tenantId("1234567890")
                    .region("cn-hangzhou")
                    .build());

    assertEquals(List.of("Alpha", "Zeta"), names);
  }

  @Test
  void getAttachedPoliciesFailsAsUnauthorizedWhenTheListIsDenied() throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenReturn(namedRole("app-role"));
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo());
    when(ram.listPolicies(any())).thenThrow(tea("NoPermission", 403));

    assertThrows(
        UnAuthorizedException.class,
        () ->
            clientFor(ram)
                .getAttachedPolicies(
                    GetAttachedPoliciesRequest.builder().identityName("App-Role").build()));
  }

  private static ListPoliciesResponseBodyPoliciesPolicy owned(String nativeName, String policy) {
    List<ListPoliciesResponseBodyPoliciesPolicyTagsTag> tags = new ArrayList<>();
    for (PolicyTag tag : InlinePolicyNaming.tagsFor("app-role", policy)) {
      tags.add(
          new ListPoliciesResponseBodyPoliciesPolicyTagsTag()
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    return new ListPoliciesResponseBodyPoliciesPolicy()
        .setPolicyType("Custom")
        .setPolicyName(nativeName)
        .setTags(new ListPoliciesResponseBodyPoliciesPolicyTags().setTag(tags));
  }

  private static ListPoliciesResponseBodyPoliciesPolicy ownedBy(
      String role, String nativeName, String policy) {
    List<ListPoliciesResponseBodyPoliciesPolicyTagsTag> tags = new ArrayList<>();
    for (PolicyTag tag : InlinePolicyNaming.tagsFor(role, policy)) {
      tags.add(
          new ListPoliciesResponseBodyPoliciesPolicyTagsTag()
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    return new ListPoliciesResponseBodyPoliciesPolicy()
        .setPolicyType("Custom")
        .setPolicyName(nativeName)
        .setTags(new ListPoliciesResponseBodyPoliciesPolicyTags().setTag(tags));
  }

  private static ListPoliciesResponse ownedPoliciesPage(
      ListPoliciesResponseBodyPoliciesPolicy... rows) {
    return new ListPoliciesResponse()
        .setBody(
            new ListPoliciesResponseBody()
                .setIsTruncated(false)
                .setPolicies(
                    new ListPoliciesResponseBodyPolicies().setPolicy(List.of(rows))));
  }

  private static ListEntitiesForPolicyResponse noEntities() {
    return new ListEntitiesForPolicyResponse().setBody(new ListEntitiesForPolicyResponseBody());
  }

  private static ListPolicyVersionsResponse versions(String defaultId, String... otherIds) {
    List<ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion> rows = new ArrayList<>();
    rows.add(
        new ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion()
            .setVersionId(defaultId)
            .setIsDefaultVersion(true));
    for (String id : otherIds) {
      rows.add(
          new ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion()
              .setVersionId(id)
              .setIsDefaultVersion(false));
    }
    return new ListPolicyVersionsResponse()
        .setBody(
            new ListPolicyVersionsResponseBody()
                .setPolicyVersions(
                    new ListPolicyVersionsResponseBodyPolicyVersions().setPolicyVersion(rows)));
  }

  private static Client ownedPolicyClient() throws Exception {
    Client ram = mock(Client.class);
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    when(ram.getRole(any())).thenReturn(namedRole("app-role"));
    when(ram.getPolicy(any())).thenReturn(customPolicy(name));
    when(ram.listTagResources(any())).thenReturn(markerTags(name, "app-role", "MyPolicy"));
    when(ram.listEntitiesForPolicy(any())).thenReturn(noEntities());
    when(ram.listPolicyVersions(any())).thenReturn(versions("v3", "v1", "v2"));
    return ram;
  }

  private static void removeMyPolicy(IamClient client) {
    client.removePolicy("App-Role", "MyPolicy", "1234567890", "cn-hangzhou");
  }

  private static void verifyNothingRemoved(Client ram) throws Exception {
    verify(ram, never()).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicyVersion(any());
    verify(ram, never()).deletePolicy(any());
  }

  @Test
  void removePolicyDetachesThenDeletesTheOldVersionsAndThePolicyWithoutCascade() throws Exception {
    Client ram = ownedPolicyClient();
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");

    removeMyPolicy(clientFor(ram));

    InOrder order = inOrder(ram);
    order.verify(ram).getRole(any());
    order.verify(ram).getPolicy(any());
    ArgumentCaptor<DetachPolicyFromRoleRequest> detached =
        ArgumentCaptor.forClass(DetachPolicyFromRoleRequest.class);
    order.verify(ram).detachPolicyFromRole(detached.capture());
    order.verify(ram).listEntitiesForPolicy(any());
    order.verify(ram).listPolicyVersions(any());
    ArgumentCaptor<DeletePolicyVersionRequest> versionsDeleted =
        ArgumentCaptor.forClass(DeletePolicyVersionRequest.class);
    order.verify(ram, times(2)).deletePolicyVersion(versionsDeleted.capture());
    ArgumentCaptor<DeletePolicyRequest> deleted =
        ArgumentCaptor.forClass(DeletePolicyRequest.class);
    order.verify(ram).deletePolicy(deleted.capture());
    assertEquals("app-role", detached.getValue().getRoleName());
    assertEquals(name, detached.getValue().getPolicyName());
    assertEquals(
        List.of("v1", "v2"),
        versionsDeleted.getAllValues().stream()
            .map(DeletePolicyVersionRequest::getVersionId)
            .toList());
    assertEquals(name, deleted.getValue().getPolicyName());
    assertEquals(false, deleted.getValue().getCascadingDelete());
    verify(ram, times(2)).listTagResources(any());
  }

  @Test
  void removePolicyCleansUpAnOwnedPolicyThatWasNeverAttached() throws Exception {
    Client ram = ownedPolicyClient();
    when(ram.detachPolicyFromRole(any())).thenThrow(tea("EntityNotExist.Role.Policy", 404));

    removeMyPolicy(clientFor(ram));

    verify(ram).deletePolicy(any());
  }

  @Test
  void aPolicyStillUsedByAnotherRoleIsDetachedFromTheRoleAndLeftInPlace() throws Exception {
    Client ram = ownedPolicyClient();
    when(ram.listEntitiesForPolicy(any()))
        .thenReturn(
            new ListEntitiesForPolicyResponse()
                .setBody(
                    new ListEntitiesForPolicyResponseBody()
                        .setRoles(
                            new ListEntitiesForPolicyResponseBodyRoles()
                                .setRole(
                                    List.of(
                                        new ListEntitiesForPolicyResponseBodyRolesRole()
                                            .setRoleName("other-role"))))));
    IamClient client = clientFor(ram);

    assertThrows(ResourceConflictException.class, () -> removeMyPolicy(client));

    verify(ram).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicyVersion(any());
    verify(ram, never()).deletePolicy(any());
  }

  @Test
  void aMissingForeignOrAlreadyRemovedPolicyIsNotFoundAndNothingIsTouched() throws Exception {
    String name = InlinePolicyNaming.nativeName("app-role", "MyPolicy");
    Client missing = mock(Client.class);
    when(missing.getRole(any())).thenReturn(namedRole("app-role"));
    when(missing.getPolicy(any())).thenThrow(tea("EntityNotExist.Policy", 404));
    Client foreign = mock(Client.class);
    when(foreign.getRole(any())).thenReturn(namedRole("app-role"));
    when(foreign.getPolicy(any())).thenReturn(customPolicy(name));
    when(foreign.listTagResources(any()))
        .thenReturn(new ListTagResourcesResponse().setBody(new ListTagResourcesResponseBody()));
    Client removedTwice = ownedPolicyClient();
    when(removedTwice.getPolicy(any()))
        .thenReturn(customPolicy(name))
        .thenThrow(tea("EntityNotExist.Policy", 404));
    removeMyPolicy(clientFor(removedTwice));

    for (Client ram : List.of(missing, foreign)) {
      ResourceNotFoundException e =
          assertThrows(ResourceNotFoundException.class, () -> removeMyPolicy(clientFor(ram)));
      assertEquals("inline policy not found", e.getMessage());
      verifyNothingRemoved(ram);
    }
    ResourceNotFoundException repeated =
        assertThrows(
            ResourceNotFoundException.class, () -> removeMyPolicy(clientFor(removedTwice)));
    assertEquals("inline policy not found", repeated.getMessage());
    verify(removedTwice, times(1)).deletePolicy(any());
  }

  @Test
  void aDeniedTagReadIsUnauthorizedAndNothingIsRemoved() throws Exception {
    Client ram = ownedPolicyClient();
    when(ram.listTagResources(any())).thenThrow(tea("NoPermission", 403));

    assertThrows(UnAuthorizedException.class, () -> removeMyPolicy(clientFor(ram)));

    verifyNothingRemoved(ram);
  }

  @Test
  void anUnexpectedDetachFailureStopsTheRemovalWithNothingDeleted() throws Exception {
    Client ram = ownedPolicyClient();
    when(ram.detachPolicyFromRole(any())).thenThrow(tea("NoPermission", 403));

    assertThrows(UnAuthorizedException.class, () -> removeMyPolicy(clientFor(ram)));

    verify(ram, never()).deletePolicyVersion(any());
    verify(ram, never()).deletePolicy(any());
  }

  @Test
  void removePolicyWithAnInvalidPolicyNameMakesNoRamCall() throws Exception {
    Client ram = mock(Client.class);

    assertThrows(
        InvalidArgumentException.class,
        () -> clientFor(ram).removePolicy("App-Role", "a+b", "1234567890", "cn-hangzhou"));

    verifyNoInteractions(ram);
  }

  private static final String ALPHA = InlinePolicyNaming.nativeName("r", "Alpha");
  private static final String BETA = InlinePolicyNaming.nativeName("r", "Beta");

  private static Client roleWithTwoOwnedPolicies(AtomicBoolean betaDetachFails) throws Exception {
    Client ram = mock(Client.class);
    when(ram.getRole(any())).thenReturn(namedRole("r"));
    when(ram.listPoliciesForRole(any()))
        .thenReturn(attachedTo(ALPHA, BETA))
        .thenReturn(attachedTo(BETA));
    when(ram.listPolicies(any()))
        .thenReturn(ownedPoliciesPage(ownedBy("r", ALPHA, "Alpha"), ownedBy("r", BETA, "Beta")))
        .thenReturn(ownedPoliciesPage(ownedBy("r", BETA, "Beta")));
    when(ram.listTagResources(any()))
        .thenAnswer(
            invocation -> {
              ListTagResourcesRequest asked = invocation.getArgument(0);
              String policy = asked.getResourceNames().get(0);
              return markerTags(policy, "r", policy.equals(ALPHA) ? "Alpha" : "Beta");
            });
    when(ram.detachPolicyFromRole(any()))
        .thenAnswer(
            invocation -> {
              DetachPolicyFromRoleRequest asked = invocation.getArgument(0);
              String policy = asked.getPolicyName();
              if (policy.equals(BETA) && betaDetachFails.get()) {
                throw tea("NoPermission", 403);
              }
              return null;
            });
    when(ram.listEntitiesForPolicy(any())).thenReturn(noEntities());
    when(ram.listPolicyVersions(any())).thenReturn(versions("v1"));
    return ram;
  }

  @Test
  void aMidLoopFailureKeepsTheRoleAndARetryConvergesWithTheRemainingPolicy() throws Exception {
    AtomicBoolean betaDetachFails = new AtomicBoolean(true);
    Client ram = roleWithTwoOwnedPolicies(betaDetachFails);
    IamClient client = clientFor(ram);

    assertThrows(
        UnAuthorizedException.class, () -> client.deleteIdentity("r", "1234567890", null));

    ArgumentCaptor<DeletePolicyRequest> deleted =
        ArgumentCaptor.forClass(DeletePolicyRequest.class);
    verify(ram, times(1)).deletePolicy(deleted.capture());
    assertEquals(ALPHA, deleted.getValue().getPolicyName());
    verify(ram, never()).deleteRole(any());

    betaDetachFails.set(false);
    clearInvocations(ram);

    client.deleteIdentity("r", "1234567890", null);

    InOrder order = inOrder(ram);
    order.verify(ram).getRole(any());
    order.verify(ram).listPoliciesForRole(any());
    order.verify(ram).listTagResources(any());
    order.verify(ram).listPolicies(any());
    order.verify(ram).detachPolicyFromRole(any());
    order.verify(ram).listEntitiesForPolicy(any());
    order.verify(ram).listTagResources(any());
    order.verify(ram).listPolicyVersions(any());
    ArgumentCaptor<DeletePolicyRequest> retried =
        ArgumentCaptor.forClass(DeletePolicyRequest.class);
    order.verify(ram).deletePolicy(retried.capture());
    order.verify(ram).deleteRole(any());
    assertEquals(BETA, retried.getValue().getPolicyName());
    verify(ram, times(1)).deletePolicy(any());
  }

  @Test
  void aPolicyWithOurPrefixButForeignOrMissingTagsIsAConflictWithNothingTouched()
      throws Exception {
    List<ListTagResourcesResponse> tagReads =
        List.of(
            markerTags(ALPHA, "other-role", "Alpha"),
            new ListTagResourcesResponse().setBody(new ListTagResourcesResponseBody()));
    for (ListTagResourcesResponse tags : tagReads) {
      Client ram = mock(Client.class);
      when(ram.getRole(any())).thenReturn(namedRole("r"));
      when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(ALPHA));
      when(ram.listTagResources(any())).thenReturn(tags);
      IamClient client = clientFor(ram);

      assertThrows(
          ResourceConflictException.class, () -> client.deleteIdentity("r", "1234567890", null));

      verify(ram, never()).detachPolicyFromRole(any());
      verify(ram, never()).deletePolicyVersion(any());
      verify(ram, never()).deletePolicy(any());
      verify(ram, never()).deleteRole(any());
    }
  }

  @Test
  void anOwnedPolicyThatIsNotAttachedIsRemovedBeforeTheRoleIsDeleted() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo());
    when(ram.detachPolicyFromRole(any())).thenThrow(tea("EntityNotExist.Role.Policy", 404));

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    InOrder order = inOrder(ram);
    order.verify(ram).listPoliciesForRole(any());
    order.verify(ram).listPolicies(any());
    order.verify(ram).detachPolicyFromRole(any());
    order.verify(ram).deletePolicy(any());
    order.verify(ram).deleteRole(any());
  }

  @Test
  void anOrphanLeftByAFailedDeletionIsRemovedOnRetry() throws Exception {
    String name = InlinePolicyNaming.nativeName("r", "MyPolicy");
    Client ram = roleWithOwnedPolicy();
    when(ram.deletePolicy(any()))
        .thenThrow(tea("NoPermission", 403))
        .thenReturn(null);
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo(name)).thenReturn(attachedTo());
    IamClient client = clientFor(ram);

    assertThrows(
        UnAuthorizedException.class, () -> client.deleteIdentity("r", "1234567890", null));
    verify(ram, never()).deleteRole(any());
    clearInvocations(ram);
    when(ram.detachPolicyFromRole(any())).thenThrow(tea("EntityNotExist.Role.Policy", 404));

    client.deleteIdentity("r", "1234567890", null);

    InOrder order = inOrder(ram);
    order.verify(ram).listPoliciesForRole(any());
    order.verify(ram).listPolicies(any());
    order.verify(ram).detachPolicyFromRole(any());
    order.verify(ram).deletePolicy(any());
    order.verify(ram).deleteRole(any());
  }

  @Test
  void aFailedEnumerationOfOwnedPoliciesChangesNothingAndNeverDeletesTheRole() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listPolicies(any())).thenThrow(tea("NoPermission", 403));
    IamClient client = clientFor(ram);

    assertThrows(
        UnAuthorizedException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram, never()).detachPolicyFromRole(any());
    verify(ram, never()).deletePolicy(any());
    verify(ram, never()).deleteRole(any());
  }

  @Test
  void aForeignAttachmentNeedsNoEnumerationAndRemovesNothing() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo("ForeignCustomPolicy"));
    IamClient client = clientFor(ram);

    assertThrows(
        ResourceConflictException.class, () -> client.deleteIdentity("r", "1234567890", null));

    verify(ram, never()).listPolicies(any());
    verify(ram, never()).detachPolicyFromRole(any());
    verify(ram, never()).deleteRole(any());
  }

  @Test
  void anAttachedOwnedPolicyThatEnumerationAlsoFindsIsRemovedOnce() throws Exception {
    Client ram = roleWithOwnedPolicy();

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    verify(ram, times(1)).deletePolicy(any());
    verify(ram, times(1)).detachPolicyFromRole(any());
  }

  @Test
  void anEnumeratedPolicyAttachedToAnotherRoleIsLeftAndTheRoleIsStillDeleted() throws Exception {
    Client ram = roleWithOwnedPolicy();
    when(ram.listPoliciesForRole(any())).thenReturn(attachedTo());
    when(ram.detachPolicyFromRole(any())).thenThrow(tea("EntityNotExist.Role.Policy", 404));
    when(ram.listEntitiesForPolicy(any()))
        .thenReturn(
            new ListEntitiesForPolicyResponse()
                .setBody(
                    new ListEntitiesForPolicyResponseBody()
                        .setRoles(
                            new ListEntitiesForPolicyResponseBodyRoles()
                                .setRole(
                                    List.of(
                                        new ListEntitiesForPolicyResponseBodyRolesRole()
                                            .setRoleName("other-role"))))));

    clientFor(ram).deleteIdentity("r", "1234567890", null);

    verify(ram, never()).deletePolicy(any());
    verify(ram).deleteRole(any());
  }
}
