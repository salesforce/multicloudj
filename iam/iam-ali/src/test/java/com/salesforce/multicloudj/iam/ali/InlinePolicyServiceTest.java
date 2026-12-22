package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroups;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroupsGroup;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRoles;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRolesRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsers;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsersUser;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaUnretryableException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.model.Action;
import com.salesforce.multicloudj.iam.model.AttachInlinePolicyRequest;
import com.salesforce.multicloudj.iam.model.Effect;
import com.salesforce.multicloudj.iam.model.GetAttachedPoliciesRequest;
import com.salesforce.multicloudj.iam.model.GetInlinePolicyDetailsRequest;
import com.salesforce.multicloudj.iam.model.PolicyDocument;
import com.salesforce.multicloudj.iam.model.RemovePolicyRequest;
import com.salesforce.multicloudj.iam.model.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

class InlinePolicyServiceTest {

  private static final String REQUESTED_ROLE = "App-Role";
  private static final String ROLE = "app-role";
  private static final String POLICY = "MyPolicy";

  private RamGateway gateway;
  private OwnershipReader ownership;
  private PolicyRemover remover;
  private InlinePolicyService service;
  private String nativeName;

  @BeforeEach
  void setUp() {
    gateway = mock(RamGateway.class);
    ownership = mock(OwnershipReader.class);
    remover = mock(PolicyRemover.class);
    service = new InlinePolicyService(gateway, ownership, remover);
    nativeName = InlinePolicyNaming.nativeName(ROLE, POLICY);
    when(gateway.getRole(any())).thenReturn(new GetRoleResponseBodyRole().setRoleName(ROLE));
    when(ownership.resolve(any(), any())).thenReturn(OwnershipReader.Resolved.MISSING);
    when(ownership.isOwned(any(), any(), any())).thenReturn(true);
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  private static PolicyDocument document(String name, String... resources) {
    Statement.StatementBuilder statement =
        Statement.builder().effect(Effect.ALLOW).action(Action.of("storage:GetObject"));
    for (String resource : resources) {
      statement.resource(resource);
    }
    return PolicyDocument.builder().name(name).statement(statement.build()).build();
  }

  private static AttachInlinePolicyRequest request(String role, PolicyDocument document) {
    return AttachInlinePolicyRequest.builder()
        .identityName(role)
        .policyDocument(document)
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  private static AttachInlinePolicyRequest request() {
    return request(REQUESTED_ROLE, document(POLICY, "storage://bucket/*"));
  }

  private static String translated() {
    return AliIamPolicyTranslator.translate(document(POLICY, "storage://bucket/*"));
  }

  private void verifyNoMutation() {
    verify(gateway, never()).createPolicy(any(), any(), any(), any());
    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).deletePolicyVersion(any(), any());
    verify(gateway, never()).deletePolicy(any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).detachPolicyFromRole(any(), any());
  }

  private static ListEntitiesForPolicyResponseBody entities(String role, int users, int groups) {
    ListEntitiesForPolicyResponseBody body = new ListEntitiesForPolicyResponseBody();
    if (role != null) {
      body.setRoles(
          new ListEntitiesForPolicyResponseBodyRoles()
              .setRole(
                  List.of(new ListEntitiesForPolicyResponseBodyRolesRole().setRoleName(role))));
    }
    if (users > 0) {
      body.setUsers(
          new ListEntitiesForPolicyResponseBodyUsers()
              .setUser(List.of(new ListEntitiesForPolicyResponseBodyUsersUser())));
    }
    if (groups > 0) {
      body.setGroups(
          new ListEntitiesForPolicyResponseBodyGroups()
              .setGroup(List.of(new ListEntitiesForPolicyResponseBodyGroupsGroup())));
    }
    return body;
  }

  private static ListEntitiesForPolicyResponseBody ramEntities(String... roles) {
    List<ListEntitiesForPolicyResponseBodyRolesRole> rows = new ArrayList<>();
    for (String role : roles) {
      rows.add(new ListEntitiesForPolicyResponseBodyRolesRole().setRoleName(role));
    }
    return new ListEntitiesForPolicyResponseBody()
        .setRoles(new ListEntitiesForPolicyResponseBodyRoles().setRole(rows))
        .setUsers(new ListEntitiesForPolicyResponseBodyUsers().setUser(new ArrayList<>()))
        .setGroups(new ListEntitiesForPolicyResponseBodyGroups().setGroup(new ArrayList<>()));
  }

  @Test
  void aNewPolicyIsCreatedWithTheCanonicalRoleTagsAndDescriptionThenAttached() {
    service.attach(request());

    InOrder order = inOrder(gateway, ownership);
    order.verify(gateway).getRole(REQUESTED_ROLE);
    order.verify(ownership).resolve(ROLE, POLICY);
    order.verify(gateway)
        .createPolicy(
            nativeName,
            translated(),
            InlinePolicyNaming.tagsFor(ROLE, POLICY),
            InlinePolicyNaming.description(ROLE, POLICY));
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).deletePolicy(any());
    verify(gateway, never()).createPolicyVersion(any(), any());
  }

  @Test
  void aFailedAttachRollsBackWithoutCascadeAndRethrowsTheOriginal() {
    TeaException limit = tea("LimitExceeded.Role.Policy", 409);
    doThrow(limit).when(gateway).attachPolicyToRole(any(), any());

    TeaException thrown = assertThrows(TeaException.class, () -> service.attach(request()));

    assertSame(limit, thrown);
    InOrder order = inOrder(gateway);
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    order.verify(gateway).deletePolicy(nativeName);
  }

  @Test
  void aRollbackFailureIsSuppressedOntoTheOriginalError() {
    TeaException limit = tea("LimitExceeded.Role.Policy", 409);
    TeaUnretryableException timeout = new TeaUnretryableException();
    doThrow(limit).when(gateway).attachPolicyToRole(any(), any());
    doThrow(timeout).when(gateway).deletePolicy(any());

    TeaException thrown = assertThrows(TeaException.class, () -> service.attach(request()));

    assertSame(limit, thrown);
    assertEquals(List.of(timeout), List.of(thrown.getSuppressed()));
  }

  @Test
  void anAlreadyAttachedPolicyAfterCreateIsSuccessWithoutRollback() {
    doThrow(tea("EntityAlreadyExists.Role.Policy", 409))
        .when(gateway)
        .attachPolicyToRole(any(), any());

    service.attach(request());

    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aCreateFailureOtherThanAlreadyExistsPropagatesWithoutAttachOrDelete() {
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).createPolicy(any(), any(), any(), any());

    assertSame(denied, assertThrows(TeaException.class, () -> service.attach(request())));

    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void losingTheCreateRaceToAnOwnedPolicyOverwritesIt() {
    doThrow(tea("EntityAlreadyExists.Policy", 409))
        .when(gateway)
        .createPolicy(any(), any(), any(), any());
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.MISSING)
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(ROLE, 0, 0));

    service.attach(request());

    InOrder order = inOrder(gateway, ownership);
    order.verify(gateway).listEntitiesForPolicy(nativeName);
    order.verify(ownership).readTags(nativeName);
    order.verify(ownership).isOwned(any(), eq(ROLE), eq(POLICY));
    order.verify(gateway).createPolicyVersion(nativeName, translated());
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void losingTheCreateRaceToAForeignPolicyIsAConflictAfterOneRetriedResolve() {
    doThrow(tea("EntityAlreadyExists.Policy", 409))
        .when(gateway)
        .createPolicy(any(), any(), any(), any());
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.MISSING)
        .thenReturn(OwnershipReader.Resolved.NOT_OWNED);

    assertThrows(ResourceConflictException.class, () -> service.attach(request()));

    verify(ownership, times(3)).resolve(ROLE, POLICY);
    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aPolicyThatVanishedAgainAfterTheRaceSurfacesTheOriginalFailure() {
    TeaException exists = tea("EntityAlreadyExists.Policy", 409);
    doThrow(exists).when(gateway).createPolicy(any(), any(), any(), any());

    assertSame(exists, assertThrows(TeaException.class, () -> service.attach(request())));

    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void anOwnedPolicyWithADifferentDocumentGetsANewDefaultVersionAndIsAttached() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(ROLE, 0, 0));

    service.attach(request());

    InOrder order = inOrder(gateway, ownership);
    order.verify(gateway).listEntitiesForPolicy(nativeName);
    order.verify(ownership).readTags(nativeName);
    order.verify(ownership).isOwned(any(), eq(ROLE), eq(POLICY));
    order.verify(gateway).createPolicyVersion(nativeName, translated());
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).createPolicy(any(), any(), any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"{not json", "not json at all"})
  void aStoredDocumentThatCannotBeComparedIsTreatedAsDifferentAndGetsANewVersion(String stored) {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(stored));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(ROLE, 0, 0));

    service.attach(request());

    InOrder order = inOrder(gateway, ownership);
    order.verify(gateway).listEntitiesForPolicy(nativeName);
    order.verify(ownership).isOwned(any(), eq(ROLE), eq(POLICY));
    order.verify(gateway).createPolicyVersion(nativeName, translated());
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aDetachedOwnedPolicyWithAChangedDocumentIsGivenAVersionWhenRamListsNoEntities() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(ramEntities());

    service.attach(request());

    InOrder order = inOrder(gateway);
    order.verify(gateway).createPolicyVersion(nativeName, translated());
    order.verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void theRoleItselfListedBesideEmptyUsersAndGroupsIsNotAConflict() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(ramEntities(ROLE));

    service.attach(request());

    verify(gateway).createPolicyVersion(nativeName, translated());
    verify(gateway).attachPolicyToRole(ROLE, nativeName);
  }

  @Test
  void ownershipLostBeforeTheNewVersionIsAConflictWithNoMutation() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(ROLE, 0, 0));
    when(ownership.isOwned(any(), any(), any())).thenReturn(false);

    ResourceConflictException e =
        assertThrows(ResourceConflictException.class, () -> service.attach(request()));

    assertEquals("policy name is in use and is not managed by this client", e.getMessage());
    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aDeniedTagReadBeforeTheNewVersionPropagatesWithNoMutation() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(ROLE, 0, 0));
    TeaException denied = tea("NoPermission", 403);
    when(ownership.readTags(any())).thenThrow(denied);

    assertSame(denied, assertThrows(TeaException.class, () -> service.attach(request())));

    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void theOwnershipRecheckIsSkippedWhenNoVersionWillBeCreated() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(translated()));

    service.attach(request());

    verify(ownership, never()).readTags(any());
    verify(gateway, never()).listEntitiesForPolicy(any());
  }

  @Test
  void anIdenticalDocumentMakesNoVersionCallButStillEnsuresTheAttachment() {
    String reformatted = translated().replace(",", " , ").replace("{", "{ ");
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(reformatted));
    doThrow(tea("EntityAlreadyExists.Role.Policy", 409))
        .when(gateway)
        .attachPolicyToRole(any(), any());

    service.attach(request());

    verify(gateway, never()).listEntitiesForPolicy(any());
    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway).attachPolicyToRole(ROLE, nativeName);
  }

  @Test
  void anOwnedButUnattachedOrphanIsAdopted() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(translated()));

    service.attach(request());

    verify(gateway).attachPolicyToRole(ROLE, nativeName);
    verify(gateway, never()).createPolicy(any(), any(), any(), any());
  }

  @Test
  void aFailedAttachOfAnExistingOwnedPolicyNeverDeletesIt() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(translated()));
    TeaException limit = tea("LimitExceeded.Role.Policy", 409);
    doThrow(limit).when(gateway).attachPolicyToRole(any(), any());

    assertSame(limit, assertThrows(TeaException.class, () -> service.attach(request())));

    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aPolicyNameInUseByAForeignPolicyIsAConflictWithoutAnyMutation() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.NOT_OWNED);

    assertThrows(ResourceConflictException.class, () -> service.attach(request()));

    verifyNoMutation();
    verify(gateway, never()).listEntitiesForPolicy(any());
  }

  @Test
  void anOwnedPolicyUsedByAnotherRoleUserOrGroupIsNeverGivenANewVersion() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned("{\"Version\":\"1\",\"Statement\":[]}"));
    List<ListEntitiesForPolicyResponseBody> sharing =
        List.of(entities("other-role", 0, 0), entities(ROLE, 1, 0), entities(ROLE, 0, 1));
    for (ListEntitiesForPolicyResponseBody entities : sharing) {
      when(gateway.listEntitiesForPolicy(any())).thenReturn(entities);

      assertThrows(ResourceConflictException.class, () -> service.attach(request()));
    }

    verify(gateway, never()).createPolicyVersion(any(), any());
    verify(gateway, never()).attachPolicyToRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aMissingRoleFailsBeforeAnythingElseHappens() {
    TeaException missing = tea("EntityNotExist.Role", 404);
    doThrow(missing).when(gateway).getRole(any());

    assertSame(missing, assertThrows(TeaException.class, () -> service.attach(request())));

    verifyNoInteractions(ownership);
    verifyNoMutation();
  }

  @Test
  void aRoleWithoutANameFromTheServiceFailsClosed() {
    when(gateway.getRole(any())).thenReturn(new GetRoleResponseBodyRole());

    assertThrows(UnknownException.class, () -> service.attach(request()));

    verifyNoInteractions(ownership);
    verifyNoMutation();
  }

  @Test
  void aFailedOwnershipLookupMutatesNothing() {
    TeaException denied = tea("NoPermission", 403);
    when(ownership.resolve(any(), any())).thenThrow(denied);

    assertSame(denied, assertThrows(TeaException.class, () -> service.attach(request())));

    verifyNoMutation();
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = {"a+b", "a=b", "a,b", "a b", "ünï"})
  void anInvalidPolicyNameIsRejectedBeforeAnyRamCall(String name) {
    AttachInlinePolicyRequest request = request(REQUESTED_ROLE, document(name, "*"));

    assertThrows(InvalidArgumentException.class, () -> service.attach(request));

    verifyNoInteractions(gateway, ownership);
  }

  @Test
  void aTooLongPolicyNameIsRejectedBeforeAnyRamCall() {
    AttachInlinePolicyRequest request =
        request(REQUESTED_ROLE, document("p".repeat(112), "*"));

    assertThrows(InvalidArgumentException.class, () -> service.attach(request));

    verifyNoInteractions(gateway, ownership);
  }

  @ParameterizedTest
  @ValueSource(strings = {"has space", "ünï"})
  void aRoleNameIsPassedToGetRoleUnchangedAndItsFailurePropagates(String role) {
    TeaException unknown = tea("EntityNotExist.Role", 404);
    doThrow(unknown).when(gateway).getRole(any());

    assertSame(
        unknown,
        assertThrows(
            TeaException.class, () -> service.attach(request(role, document(POLICY, "*")))));

    verify(gateway).getRole(role);
    verify(gateway, never()).createPolicy(any(), any(), any(), any());
    verifyNoInteractions(ownership);
  }

  @Test
  void anUntranslatableDocumentIsRejectedBeforeAnyRamCall() {
    Statement withPrincipal =
        Statement.builder()
            .effect(Effect.ALLOW)
            .action(Action.of("storage:GetObject"))
            .resource("*")
            .principal("acs:ram::1:root")
            .build();
    Statement unsupportedAction =
        Statement.builder()
            .effect(Effect.ALLOW)
            .action(Action.of("kms:Decrypt"))
            .resource("*")
            .build();
    for (Statement statement : List.of(withPrincipal, unsupportedAction)) {
      AttachInlinePolicyRequest request =
          request(
              REQUESTED_ROLE,
              PolicyDocument.builder().name(POLICY).statement(statement).build());

      assertThrows(InvalidArgumentException.class, () -> service.attach(request));
    }

    verifyNoInteractions(gateway, ownership);
  }

  @Test
  void anOversizedTranslatedDocumentIsRejectedBeforeAnyRamCall() {
    List<String> resources = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      resources.add("storage://bucket/" + "k".repeat(30) + i);
    }
    AttachInlinePolicyRequest request =
        request(REQUESTED_ROLE, document(POLICY, resources.toArray(new String[0])));

    InvalidArgumentException e =
        assertThrows(InvalidArgumentException.class, () -> service.attach(request));

    assertFalse(e.getMessage().contains("kkkkk"));
    assertTrue(e.getMessage().contains("6144"));
    verifyNoInteractions(gateway, ownership);
  }

  private static GetInlinePolicyDetailsRequest detailsRequest(
      String role, String identity, String policy) {
    return GetInlinePolicyDetailsRequest.builder()
        .roleName(role)
        .identityName(identity)
        .policyName(policy)
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  private static GetAttachedPoliciesRequest listRequest(String role, String identity) {
    return GetAttachedPoliciesRequest.builder()
        .roleName(role)
        .identityName(identity)
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  private static ListPoliciesForRoleResponseBodyPoliciesPolicy attachedRow(
      String type, String name) {
    return new ListPoliciesForRoleResponseBodyPoliciesPolicy()
        .setPolicyType(type)
        .setPolicyName(name);
  }

  private static final String STORED = "{ \"Version\" : \"1\",\n \"Statement\": [] }";

  @Test
  void detailsOfAnOwnedAttachedPolicyReturnTheStoredDocumentVerbatim() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(STORED));
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", nativeName)));

    String details = service.getDetails(detailsRequest(null, REQUESTED_ROLE, POLICY));

    assertSame(STORED, details);
    verify(gateway).getRole(REQUESTED_ROLE);
    verifyNoMutation();
  }

  @Test
  void detailsMatchTheAttachedNameIgnoringCaseButOnlyForCustomPolicies() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(STORED));
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", nativeName.toUpperCase())));

    assertEquals(STORED, service.getDetails(detailsRequest(ROLE, null, POLICY)));

    when(gateway.listPoliciesForRole(ROLE)).thenReturn(List.of(attachedRow("System", nativeName)));

    assertThrows(
        ResourceNotFoundException.class,
        () -> service.getDetails(detailsRequest(ROLE, null, POLICY)));
  }

  @Test
  void missingForeignAndUnattachedPoliciesGiveTheSameNotFound() {
    List<OwnershipReader.Resolved> notOwned =
        List.of(OwnershipReader.Resolved.MISSING, OwnershipReader.Resolved.NOT_OWNED);
    List<String> messages = new ArrayList<>();
    for (OwnershipReader.Resolved resolved : notOwned) {
      when(ownership.resolve(ROLE, POLICY)).thenReturn(resolved);
      messages.add(
          assertThrows(
                  ResourceNotFoundException.class,
                  () -> service.getDetails(detailsRequest(ROLE, null, POLICY)))
              .getMessage());
    }
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(STORED));
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", "mcj-000000000000-other")));
    messages.add(
        assertThrows(
                ResourceNotFoundException.class,
                () -> service.getDetails(detailsRequest(ROLE, null, POLICY)))
            .getMessage());

    assertEquals(1, messages.stream().distinct().count());
    assertEquals("inline policy not found", messages.get(0));
    verifyNoMutation();
  }

  @Test
  void detailsOfAMissingOrForeignPolicyNeverListTheRolesPolicies() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.NOT_OWNED);

    assertThrows(
        ResourceNotFoundException.class,
        () -> service.getDetails(detailsRequest(ROLE, null, POLICY)));

    verify(gateway, never()).listPoliciesForRole(any());
  }

  @Test
  void detailsRejectBadInputsBeforeAnyRamCall() {
    List<GetInlinePolicyDetailsRequest> bad =
        List.of(
            detailsRequest(null, null, POLICY),
            detailsRequest("r1", "r2", POLICY),
            detailsRequest(ROLE, null, null),
            detailsRequest(ROLE, null, ""),
            detailsRequest(ROLE, null, "a+b"));
    for (GetInlinePolicyDetailsRequest request : bad) {
      assertThrows(InvalidArgumentException.class, () -> service.getDetails(request));
    }

    verifyNoInteractions(gateway, ownership);
  }

  @Test
  void detailsOfAMissingRoleFailBeforeTheOwnershipLookup() {
    TeaException missing = tea("EntityNotExist.Role", 404);
    doThrow(missing).when(gateway).getRole(any());

    assertSame(
        missing,
        assertThrows(
            TeaException.class, () -> service.getDetails(detailsRequest(ROLE, null, POLICY))));

    verifyNoInteractions(ownership);
  }

  @Test
  void aDeniedTagReadOrAttachmentListPropagatesAndReturnsNothing() {
    TeaException denied = tea("NoPermission", 403);
    when(ownership.resolve(any(), any())).thenThrow(denied);

    assertSame(
        denied,
        assertThrows(
            TeaException.class, () -> service.getDetails(detailsRequest(ROLE, null, POLICY))));

    doReturn(OwnershipReader.Resolved.owned(STORED)).when(ownership).resolve(ROLE, POLICY);
    doThrow(denied).when(gateway).listPoliciesForRole(any());

    assertSame(
        denied,
        assertThrows(
            TeaException.class, () -> service.getDetails(detailsRequest(ROLE, null, POLICY))));
    verifyNoMutation();
  }

  @Test
  void theAttachedListHoldsOnlyOwnedAttachedPoliciesDistinctAndSorted() {
    String zeta = InlinePolicyNaming.nativeName(ROLE, "Zeta");
    String alpha = InlinePolicyNaming.nativeName(ROLE, "alpha");
    String unattached = InlinePolicyNaming.nativeName(ROLE, "Unattached");
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(
            List.of(
                attachedRow("Custom", zeta),
                attachedRow("Custom", alpha.toUpperCase()),
                attachedRow("Custom", "ForeignCustomPolicy"),
                attachedRow("System", "AliyunOSSFullAccess"),
                attachedRow("System", nativeName)));
    when(ownership.enumerateOwned(ROLE))
        .thenReturn(
            List.of(
                new OwnershipReader.OwnedPolicy(zeta, "Zeta"),
                new OwnershipReader.OwnedPolicy(unattached, "Unattached"),
                new OwnershipReader.OwnedPolicy(alpha, "alpha"),
                new OwnershipReader.OwnedPolicy(alpha, "alpha"),
                new OwnershipReader.OwnedPolicy(nativeName, POLICY)));

    List<String> names = service.listAttached(listRequest(null, REQUESTED_ROLE));

    assertEquals(List.of("Zeta", "alpha"), names);
    verify(gateway).getRole(REQUESTED_ROLE);
    verifyNoMutation();
  }

  @Test
  void theAttachedListIsEmptyWhenNothingIsOwnedOrAttached() {
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", "ForeignCustomPolicy")));
    when(ownership.enumerateOwned(ROLE)).thenReturn(List.of());

    assertTrue(service.listAttached(listRequest(ROLE, null)).isEmpty());

    when(gateway.listPoliciesForRole(ROLE)).thenReturn(List.of());
    when(ownership.enumerateOwned(ROLE))
        .thenReturn(List.of(new OwnershipReader.OwnedPolicy(nativeName, POLICY)));

    assertTrue(service.listAttached(listRequest(ROLE, null)).isEmpty());
  }

  @Test
  void theAttachedListRejectsBadRoleSelectionBeforeAnyRamCall() {
    for (GetAttachedPoliciesRequest request :
        List.of(listRequest(null, null), listRequest("r1", "r2"))) {
      assertThrows(InvalidArgumentException.class, () -> service.listAttached(request));
    }

    verifyNoInteractions(gateway, ownership);
  }

  @Test
  void theAttachedListFailsWholeWhenEitherReadFails() {
    TeaException denied = tea("NoPermission", 403);
    when(gateway.listPoliciesForRole(any())).thenThrow(denied);

    assertSame(
        denied,
        assertThrows(TeaException.class, () -> service.listAttached(listRequest(ROLE, null))));

    doReturn(List.of()).when(gateway).listPoliciesForRole(any());
    doThrow(denied).when(ownership).enumerateOwned(any());

    assertSame(
        denied,
        assertThrows(TeaException.class, () -> service.listAttached(listRequest(ROLE, null))));
    verifyNoMutation();
  }

  @Test
  void aMissingRoleFailsTheListBeforeAnyOtherRead() {
    TeaException missing = tea("EntityNotExist.Role", 404);
    doThrow(missing).when(gateway).getRole(any());

    assertSame(
        missing,
        assertThrows(TeaException.class, () -> service.listAttached(listRequest(ROLE, null))));

    verify(gateway, never()).listPoliciesForRole(any());
    verifyNoInteractions(ownership);
  }

  private static RemovePolicyRequest removeRequest(String role, String policy) {
    return RemovePolicyRequest.builder()
        .identityName(role)
        .policyName(policy)
        .tenantId("1234567890")
        .region("cn-hangzhou")
        .build();
  }

  @Test
  void removingAnOwnedPolicyRunsTheStrictSequenceOnTheCanonicalRole() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(STORED));

    service.remove(removeRequest(REQUESTED_ROLE, POLICY));

    InOrder order = inOrder(gateway, ownership, remover);
    order.verify(gateway).getRole(REQUESTED_ROLE);
    order.verify(ownership).resolve(ROLE, POLICY);
    order.verify(remover).remove(ROLE, nativeName, PolicyRemover.Mode.STRICT);
    verifyNoMutation();
  }

  @Test
  void aMissingOrForeignPolicyIsTheSameNotFoundAndNothingIsRemoved() {
    List<String> messages = new ArrayList<>();
    for (OwnershipReader.Resolved resolved :
        List.of(OwnershipReader.Resolved.MISSING, OwnershipReader.Resolved.NOT_OWNED)) {
      when(ownership.resolve(ROLE, POLICY)).thenReturn(resolved);
      messages.add(
          assertThrows(
                  ResourceNotFoundException.class,
                  () -> service.remove(removeRequest(ROLE, POLICY)))
              .getMessage());
    }

    assertEquals(List.of("inline policy not found", "inline policy not found"), messages);
    verifyNoInteractions(remover);
    verifyNoMutation();
  }

  @Test
  void aSecondRemovalAfterACompletedOneIsNotFound() {
    when(ownership.resolve(ROLE, POLICY))
        .thenReturn(OwnershipReader.Resolved.owned(STORED))
        .thenReturn(OwnershipReader.Resolved.MISSING);

    service.remove(removeRequest(ROLE, POLICY));

    assertThrows(
        ResourceNotFoundException.class, () -> service.remove(removeRequest(ROLE, POLICY)));
    verify(remover, times(1)).remove(any(), any(), any());
  }

  @Test
  void removalRejectsBadInputsBeforeAnyRamCall() {
    List<RemovePolicyRequest> bad =
        List.of(
            removeRequest(ROLE, null),
            removeRequest(ROLE, ""),
            removeRequest(ROLE, "a+b"),
            removeRequest(ROLE, "p".repeat(112)));
    for (RemovePolicyRequest request : bad) {
      assertThrows(InvalidArgumentException.class, () -> service.remove(request));
    }

    verifyNoInteractions(gateway, ownership, remover);
  }

  @Test
  void removalOfAMissingRoleStopsBeforeTheOwnershipLookup() {
    TeaException missing = tea("EntityNotExist.Role", 404);
    doThrow(missing).when(gateway).getRole(any());

    assertSame(
        missing,
        assertThrows(TeaException.class, () -> service.remove(removeRequest(ROLE, POLICY))));

    verifyNoInteractions(ownership, remover);
  }

  @Test
  void aDeniedOwnershipReadPropagatesWithoutRemoving() {
    TeaException denied = tea("NoPermission", 403);
    when(ownership.resolve(any(), any())).thenThrow(denied);

    assertSame(
        denied,
        assertThrows(TeaException.class, () -> service.remove(removeRequest(ROLE, POLICY))));

    verifyNoInteractions(remover);
  }

  @Test
  void failuresOfTheSequencePropagateUnchanged() {
    when(ownership.resolve(ROLE, POLICY)).thenReturn(OwnershipReader.Resolved.owned(STORED));
    ResourceConflictException shared = new ResourceConflictException("shared");
    TeaException denied = tea("NoPermission", 403);
    doThrow(shared).doThrow(denied).when(remover).remove(any(), any(), any());

    assertSame(
        shared,
        assertThrows(
            ResourceConflictException.class, () -> service.remove(removeRequest(ROLE, POLICY))));
    assertSame(
        denied,
        assertThrows(TeaException.class, () -> service.remove(removeRequest(ROLE, POLICY))));
  }

  private static final String NOT_MANAGED_MESSAGE =
      "role has attached policies that are not managed by this client";

  private String named(String policy) {
    return InlinePolicyNaming.nativeName(ROLE, policy);
  }

  private void givenAttached(ListPoliciesForRoleResponseBodyPoliciesPolicy... rows) {
    when(gateway.listPoliciesForRole(ROLE)).thenReturn(List.of(rows));
  }

  private void givenOwnedTags(String policy) {
    List<InlinePolicyNaming.PolicyTag> tags = InlinePolicyNaming.tagsFor(ROLE, policy);
    when(ownership.readTags(named(policy))).thenReturn(tags);
    when(ownership.ownedPolicyName(eq(named(policy)), any(), eq(ROLE)))
        .thenReturn(Optional.of(policy));
  }

  private void verifyNothingDetachedOrRemoved() {
    verifyNoInteractions(remover);
    verify(gateway, never()).detachPolicyFromRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
    verify(gateway, never()).deletePolicyVersion(any(), any());
  }

  @Test
  void ownedPoliciesAreRemovedLenientlyInNameOrderAfterEveryPolicyIsClassified() {
    givenOwnedTags("Beta");
    givenOwnedTags("Alpha");
    givenAttached(attachedRow("Custom", named("Beta")), attachedRow("Custom", named("Alpha")));

    String canonical = service.deleteOwnedPolicies(REQUESTED_ROLE);

    assertEquals(ROLE, canonical);
    InOrder order = inOrder(gateway, ownership, remover);
    order.verify(gateway).getRole(REQUESTED_ROLE);
    order.verify(gateway).listPoliciesForRole(ROLE);
    order.verify(ownership).readTags(named("Alpha"));
    order.verify(ownership).readTags(named("Beta"));
    order.verify(ownership).enumerateOwned(ROLE);
    order.verify(remover).remove(ROLE, named("Alpha"), PolicyRemover.Mode.LENIENT);
    order.verify(remover).remove(ROLE, named("Beta"), PolicyRemover.Mode.LENIENT);
    verifyNoMutation();
  }

  @Test
  void aRoleWithNoAttachedPoliciesNeedsNoRemoval() {
    givenAttached();

    assertEquals(ROLE, service.deleteOwnedPolicies(ROLE));

    verifyNothingDetachedOrRemoved();
    verify(ownership, never()).readTags(any());
  }

  @Test
  void anyNonOwnedAttachmentFailsBeforeAnythingIsRemovedEvenAfterOwnedOnes() {
    List<ListPoliciesForRoleResponseBodyPoliciesPolicy> foreign =
        List.of(
            attachedRow("Custom", named("Zeta")),
            attachedRow("Custom", "AliyunForeignCustom"),
            attachedRow("System", "AliyunOSSFullAccess"),
            attachedRow("System", named("Zeta")),
            attachedRow("Custom", "mcj-000000000000-Other"));
    for (ListPoliciesForRoleResponseBodyPoliciesPolicy row : foreign) {
      givenOwnedTags("Alpha");
      givenOwnedTags("Zeta");
      when(ownership.ownedPolicyName(eq(named("Zeta")), any(), eq(ROLE)))
          .thenReturn(Optional.empty());
      givenAttached(attachedRow("Custom", named("Alpha")), row);

      ResourceConflictException e =
          assertThrows(ResourceConflictException.class, () -> service.deleteOwnedPolicies(ROLE));

      assertEquals(NOT_MANAGED_MESSAGE, e.getMessage());
      verifyNothingDetachedOrRemoved();
    }
  }

  @Test
  void aCandidateWithOurPrefixButNoProvingTagsIsNotOwned() {
    when(ownership.readTags(named("Untagged"))).thenReturn(List.of());
    when(ownership.ownedPolicyName(eq(named("Untagged")), any(), eq(ROLE)))
        .thenReturn(Optional.empty());
    givenAttached(attachedRow("Custom", named("Untagged")));

    assertThrows(ResourceConflictException.class, () -> service.deleteOwnedPolicies(ROLE));

    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aSystemPolicyOrOneWithoutTheRolePrefixIsNeverTagReadOrDetached() {
    givenAttached(attachedRow("System", named("Looks")), attachedRow("Custom", "OtherPolicy"));

    assertThrows(ResourceConflictException.class, () -> service.deleteOwnedPolicies(ROLE));

    verify(ownership, never()).readTags(any());
    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aFailedTagReadPropagatesWithNoRemovalEvenForOwnedPoliciesListedBefore() {
    TeaException denied = tea("NoPermission", 403);
    givenOwnedTags("Alpha");
    when(ownership.readTags(named("Beta"))).thenThrow(denied);
    givenAttached(attachedRow("Custom", named("Alpha")), attachedRow("Custom", named("Beta")));

    assertSame(denied, assertThrows(TeaException.class, () -> service.deleteOwnedPolicies(ROLE)));

    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aMissingRoleStopsBeforeAnyListingOrRemoval() {
    TeaException missing = tea("EntityNotExist.Role", 404);
    doThrow(missing).when(gateway).getRole(any());

    assertSame(
        missing, assertThrows(TeaException.class, () -> service.deleteOwnedPolicies(ROLE)));

    verify(gateway, never()).listPoliciesForRole(any());
    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aFailedListOfTheRolesPoliciesPropagatesWithNoRemoval() {
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).listPoliciesForRole(any());

    assertSame(denied, assertThrows(TeaException.class, () -> service.deleteOwnedPolicies(ROLE)));

    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aRoleNameIsPassedToGetRoleUnchangedWithNoFurtherCallWhenItFails() {
    TeaException unknown = tea("EntityNotExist.Role", 404);
    doThrow(unknown).when(gateway).getRole(any());

    assertSame(
        unknown,
        assertThrows(TeaException.class, () -> service.deleteOwnedPolicies("has space")));

    verify(gateway).getRole("has space");
    verify(gateway, never()).listPoliciesForRole(any());
    verifyNoInteractions(ownership, remover);
  }

  private InlinePolicyService serviceWithRealReaderAndRemover() {
    OwnershipReader reader = new OwnershipReader(gateway);
    return new InlinePolicyService(gateway, reader, new PolicyRemover(gateway, reader));
  }

  private void givenGatewayTags(String nativeName, String role, String policy) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    for (InlinePolicyNaming.PolicyTag tag : InlinePolicyNaming.tagsFor(role, policy)) {
      rows.add(
          new ListTagResourcesResponseBodyTagResources()
              .setResourceName(nativeName)
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    when(gateway.listTagResources(List.of(nativeName))).thenReturn(rows);
  }

  @Test
  void policiesOfRolesWhoseNamesArePrefixesOrCaseVariantsAreNeverMixedUp() {
    InlinePolicyService real = serviceWithRealReaderAndRemover();
    for (String otherRole : List.of("app-role-2", "App-Role", "app-rol", "app")) {
      String foreignName = InlinePolicyNaming.nativeName(otherRole, POLICY);
      givenGatewayTags(foreignName, otherRole, POLICY);
      when(gateway.listPoliciesForRole(ROLE))
          .thenReturn(List.of(attachedRow("Custom", foreignName)));

      assertThrows(ResourceConflictException.class, () -> real.deleteOwnedPolicies(ROLE));
    }

    verify(gateway, never()).detachPolicyFromRole(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aPolicyWhoseTagsNameAnotherRoleIsForeignEvenWithThisRolesNamePrefix() {
    InlinePolicyService real = serviceWithRealReaderAndRemover();
    givenGatewayTags(nativeName, "other-role", POLICY);
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", nativeName)));

    assertThrows(ResourceConflictException.class, () -> real.deleteOwnedPolicies(ROLE));

    verify(gateway, never()).detachPolicyFromRole(any(), any());
  }

  @Test
  void anAlreadyMissingOwnedPolicyDoesNotStopTheLoop() {
    InlinePolicyService real = serviceWithRealReaderAndRemover();
    String gone = named("Alpha");
    String present = named("Beta");
    givenGatewayTags(gone, ROLE, "Alpha");
    givenGatewayTags(present, ROLE, "Beta");
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", gone), attachedRow("Custom", present)));
    doThrow(tea("EntityNotExist.Policy", 404)).when(gateway).detachPolicyFromRole(ROLE, gone);
    when(gateway.listEntitiesForPolicy(present)).thenReturn(entities(null, 0, 0));

    assertEquals(ROLE, real.deleteOwnedPolicies(ROLE));

    verify(gateway, never()).deletePolicy(gone);
    verify(gateway).deletePolicy(present);
  }

  @Test
  void aLenientFailureOtherThanNotFoundPropagatesAndStopsTheLoop() {
    InlinePolicyService real = serviceWithRealReaderAndRemover();
    String first = named("Alpha");
    String second = named("Beta");
    givenGatewayTags(first, ROLE, "Alpha");
    givenGatewayTags(second, ROLE, "Beta");
    when(gateway.listPoliciesForRole(ROLE))
        .thenReturn(List.of(attachedRow("Custom", first), attachedRow("Custom", second)));
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).detachPolicyFromRole(ROLE, first);

    assertSame(denied, assertThrows(TeaException.class, () -> real.deleteOwnedPolicies(ROLE)));

    verify(gateway, never()).detachPolicyFromRole(ROLE, second);
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aNullRowANullNameAndANullTypeEachCountAsNotOwned() {
    givenOwnedTags("Alpha");
    List<ListPoliciesForRoleResponseBodyPoliciesPolicy> odd =
        Arrays.asList(
            null,
            attachedRow("Custom", null),
            attachedRow(null, named("Zeta")),
            new ListPoliciesForRoleResponseBodyPoliciesPolicy());
    for (ListPoliciesForRoleResponseBodyPoliciesPolicy row : odd) {
      when(gateway.listPoliciesForRole(ROLE))
          .thenReturn(Arrays.asList(attachedRow("Custom", named("Alpha")), row));

      assertThrows(ResourceConflictException.class, () -> service.deleteOwnedPolicies(ROLE));
    }

    verifyNothingDetachedOrRemoved();
  }

  private InlinePolicyService serviceWithRealReaderAndMockedRemover() {
    return new InlinePolicyService(gateway, new OwnershipReader(gateway), remover);
  }

  @Test
  void anUpperCasePrefixIsACandidateAndIsRemovedOnlyWhenItsTagsProveOwnership() {
    InlinePolicyService real = serviceWithRealReaderAndMockedRemover();
    String shouted = named("Alpha").replace("mcj-", "MCJ-");
    givenGatewayTags(shouted, ROLE, "Alpha");
    when(gateway.listPoliciesForRole(ROLE)).thenReturn(List.of(attachedRow("Custom", shouted)));

    real.deleteOwnedPolicies(ROLE);

    verify(remover).remove(ROLE, shouted, PolicyRemover.Mode.LENIENT);

    givenGatewayTags(shouted, "other-role", "Alpha");

    assertThrows(ResourceConflictException.class, () -> real.deleteOwnedPolicies(ROLE));
    verify(remover, times(1)).remove(any(), any(), any());
  }

  @Test
  void anOwnedPolicyThatIsNotAttachedIsFoundByEnumerationAndRemoved() {
    givenAttached();
    when(ownership.enumerateOwned(ROLE))
        .thenReturn(List.of(new OwnershipReader.OwnedPolicy(named("Orphan"), "Orphan")));

    service.deleteOwnedPolicies(ROLE);

    verify(remover).remove(ROLE, named("Orphan"), PolicyRemover.Mode.LENIENT);
    verify(remover, times(1)).remove(any(), any(), any());
  }

  @Test
  void overlappingAttachedAndEnumeratedNamesAreRemovedOnceIgnoringCaseInNameOrder() {
    givenOwnedTags("Beta");
    givenAttached(attachedRow("Custom", named("Beta")));
    when(ownership.enumerateOwned(ROLE))
        .thenReturn(
            List.of(
                new OwnershipReader.OwnedPolicy(named("Beta").toUpperCase(), "Beta"),
                new OwnershipReader.OwnedPolicy(named("Alpha"), "Alpha")));

    service.deleteOwnedPolicies(ROLE);

    InOrder order = inOrder(remover);
    order.verify(remover).remove(ROLE, named("Alpha"), PolicyRemover.Mode.LENIENT);
    order.verify(remover).remove(ROLE, named("Beta"), PolicyRemover.Mode.LENIENT);
    verify(remover, times(2)).remove(any(), any(), any());
  }

  @Test
  void aFailedEnumerationPropagatesWithNothingRemoved() {
    givenOwnedTags("Alpha");
    givenAttached(attachedRow("Custom", named("Alpha")));
    TeaException denied = tea("NoPermission", 403);
    when(ownership.enumerateOwned(ROLE)).thenThrow(denied);

    assertSame(denied, assertThrows(TeaException.class, () -> service.deleteOwnedPolicies(ROLE)));

    verifyNothingDetachedOrRemoved();
  }

  @Test
  void aForeignAttachmentFailsBeforeAnyEnumeration() {
    givenAttached(attachedRow("Custom", "ForeignCustomPolicy"));

    assertThrows(ResourceConflictException.class, () -> service.deleteOwnedPolicies(ROLE));

    verify(ownership, never()).enumerateOwned(any());
    verifyNothingDetachedOrRemoved();
  }
}
