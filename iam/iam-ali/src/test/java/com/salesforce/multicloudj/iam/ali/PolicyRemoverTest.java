package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroups;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroupsGroup;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRoles;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRolesRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsers;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsersUser;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.aliyun.tea.TeaException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import com.salesforce.multicloudj.iam.ali.PolicyRemover.Mode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

class PolicyRemoverTest {

  private static final String ROLE = "app-role";
  private static final String POLICY = "MyPolicy";

  private RamGateway gateway;
  private PolicyRemover remover;
  private String name;

  @BeforeEach
  void setUp() {
    gateway = mock(RamGateway.class);
    remover = new PolicyRemover(gateway, new OwnershipReader(gateway));
    name = InlinePolicyNaming.nativeName(ROLE, POLICY);
    givenOwnedPolicyWithVersions(version("v1", true));
  }

  private static TeaException tea(String code, int status) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(status);
    return exception;
  }

  private static ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion version(
      String id, Boolean isDefault) {
    return new ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion()
        .setVersionId(id)
        .setIsDefaultVersion(isDefault);
  }

  private static List<ListTagResourcesResponseBodyTagResources> ownerTags(
      String policyName, String role, String policy) {
    List<ListTagResourcesResponseBodyTagResources> rows = new ArrayList<>();
    for (PolicyTag tag : InlinePolicyNaming.tagsFor(role, policy)) {
      rows.add(
          new ListTagResourcesResponseBodyTagResources()
              .setResourceName(policyName)
              .setTagKey(tag.key())
              .setTagValue(tag.value()));
    }
    return rows;
  }

  private void givenOwnedPolicyWithVersions(
      ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion... versions) {
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(0, 0, 0));
    when(gateway.listTagResources(any())).thenReturn(ownerTags(name, ROLE, POLICY));
    when(gateway.listPolicyVersions(any())).thenReturn(List.of(versions));
  }

  private static ListEntitiesForPolicyResponseBody entities(int roles, int users, int groups) {
    ListEntitiesForPolicyResponseBody body = new ListEntitiesForPolicyResponseBody();
    if (roles > 0) {
      body.setRoles(
          new ListEntitiesForPolicyResponseBodyRoles()
              .setRole(List.of(new ListEntitiesForPolicyResponseBodyRolesRole())));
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

  private void verifyNothingDestroyed() {
    verify(gateway, never()).deletePolicyVersion(any(), any());
    verify(gateway, never()).deletePolicy(any());
  }

  private void verifyNothingReadOrDestroyedAfterDetach() {
    verify(gateway, never()).listEntitiesForPolicy(any());
    verify(gateway, never()).listTagResources(any());
    verify(gateway, never()).listPolicyVersions(any());
    verifyNothingDestroyed();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void fullRemovalRunsDetachEntitiesTagCheckVersionsThenDelete(Mode mode) {
    givenOwnedPolicyWithVersions(version("v1", true), version("v2", false));

    remover.remove(ROLE, name, mode);

    InOrder order = inOrder(gateway);
    order.verify(gateway).detachPolicyFromRole(ROLE, name);
    order.verify(gateway).listEntitiesForPolicy(name);
    order.verify(gateway).listTagResources(List.of(name));
    order.verify(gateway).listPolicyVersions(name);
    order.verify(gateway).deletePolicyVersion(name, "v2");
    order.verify(gateway).deletePolicy(name);
    verify(gateway, times(1)).deletePolicy(name);
    verify(gateway, never()).deletePolicyVersion(name, "v1");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void onlyNonDefaultVersionsAreDeletedAcrossFiveVersions(Mode mode) {
    givenOwnedPolicyWithVersions(
        version("v1", false),
        version("v2", false),
        version("v3", true),
        version("v4", false),
        version("v5", false));

    remover.remove(ROLE, name, mode);

    InOrder order = inOrder(gateway);
    order.verify(gateway).deletePolicyVersion(name, "v1");
    order.verify(gateway).deletePolicyVersion(name, "v2");
    order.verify(gateway).deletePolicyVersion(name, "v4");
    order.verify(gateway).deletePolicyVersion(name, "v5");
    order.verify(gateway).deletePolicy(name);
    verify(gateway, never()).deletePolicyVersion(name, "v3");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aVersionOfUnknownKindIsNeverDeleted(Mode mode) {
    givenOwnedPolicyWithVersions(version("v1", null), version(null, false), version("v2", false));

    remover.remove(ROLE, name, mode);

    verify(gateway, never()).deletePolicyVersion(name, "v1");
    verify(gateway, times(1)).deletePolicyVersion(any(), any());
    verify(gateway).deletePolicyVersion(name, "v2");
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aPolicyThatWasNeverAttachedIsStillCleanedUp(Mode mode) {
    doThrow(tea("EntityNotExist.Role.Policy", 404))
        .when(gateway)
        .detachPolicyFromRole(any(), any());

    remover.remove(ROLE, name, mode);

    verify(gateway).deletePolicy(name);
  }

  @Test
  void strictPropagatesAMissingPolicyOrRoleAtDetachAndStopsThere() {
    for (String code : List.of("EntityNotExist.Policy", "EntityNotExist.Role", "NoPermission")) {
      RamGateway g = mock(RamGateway.class);
      TeaException failure = tea(code, 404);
      doThrow(failure).when(g).detachPolicyFromRole(any(), any());
      PolicyRemover strict = new PolicyRemover(g, new OwnershipReader(g));

      assertSame(
          failure,
          assertThrows(TeaException.class, () -> strict.remove(ROLE, name, Mode.STRICT)));
      verify(g, never()).listEntitiesForPolicy(any());
      verify(g, never()).deletePolicy(any());
    }
  }

  @Test
  void lenientSkipsAMissingPolicyAtDetachAndStopsThere() {
    doThrow(tea("EntityNotExist.Policy", 404))
        .when(gateway)
        .detachPolicyFromRole(any(), any());

    assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));

    verifyNothingReadOrDestroyedAfterDetach();
  }

  @Test
  void lenientContinuesWhenTheRoleIsGoneAndStillRemovesItsOwnPolicy() {
    doThrow(tea("EntityNotExist.Role", 404))
        .when(gateway)
        .detachPolicyFromRole(any(), any());

    remover.remove(ROLE, name, Mode.LENIENT);

    verify(gateway).deletePolicy(name);
  }

  @Test
  void lenientStillPropagatesOtherDetachFailures() {
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).detachPolicyFromRole(any(), any());

    assertSame(
        denied, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.LENIENT)));
    verifyNothingReadOrDestroyedAfterDetach();
  }

  @Test
  void strictThrowsConflictWhenAnotherEntityUsesThePolicyAfterDetachingOnlyFromTheRole() {
    int[][] sharing = {{1, 0, 0}, {0, 1, 0}, {0, 0, 1}};
    for (int[] counts : sharing) {
      RamGateway g = mock(RamGateway.class);
      when(g.listEntitiesForPolicy(any())).thenReturn(entities(counts[0], counts[1], counts[2]));
      PolicyRemover strict = new PolicyRemover(g, new OwnershipReader(g));

      assertThrows(ResourceConflictException.class, () -> strict.remove(ROLE, name, Mode.STRICT));

      verify(g).detachPolicyFromRole(ROLE, name);
      verify(g, never()).listTagResources(any());
      verify(g, never()).listPolicyVersions(any());
      verify(g, never()).deletePolicyVersion(any(), any());
      verify(g, never()).deletePolicy(any());
    }
  }

  @Test
  void lenientLeavesASharedPolicyWithoutFailing() {
    when(gateway.listEntitiesForPolicy(any())).thenReturn(entities(1, 1, 1));

    assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));

    verify(gateway).detachPolicyFromRole(ROLE, name);
    verify(gateway, never()).listTagResources(any());
    verifyNothingDestroyed();
  }

  @Test
  void anEntityListWithNoSectionsCountsAsUnused() {
    when(gateway.listEntitiesForPolicy(any())).thenReturn(new ListEntitiesForPolicyResponseBody());

    remover.remove(ROLE, name, Mode.STRICT);

    verify(gateway).deletePolicy(name);
  }

  @Test
  void strictPropagatesAPolicyThatVanishedBeforeTheEntityListLenientStops() {
    TeaException gone = tea("EntityNotExist.Policy", 404);
    when(gateway.listEntitiesForPolicy(any())).thenThrow(gone);

    assertSame(
        gone, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.STRICT)));
    assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));

    verifyNothingDestroyed();
  }

  @Test
  void strictFailsWhenTheEntityListFailsForAnotherReason() {
    TeaException denied = tea("NoPermission", 403);
    when(gateway.listEntitiesForPolicy(any())).thenThrow(denied);

    assertSame(
        denied, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.LENIENT)));
    verifyNothingDestroyed();
  }

  @Test
  void ownershipLostBetweenTheProofAndTheDeleteMakesStrictNotFoundAndNothingIsDestroyed() {
    when(gateway.listTagResources(any())).thenReturn(ownerTags(name, "other-role", POLICY));

    assertThrows(ResourceNotFoundException.class, () -> remover.remove(ROLE, name, Mode.STRICT));

    verify(gateway, never()).listPolicyVersions(any());
    verifyNothingDestroyed();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void unreadableOrMissingTagsMeanNothingIsDestroyed(Mode mode) {
    when(gateway.listTagResources(any())).thenReturn(List.of());

    if (mode == Mode.STRICT) {
      assertThrows(ResourceNotFoundException.class, () -> remover.remove(ROLE, name, mode));
    } else {
      assertDoesNotThrow(() -> remover.remove(ROLE, name, mode));
    }

    verify(gateway, never()).listPolicyVersions(any());
    verifyNothingDestroyed();
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aDeniedTagReadPropagatesAndNothingIsDestroyed(Mode mode) {
    TeaException denied = tea("NoPermission", 403);
    when(gateway.listTagResources(any())).thenThrow(denied);

    assertSame(denied, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, mode)));

    verify(gateway, never()).listPolicyVersions(any());
    verifyNothingDestroyed();
  }

  @Test
  void aVersionAlreadyGoneIsSkippedAndTheLoopContinues() {
    givenOwnedPolicyWithVersions(version("v1", false), version("v2", false), version("v3", true));
    doThrow(tea("EntityNotExist.Policy.Version", 404))
        .when(gateway)
        .deletePolicyVersion(name, "v1");

    remover.remove(ROLE, name, Mode.STRICT);

    verify(gateway).deletePolicyVersion(name, "v2");
    verify(gateway).deletePolicy(name);
  }

  @Test
  void anotherVersionDeleteFailurePropagatesAndTheDeleteIsNeverAttempted() {
    givenOwnedPolicyWithVersions(version("v1", false), version("v2", true));
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).deletePolicyVersion(name, "v1");

    assertSame(
        denied, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.STRICT)));
    verify(gateway, never()).deletePolicy(any());
  }

  @Test
  void aMissingPolicyAtTheVersionListStrictPropagatesLenientCarriesOn() {
    TeaException gone = tea("EntityNotExist.Policy", 404);
    when(gateway.listPolicyVersions(any())).thenThrow(gone);
    doThrow(gone).when(gateway).deletePolicy(any());

    assertSame(
        gone, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.STRICT)));
    assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));
  }

  @Test
  void aVersionConflictRepeatsTheVersionLoopAndRetriesTheDeleteExactlyOnce() {
    givenOwnedPolicyWithVersions(version("v1", false), version("v2", true));
    doThrow(tea("DeleteConflict.Policy.Version", 409))
        .doNothing()
        .when(gateway)
        .deletePolicy(any());

    remover.remove(ROLE, name, Mode.STRICT);

    InOrder order = inOrder(gateway);
    order.verify(gateway).deletePolicyVersion(name, "v1");
    order.verify(gateway).deletePolicy(name);
    order.verify(gateway).listPolicyVersions(name);
    order.verify(gateway).deletePolicyVersion(name, "v1");
    order.verify(gateway).deletePolicy(name);
    verify(gateway, times(2)).deletePolicy(name);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aSecondVersionConflictPropagatesWithoutAThirdAttempt(Mode mode) {
    givenOwnedPolicyWithVersions(version("v1", false), version("v2", true));
    TeaException conflict = tea("DeleteConflict.Policy.Version", 409);
    doThrow(conflict).when(gateway).deletePolicy(any());

    assertSame(conflict, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, mode)));
    verify(gateway, times(2)).deletePolicy(name);
  }

  @Test
  void aPolicyAttachedMeanwhileIsLeftStrictThrowsConflictLenientSucceeds() {
    for (String code :
        List.of(
            "DeleteConflict.Policy.Role",
            "DeleteConflict.Policy.User",
            "DeleteConflict.Policy.Group")) {
      doThrow(tea(code, 409)).when(gateway).deletePolicy(any());

      assertThrows(ResourceConflictException.class, () -> remover.remove(ROLE, name, Mode.STRICT));
      assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));
    }
  }

  @Test
  void aVanishedPolicyAtDeleteStrictPropagatesLenientSucceeds() {
    TeaException gone = tea("EntityNotExist.Policy", 404);
    doThrow(gone).when(gateway).deletePolicy(any());

    assertSame(
        gone, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, Mode.STRICT)));
    assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void anyOtherDeleteFailurePropagatesUnwrapped(Mode mode) {
    TeaException denied = tea("NoPermission", 403);
    doThrow(denied).when(gateway).deletePolicy(any());

    assertSame(denied, assertThrows(TeaException.class, () -> remover.remove(ROLE, name, mode)));
  }

  private static ListEntitiesForPolicyResponseBody namedEntities(
      List<String> roles, int users, int groups) {
    ListEntitiesForPolicyResponseBody body = entities(0, users, groups);
    List<ListEntitiesForPolicyResponseBodyRolesRole> rows = new ArrayList<>();
    for (String role : roles) {
      rows.add(new ListEntitiesForPolicyResponseBodyRolesRole().setRoleName(role));
    }
    body.setRoles(new ListEntitiesForPolicyResponseBodyRoles().setRole(rows));
    return body;
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aStaleListingThatStillShowsOnlyTheRoleItselfDoesNotStopTheRemoval(Mode mode) {
    givenOwnedPolicyWithVersions(version("v1", true), version("v2", false));
    when(gateway.listEntitiesForPolicy(any())).thenReturn(namedEntities(List.of(ROLE), 0, 0));

    remover.remove(ROLE, name, mode);

    InOrder order = inOrder(gateway);
    order.verify(gateway).detachPolicyFromRole(ROLE, name);
    order.verify(gateway).listEntitiesForPolicy(name);
    order.verify(gateway).listTagResources(List.of(name));
    order.verify(gateway).listPolicyVersions(name);
    order.verify(gateway).deletePolicyVersion(name, "v2");
    order.verify(gateway).deletePolicy(name);
  }

  @ParameterizedTest
  @EnumSource(Mode.class)
  void aListingWithEmptyRolesUsersAndGroupsDoesNotStopTheRemoval(Mode mode) {
    givenOwnedPolicyWithVersions(version("v1", true));
    when(gateway.listEntitiesForPolicy(any()))
        .thenReturn(
            new ListEntitiesForPolicyResponseBody()
                .setRoles(new ListEntitiesForPolicyResponseBodyRoles().setRole(new ArrayList<>()))
                .setUsers(new ListEntitiesForPolicyResponseBodyUsers().setUser(new ArrayList<>()))
                .setGroups(
                    new ListEntitiesForPolicyResponseBodyGroups().setGroup(new ArrayList<>())));

    remover.remove(ROLE, name, mode);

    verify(gateway).deletePolicy(name);
  }

  @Test
  void theRoleItselfPlusAnotherEntityStillStopsTheRemoval() {
    List<ListEntitiesForPolicyResponseBody> shared =
        List.of(
            namedEntities(List.of(ROLE, "other-role"), 0, 0),
            namedEntities(List.of(ROLE), 1, 0),
            namedEntities(List.of(ROLE), 0, 1));
    for (ListEntitiesForPolicyResponseBody listing : shared) {
      when(gateway.listEntitiesForPolicy(any())).thenReturn(listing);

      assertThrows(ResourceConflictException.class, () -> remover.remove(ROLE, name, Mode.STRICT));
      assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));
    }

    verifyNothingDestroyed();
  }

  @Test
  void aRoleEntryWithoutANameOrWithADifferentCaseCountsAsAnotherEntity() {
    for (String other : Arrays.asList(null, ROLE.toUpperCase())) {
      when(gateway.listEntitiesForPolicy(any()))
          .thenReturn(namedEntities(Arrays.asList(other), 0, 0));

      assertThrows(ResourceConflictException.class, () -> remover.remove(ROLE, name, Mode.STRICT));
    }

    verifyNothingDestroyed();
  }

  @Test
  void aPolicyStillAttachedToTheRoleAfterAStaleListingIsLeftByTheInUseConflict() {
    when(gateway.listEntitiesForPolicy(any())).thenReturn(namedEntities(List.of(ROLE), 0, 0));
    for (String code :
        List.of(
            "DeleteConflict.Policy.Role",
            "DeleteConflict.Policy.User",
            "DeleteConflict.Policy.Group")) {
      doThrow(tea(code, 409)).when(gateway).deletePolicy(any());

      assertThrows(ResourceConflictException.class, () -> remover.remove(ROLE, name, Mode.STRICT));
      assertDoesNotThrow(() -> remover.remove(ROLE, name, Mode.LENIENT));
    }
  }
}
