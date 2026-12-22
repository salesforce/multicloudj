package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroups;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyGroupsGroup;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRoles;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRolesRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsers;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyUsersUser;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class PolicyEntitiesTest {

  private static final String ROLE = "app-role";

  private static ListEntitiesForPolicyResponseBodyRolesRole role(String name) {
    return new ListEntitiesForPolicyResponseBodyRolesRole().setRoleName(name);
  }

  private static ListEntitiesForPolicyResponseBody withRoles(
      ListEntitiesForPolicyResponseBodyRolesRole... roles) {
    return new ListEntitiesForPolicyResponseBody()
        .setRoles(
            new ListEntitiesForPolicyResponseBodyRoles()
                .setRole(new ArrayList<>(Arrays.asList(roles))));
  }

  private static ListEntitiesForPolicyResponseBody withUsers(
      List<ListEntitiesForPolicyResponseBodyUsersUser> users) {
    return new ListEntitiesForPolicyResponseBody()
        .setUsers(new ListEntitiesForPolicyResponseBodyUsers().setUser(users));
  }

  private static ListEntitiesForPolicyResponseBody withGroups(
      List<ListEntitiesForPolicyResponseBodyGroupsGroup> groups) {
    return new ListEntitiesForPolicyResponseBody()
        .setGroups(new ListEntitiesForPolicyResponseBodyGroups().setGroup(groups));
  }

  @Test
  void anAbsentRolesSectionIsNotUse() {
    assertFalse(PolicyEntities.usedByOthers(new ListEntitiesForPolicyResponseBody(), ROLE));
  }

  @Test
  void aRolesSectionWithoutAListIsNotUse() {
    ListEntitiesForPolicyResponseBody body =
        new ListEntitiesForPolicyResponseBody()
            .setRoles(new ListEntitiesForPolicyResponseBodyRoles());

    assertFalse(PolicyEntities.usedByOthers(body, ROLE));
  }

  @Test
  void anEmptyRoleListIsNotUse() {
    assertFalse(PolicyEntities.usedByOthers(withRoles(), ROLE));
  }

  @Test
  void onlyTheGivenRoleIsNotUse() {
    assertFalse(PolicyEntities.usedByOthers(withRoles(role(ROLE)), ROLE));
  }

  @Test
  void anotherRoleIsUseEvenBesideTheGivenRole() {
    assertTrue(PolicyEntities.usedByOthers(withRoles(role("other-role")), ROLE));
    assertTrue(PolicyEntities.usedByOthers(withRoles(role(ROLE), role("other-role")), ROLE));
  }

  @Test
  void aNullOrNamelessRoleEntryIsUse() {
    ListEntitiesForPolicyResponseBodyRolesRole nullRole = null;
    assertTrue(PolicyEntities.usedByOthers(withRoles(nullRole), ROLE));
    assertTrue(PolicyEntities.usedByOthers(withRoles(role(null)), ROLE));
  }

  @Test
  void absentOrEmptyUserAndGroupSectionsAreNotUse() {
    assertFalse(PolicyEntities.usedByOthers(new ListEntitiesForPolicyResponseBody(), ROLE));
    assertFalse(
        PolicyEntities.usedByOthers(
            new ListEntitiesForPolicyResponseBody()
                .setUsers(new ListEntitiesForPolicyResponseBodyUsers())
                .setGroups(new ListEntitiesForPolicyResponseBodyGroups()),
            ROLE));
    assertFalse(PolicyEntities.usedByOthers(withUsers(List.of()), ROLE));
    assertFalse(PolicyEntities.usedByOthers(withGroups(List.of()), ROLE));
  }

  @Test
  void aSingleUserOrGroupIsUse() {
    assertTrue(
        PolicyEntities.usedByOthers(
            withUsers(List.of(new ListEntitiesForPolicyResponseBodyUsersUser())), ROLE));
    assertTrue(
        PolicyEntities.usedByOthers(
            withGroups(List.of(new ListEntitiesForPolicyResponseBodyGroupsGroup())), ROLE));
  }
}
