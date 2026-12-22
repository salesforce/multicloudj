package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import java.util.List;

/** Reads the entities returned by RAM for a policy. */
final class PolicyEntities {

  private PolicyEntities() {}

  /**
   * Whether any user or group, or any role other than the given one, uses the policy. A role entry
   * without a name counts as another role. RAM may omit a section or return it with an empty list.
   */
  static boolean usedByOthers(ListEntitiesForPolicyResponseBody entities, String role) {
    boolean otherRole =
        entities.getRoles() != null
            && entities.getRoles().getRole() != null
            && entities.getRoles().getRole().stream()
                .anyMatch(other -> other == null || !role.equals(other.getRoleName()));
    return otherRole
        || hasAny(entities.getUsers() == null ? null : entities.getUsers().getUser())
        || hasAny(entities.getGroups() == null ? null : entities.getGroups().getGroup());
  }

  private static boolean hasAny(List<?> entities) {
    return entities != null && !entities.isEmpty();
  }
}
