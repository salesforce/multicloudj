package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListPolicyVersionsResponseBody.ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import java.util.List;

/**
 * The shared sequence that takes an owned emulated policy away from a role and deletes it. The
 * caller has already proved ownership from the tags; the tags are read again immediately before the
 * first destructive step, and a policy still used by any other role, user or group is never
 * deleted. {@code CascadingDelete} is never requested.
 *
 * <p>STRICT reports missing pieces and sharing as errors. LENIENT skips pieces that are already
 * gone and leaves a shared policy without failing.
 *
 * <p>The detach removes only the link between the role and the policy, which is what the caller
 * asked for. Ownership protects the destructive deletes, so it is re-verified only immediately
 * before them. After the detach the role's own entry in the list of entities that use the policy
 * is ignored, because a stale listing may still show it; any other role, a role entry without a
 * name, a user or a group counts as another user of the policy. If the role is in fact still
 * attached, the delete fails with an in-use conflict and the policy is left in place.
 */
class PolicyRemover {

  enum Mode {
    STRICT,
    LENIENT
  }

  private static final String NO_ROLE_POLICY = "EntityNotExist.Role.Policy";
  private static final String NO_POLICY = "EntityNotExist.Policy";
  private static final String NO_ROLE = "EntityNotExist.Role";
  private static final String NO_VERSION = "EntityNotExist.Policy.Version";
  private static final String VERSION_CONFLICT = "DeleteConflict.Policy.Version";
  // The in-use delete conflicts for a role, a user and a group are all listed with these spellings
  // in the RAM error-code table, whose HTTP status for the user and group codes reads 0, so they
  // are matched by code string only. The user and group codes have not been observed from the
  // service itself. If the service names them differently, STRICT still fails (the DeleteConflict
  // prefix maps to ResourceConflictException) and LENIENT propagates the native failure instead of
  // leaving the policy silently. The default-version conflict is deliberately not matched, because
  // this sequence never deletes the default version.
  private static final List<String> IN_USE_CONFLICTS =
      List.of(
          "DeleteConflict.Policy.Role",
          "DeleteConflict.Policy.User",
          "DeleteConflict.Policy.Group");

  private final RamGateway gateway;
  private final OwnershipReader ownership;

  PolicyRemover(RamGateway gateway, OwnershipReader ownership) {
    this.gateway = gateway;
    this.ownership = ownership;
  }

  /**
   * Detaches the policy from the role, then deletes it once nothing else uses it and ownership
   * still holds.
   *
   * <p>The caller must already have proved ownership of the policy for the role (through {@link
   * OwnershipReader#resolve} or an equivalent classification), because the detach happens before
   * this routine reads any tags. The tags are read again only immediately before the versions or
   * the policy are deleted; a policy that no longer proves ownership is left in place. In STRICT
   * mode a policy shared with another entity has already been detached from the role when {@link
   * ResourceConflictException} is thrown, and it is left in place for its other users. The role is
   * compared by exact name, so {@code roleName} must be the canonical name returned by the service.
   */
  void remove(String roleName, String nativeName, Mode mode) {
    if (!detach(roleName, nativeName, mode)) {
      return;
    }
    if (isSharedOrGone(roleName, nativeName, mode)) {
      return;
    }
    List<PolicyTag> tags = ownership.readTags(nativeName);
    if (ownership.ownedPolicyName(nativeName, tags, roleName).isEmpty()) {
      if (mode == Mode.STRICT) {
        throw new ResourceNotFoundException("inline policy not found");
      }
      return;
    }
    deleteNonDefaultVersions(nativeName, mode);
    deletePolicy(nativeName, mode);
  }

  /** Returns false when the sequence must stop because the policy is already gone. */
  private boolean detach(String roleName, String nativeName, Mode mode) {
    try {
      gateway.detachPolicyFromRole(roleName, nativeName);
    } catch (RuntimeException e) {
      if (RamErrorCodes.is(e, NO_ROLE_POLICY)) {
        return true;
      }
      if (mode == Mode.LENIENT && RamErrorCodes.is(e, NO_POLICY)) {
        return false;
      }
      if (mode == Mode.LENIENT && RamErrorCodes.is(e, NO_ROLE)) {
        return true;
      }
      throw e;
    }
    return true;
  }

  /** Whether the sequence stops here: another entity uses the policy, or (lenient) it is gone. */
  private boolean isSharedOrGone(String roleName, String nativeName, Mode mode) {
    ListEntitiesForPolicyResponseBody entities;
    try {
      entities = gateway.listEntitiesForPolicy(nativeName);
    } catch (RuntimeException e) {
      if (mode == Mode.LENIENT && RamErrorCodes.is(e, NO_POLICY)) {
        return true;
      }
      throw e;
    }
    if (!isUsedByOthers(entities, roleName)) {
      return false;
    }
    if (mode == Mode.STRICT) {
      throw new ResourceConflictException("policy is attached to another identity");
    }
    return true;
  }

  /** Any user or group, or any role other than the one being removed (a nameless one counts). */
  private static boolean isUsedByOthers(
      ListEntitiesForPolicyResponseBody entities, String roleName) {
    boolean otherRole =
        entities.getRoles() != null
            && entities.getRoles().getRole() != null
            && entities.getRoles().getRole().stream()
                .anyMatch(role -> role == null || !roleName.equals(role.getRoleName()));
    return otherRole
        || hasAny(entities.getUsers() == null ? null : entities.getUsers().getUser())
        || hasAny(entities.getGroups() == null ? null : entities.getGroups().getGroup());
  }

  private static boolean hasAny(List<?> entities) {
    return entities != null && !entities.isEmpty();
  }

  /** Deletes only versions explicitly marked as non-default; a version of unknown kind is kept. */
  private void deleteNonDefaultVersions(String nativeName, Mode mode) {
    List<ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion> versions;
    try {
      versions = gateway.listPolicyVersions(nativeName);
    } catch (RuntimeException e) {
      if (mode == Mode.LENIENT && RamErrorCodes.is(e, NO_POLICY)) {
        return;
      }
      throw e;
    }
    for (ListPolicyVersionsResponseBodyPolicyVersionsPolicyVersion version : versions) {
      if (!Boolean.FALSE.equals(version.getIsDefaultVersion()) || version.getVersionId() == null) {
        continue;
      }
      try {
        gateway.deletePolicyVersion(nativeName, version.getVersionId());
      } catch (RuntimeException e) {
        if (!RamErrorCodes.is(e, NO_VERSION)) {
          throw e;
        }
      }
    }
  }

  /** Deletes the policy; a version conflict repeats the version loop and retries exactly once. */
  private void deletePolicy(String nativeName, Mode mode) {
    try {
      gateway.deletePolicy(nativeName);
    } catch (RuntimeException e) {
      if (!RamErrorCodes.is(e, VERSION_CONFLICT)) {
        handleDeleteFailure(e, mode);
        return;
      }
      deleteNonDefaultVersions(nativeName, mode);
      try {
        gateway.deletePolicy(nativeName);
      } catch (RuntimeException retryFailure) {
        handleDeleteFailure(retryFailure, mode);
      }
    }
  }

  /** Returns normally only for the failures that mean the policy is gone or still in use. */
  private static void handleDeleteFailure(RuntimeException failure, Mode mode) {
    boolean inUse = IN_USE_CONFLICTS.stream().anyMatch(code -> RamErrorCodes.is(failure, code));
    if (inUse) {
      if (mode == Mode.STRICT) {
        throw new ResourceConflictException("policy is attached to another identity");
      }
      return;
    }
    if (mode == Mode.LENIENT && RamErrorCodes.is(failure, NO_POLICY)) {
      return;
    }
    throw failure;
  }
}
