package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.models.GetRoleResponseBody.GetRoleResponseBodyRole;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody;
import com.aliyun.ram20150501.models.ListEntitiesForPolicyResponseBody.ListEntitiesForPolicyResponseBodyRolesRole;
import com.aliyun.ram20150501.models.ListPoliciesForRoleResponseBody.ListPoliciesForRoleResponseBodyPoliciesPolicy;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.OwnedPolicy;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.Resolved;
import com.salesforce.multicloudj.iam.ali.OwnershipReader.State;
import com.salesforce.multicloudj.iam.ali.PolicyRemover.Mode;
import com.salesforce.multicloudj.iam.model.AttachInlinePolicyRequest;
import com.salesforce.multicloudj.iam.model.GetAttachedPoliciesRequest;
import com.salesforce.multicloudj.iam.model.GetInlinePolicyDetailsRequest;
import com.salesforce.multicloudj.iam.model.RemovePolicyRequest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.commons.lang3.StringUtils;

/**
 * Emulates inline policies of a role with owned RAM Custom policies. A policy is created, changed
 * or deleted only when this provider can prove from the exact tags that it owns it; every doubt
 * resolves to a conflict or a failure with nothing changed.
 */
class InlinePolicyService {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String POLICY_EXISTS = "EntityAlreadyExists.Policy";
  private static final String ALREADY_ATTACHED = "EntityAlreadyExists.Role.Policy";
  private static final String NAME_IN_USE =
      "policy name is in use and is not managed by this client";
  private static final String NOT_FOUND = "inline policy not found";
  private static final String FOREIGN_ATTACHMENTS =
      "role has attached policies that are not managed by this client";
  private static final String SHARED = "policy is attached to another identity";

  private final RamGateway gateway;
  private final OwnershipReader ownership;
  private final PolicyRemover remover;

  InlinePolicyService(RamGateway gateway, OwnershipReader ownership) {
    this(gateway, ownership, new PolicyRemover(gateway, ownership));
  }

  InlinePolicyService(RamGateway gateway, OwnershipReader ownership, PolicyRemover remover) {
    this.gateway = gateway;
    this.ownership = ownership;
    this.remover = remover;
  }

  /**
   * Attaches the document to the role as an owned policy named after the caller's policy name.
   * Validation, translation and the size check happen before any RAM call, and the role is
   * canonicalized through {@code GetRole} before its name is used anywhere else.
   */
  void attach(AttachInlinePolicyRequest request) {
    String requestedRole = InputValidator.validateRoleName(request.getIdentityName());
    String policyName =
        InputValidator.validatePolicyName(request.getPolicyDocument().getName());
    String document = AliIamPolicyTranslator.translate(request.getPolicyDocument());
    InputValidator.validateDocumentSize(document);

    String role = canonicalRole(requestedRole);
    String nativeName = InlinePolicyNaming.nativeName(role, policyName);
    Resolved resolved = ownership.resolve(role, policyName);
    if (resolved.state() == State.NOT_OWNED) {
      throw new ResourceConflictException(NAME_IN_USE);
    }
    if (resolved.state() == State.OWNED) {
      overwrite(role, policyName, nativeName, document, resolved.document());
    } else {
      createThenAttach(role, policyName, nativeName, document);
    }
  }

  /**
   * The stored default-version document of an owned policy that is attached to the role, verbatim.
   * A missing policy, a policy that is not ours and an owned policy that is not attached to the
   * role all give the same not-found result, so the existence of a foreign policy is not revealed.
   */
  String getDetails(GetInlinePolicyDetailsRequest request) {
    String requestedRole =
        InputValidator.selectRoleName(request.getRoleName(), request.getIdentityName());
    String policyName = InputValidator.validatePolicyName(request.getPolicyName());

    String role = canonicalRole(requestedRole);
    Resolved resolved = ownership.resolve(role, policyName);
    if (resolved.state() != State.OWNED) {
      throw new ResourceNotFoundException(NOT_FOUND);
    }
    String nativeName = lower(InlinePolicyNaming.nativeName(role, policyName));
    if (!attachedCustomNames(role).contains(nativeName)) {
      throw new ResourceNotFoundException(NOT_FOUND);
    }
    return resolved.document();
  }

  /**
   * Removes an owned policy from the role and deletes it, strictly: a policy that is missing, not
   * ours or already gone gives the same not-found result without any mutating call, and a policy
   * still used by another entity is detached from the role but left in place.
   */
  void remove(RemovePolicyRequest request) {
    String requestedRole = InputValidator.validateRoleName(request.getIdentityName());
    String policyName = InputValidator.validatePolicyName(request.getPolicyName());

    String role = canonicalRole(requestedRole);
    if (ownership.resolve(role, policyName).state() != State.OWNED) {
      throw new ResourceNotFoundException(NOT_FOUND);
    }
    remover.remove(role, InlinePolicyNaming.nativeName(role, policyName), Mode.STRICT);
  }

  /**
   * The caller names of the owned policies currently attached to the role, distinct and sorted.
   * Policies attached to the role that this provider does not own are never listed.
   */
  List<String> listAttached(GetAttachedPoliciesRequest request) {
    String requestedRole =
        InputValidator.selectRoleName(request.getRoleName(), request.getIdentityName());

    String role = canonicalRole(requestedRole);
    Set<String> attached = attachedCustomNames(role);
    return ownership.enumerateOwned(role).stream()
        .filter(owned -> attached.contains(lower(owned.nativeName())))
        .map(OwnedPolicy::policyName)
        .distinct()
        .sorted()
        .toList();
  }

  /**
   * Removes every emulated policy of the role in preparation for deleting the role, and returns the
   * canonical role name. Every attached policy is classified first, from the exact tags: if any
   * attached policy is not owned (a system policy, a Custom policy without our prefix, or one with
   * our prefix whose tags do not prove ownership for this role), nothing is detached or removed and
   * the call fails, so a role that cannot be deleted keeps its inline policies. The owned policies
   * of the role that are not attached, such as one left behind by an earlier failure, are then
   * found by tag and included. Both sets are removed in lenient mode, once each, in name order; an
   * owned policy still used by another role is left in place.
   */
  String deleteOwnedPolicies(String requestedRole) {
    String role = canonicalRole(InputValidator.validateRoleName(requestedRole));
    String prefix = InlinePolicyNaming.prefix(role);

    List<String> attachedOwned = new ArrayList<>();
    List<ListPoliciesForRoleResponseBodyPoliciesPolicy> attached =
        sortedByName(gateway.listPoliciesForRole(role));
    for (ListPoliciesForRoleResponseBodyPoliciesPolicy row : attached) {
      String name = row == null ? null : row.getPolicyName();
      boolean candidate =
          name != null
              && "Custom".equals(row.getPolicyType())
              && name.regionMatches(true, 0, prefix, 0, prefix.length());
      if (!candidate || ownership.ownedPolicyName(name, ownership.readTags(name), role).isEmpty()) {
        throw new ResourceConflictException(FOREIGN_ATTACHMENTS);
      }
      attachedOwned.add(name);
    }

    Map<String, String> toRemove = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    attachedOwned.forEach(name -> toRemove.putIfAbsent(name, name));
    for (OwnedPolicy found : ownership.enumerateOwned(role)) {
      toRemove.putIfAbsent(found.nativeName(), found.nativeName());
    }
    for (String name : toRemove.values()) {
      remover.remove(role, name, Mode.LENIENT);
    }
    return role;
  }

  private static List<ListPoliciesForRoleResponseBodyPoliciesPolicy> sortedByName(
      List<ListPoliciesForRoleResponseBodyPoliciesPolicy> rows) {
    List<ListPoliciesForRoleResponseBodyPoliciesPolicy> sorted = new ArrayList<>(rows);
    sorted.sort(
        Comparator.comparing(
            row -> row == null || row.getPolicyName() == null ? "" : row.getPolicyName()));
    return sorted;
  }

  /** Lower-cased names of the Custom policies attached to the role; the call has no paging. */
  private Set<String> attachedCustomNames(String role) {
    Set<String> names = new HashSet<>();
    for (ListPoliciesForRoleResponseBodyPoliciesPolicy row : gateway.listPoliciesForRole(role)) {
      if (row != null && "Custom".equals(row.getPolicyType()) && row.getPolicyName() != null) {
        names.add(lower(row.getPolicyName()));
      }
    }
    return names;
  }

  private static String lower(String name) {
    return name.toLowerCase(Locale.ROOT);
  }

  /** The role name as the service stores it, so case variants cannot create unseen policies. */
  private String canonicalRole(String requestedRole) {
    GetRoleResponseBodyRole role = gateway.getRole(requestedRole);
    if (StringUtils.isBlank(role.getRoleName())) {
      throw new UnknownException("RAM returned a role without a name");
    }
    return role.getRoleName();
  }

  private void createThenAttach(
      String role, String policyName, String nativeName, String document) {
    try {
      gateway.createPolicy(
          nativeName,
          document,
          InlinePolicyNaming.tagsFor(role, policyName),
          InlinePolicyNaming.description(role, policyName));
    } catch (RuntimeException e) {
      if (!RamErrorCodes.is(e, POLICY_EXISTS)) {
        throw e;
      }
      resolveRace(role, policyName, nativeName, document, e);
      return;
    }
    try {
      gateway.attachPolicyToRole(role, nativeName);
    } catch (RuntimeException e) {
      if (RamErrorCodes.is(e, ALREADY_ATTACHED)) {
        return;
      }
      rollbackCreated(nativeName, e);
      throw e;
    }
  }

  /**
   * Someone created the name between the lookup and the create. The ownership check is repeated,
   * once more if it fails (the tags of a fresh policy may not be readable yet), and never looped.
   */
  private void resolveRace(
      String role,
      String policyName,
      String nativeName,
      String document,
      RuntimeException original) {
    Resolved again = ownership.resolve(role, policyName);
    if (again.state() == State.NOT_OWNED) {
      again = ownership.resolve(role, policyName);
    }
    if (again.state() == State.NOT_OWNED) {
      throw new ResourceConflictException(NAME_IN_USE);
    }
    if (again.state() == State.MISSING) {
      throw original;
    }
    overwrite(role, policyName, nativeName, document, again.document());
  }

  /** Deletes the policy this call just created; a failure of the cleanup never hides the cause. */
  private void rollbackCreated(String nativeName, RuntimeException original) {
    try {
      gateway.deletePolicy(nativeName);
    } catch (RuntimeException suppressed) {
      if (suppressed != original) {
        original.addSuppressed(suppressed);
      }
    }
  }

  /**
   * Gives an owned policy the new document as a new default version, but only when the document
   * differs and no entity other than the role uses the policy, then makes sure it is attached.
   * Ownership is proved again from the tags immediately before the version is created, so a policy
   * whose tags changed since the first lookup is never rewritten.
   */
  private void overwrite(
      String role, String policyName, String nativeName, String document, String storedDocument) {
    if (!sameDocument(storedDocument, document)) {
      if (isUsedByOthers(gateway.listEntitiesForPolicy(nativeName), role)) {
        throw new ResourceConflictException(SHARED);
      }
      if (!ownership.isOwned(ownership.readTags(nativeName), role, policyName)) {
        throw new ResourceConflictException(NAME_IN_USE);
      }
      gateway.createPolicyVersion(nativeName, document);
    }
    try {
      gateway.attachPolicyToRole(role, nativeName);
    } catch (RuntimeException e) {
      if (!RamErrorCodes.is(e, ALREADY_ATTACHED)) {
        throw e;
      }
    }
  }

  private static boolean isUsedByOthers(ListEntitiesForPolicyResponseBody entities, String role) {
    boolean otherUsers =
        entities.getUsers() != null
            && entities.getUsers().getUser() != null
            && !entities.getUsers().getUser().isEmpty();
    boolean otherGroups =
        entities.getGroups() != null
            && entities.getGroups().getGroup() != null
            && !entities.getGroups().getGroup().isEmpty();
    if (otherUsers || otherGroups) {
      return true;
    }
    if (entities.getRoles() == null || entities.getRoles().getRole() == null) {
      return false;
    }
    for (ListEntitiesForPolicyResponseBodyRolesRole other : entities.getRoles().getRole()) {
      if (other == null || !role.equals(other.getRoleName())) {
        return true;
      }
    }
    return false;
  }

  /** Structural JSON equality, so formatting and key order do not trigger a new version. */
  private static boolean sameDocument(String stored, String candidate) {
    try {
      return stored != null && MAPPER.readTree(stored).equals(MAPPER.readTree(candidate));
    } catch (JsonProcessingException e) {
      return false;
    }
  }
}
