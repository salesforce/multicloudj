package com.salesforce.multicloudj.iam.ali;

import com.aliyun.ram20150501.models.GetPolicyResponseBody;
import com.aliyun.ram20150501.models.GetPolicyResponseBody.GetPolicyResponseBodyPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicy;
import com.aliyun.ram20150501.models.ListPoliciesResponseBody.ListPoliciesResponseBodyPoliciesPolicyTagsTag;
import com.aliyun.ram20150501.models.ListTagResourcesResponseBody.ListTagResourcesResponseBodyTagResources;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.iam.ali.InlinePolicyNaming.PolicyTag;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * The only class that decides whether an emulated policy belongs to this provider. Ownership comes
 * from the exact marker tags and the derived name; a name prefix or the description never
 * establishes it. Tag filters in RAM are case-insensitive, so every decision re-checks the
 * returned tags exactly.
 */
class OwnershipReader {

  enum State {
    MISSING,
    NOT_OWNED,
    OWNED
  }

  /** The outcome of resolving one policy; the document is set only when the state is OWNED. */
  record Resolved(State state, String document) {
    static final Resolved MISSING = new Resolved(State.MISSING, null);
    static final Resolved NOT_OWNED = new Resolved(State.NOT_OWNED, null);

    static Resolved owned(String document) {
      return new Resolved(State.OWNED, document);
    }
  }

  /** An owned policy of a role: its native name and the caller policy name from its tag. */
  record OwnedPolicy(String nativeName, String policyName) {}

  private static final String CUSTOM = "Custom";
  private static final String POLICY_NOT_FOUND = "EntityNotExist.Policy";

  private final RamGateway gateway;

  OwnershipReader(RamGateway gateway) {
    this.gateway = gateway;
  }

  /**
   * Resolves the policy that emulates (roleName, policyName). A policy that does not exist is
   * MISSING; one that exists but cannot be proven ours is NOT_OWNED. Any other failure, including a
   * denied tag read, propagates so the caller makes no change.
   */
  Resolved resolve(String roleName, String policyName) {
    String nativeName = InlinePolicyNaming.nativeName(roleName, policyName);
    GetPolicyResponseBody body;
    try {
      body = gateway.getPolicy(nativeName);
    } catch (RuntimeException e) {
      if (RamErrorCodes.is(e, POLICY_NOT_FOUND)) {
        return Resolved.MISSING;
      }
      throw e;
    }
    GetPolicyResponseBodyPolicy policy = body.getPolicy();
    boolean isCustom = CUSTOM.equals(policy.getPolicyType());
    if (!isCustom || !nativeName.equalsIgnoreCase(policy.getPolicyName())) {
      return Resolved.NOT_OWNED;
    }
    if (!isOwned(readTags(nativeName), roleName, policyName)) {
      return Resolved.NOT_OWNED;
    }
    String document = body.getDefaultPolicyVersion().getPolicyDocument();
    if (document == null) {
      throw new UnknownException("RAM returned a policy without a document");
    }
    return Resolved.owned(document);
  }

  /** The tags of one policy, with duplicates preserved; rows of other resources are ignored. */
  List<PolicyTag> readTags(String nativeName) {
    List<PolicyTag> tags = new ArrayList<>();
    for (ListTagResourcesResponseBodyTagResources row :
        gateway.listTagResources(List.of(nativeName))) {
      if (row != null && nativeName.equalsIgnoreCase(row.getResourceName())) {
        tags.add(new PolicyTag(row.getTagKey(), row.getTagValue()));
      }
    }
    return tags;
  }

  /**
   * Whether the tags prove ownership of (roleName, policyName): each marker key appears exactly
   * once with its exact value and no case variant of a marker key is present. Other tags are
   * allowed.
   */
  boolean isOwned(List<PolicyTag> tags, String roleName, String policyName) {
    return uniqueValue(tags, InlinePolicyNaming.MANAGED_TAG_KEY)
            .filter(InlinePolicyNaming.MANAGED_TAG_VALUE::equals)
            .isPresent()
        && uniqueValue(tags, InlinePolicyNaming.ROLE_TAG_KEY).filter(roleName::equals).isPresent()
        && uniqueValue(tags, InlinePolicyNaming.POLICY_TAG_KEY)
            .filter(policyName::equals)
            .isPresent();
  }

  /**
   * The caller policy name of a policy owned by the role, read from its tags, or empty. The name
   * must be a supported policy name and the derived native name must equal the stored one ignoring
   * case.
   */
  Optional<String> ownedPolicyName(String nativeName, List<PolicyTag> tags, String roleName) {
    if (uniqueValue(tags, InlinePolicyNaming.MANAGED_TAG_KEY)
            .filter(InlinePolicyNaming.MANAGED_TAG_VALUE::equals)
            .isEmpty()
        || uniqueValue(tags, InlinePolicyNaming.ROLE_TAG_KEY).filter(roleName::equals).isEmpty()) {
      return Optional.empty();
    }
    return uniqueValue(tags, InlinePolicyNaming.POLICY_TAG_KEY)
        .filter(InputValidator::isValidPolicyName)
        .filter(p -> InlinePolicyNaming.nativeName(roleName, p).equalsIgnoreCase(nativeName));
  }

  /**
   * The owned policies of the role, from the tags carried by the list rows. The server-side filter
   * is only a prefilter: each row is re-checked exactly, and rows with null tags, another prefix,
   * another role or a tag and name mismatch are dropped.
   */
  List<OwnedPolicy> enumerateOwned(String roleName) {
    String prefix = InlinePolicyNaming.prefix(roleName);
    List<PolicyTag> filter =
        List.of(
            new PolicyTag(InlinePolicyNaming.MANAGED_TAG_KEY, InlinePolicyNaming.MANAGED_TAG_VALUE),
            new PolicyTag(InlinePolicyNaming.ROLE_TAG_KEY, roleName));
    List<OwnedPolicy> owned = new ArrayList<>();
    for (ListPoliciesResponseBodyPoliciesPolicy row : gateway.listPolicies(filter)) {
      String name = row == null ? null : row.getPolicyName();
      if (name == null
          || !CUSTOM.equals(row.getPolicyType())
          || !name.regionMatches(true, 0, prefix, 0, prefix.length())) {
        continue;
      }
      ownedPolicyName(name, tagsOf(row), roleName)
          .ifPresent(policyName -> owned.add(new OwnedPolicy(name, policyName)));
    }
    return owned;
  }

  private static List<PolicyTag> tagsOf(ListPoliciesResponseBodyPoliciesPolicy row) {
    List<PolicyTag> tags = new ArrayList<>();
    if (row.getTags() == null || row.getTags().getTag() == null) {
      return tags;
    }
    for (ListPoliciesResponseBodyPoliciesPolicyTagsTag tag : row.getTags().getTag()) {
      if (tag != null) {
        tags.add(new PolicyTag(tag.getTagKey(), tag.getTagValue()));
      }
    }
    return tags;
  }

  /**
   * The value of the key when exactly one row carries it with that exact spelling and no row
   * carries a case variant of it; empty otherwise, so duplicates and variants never prove anything.
   */
  private static Optional<String> uniqueValue(List<PolicyTag> tags, String key) {
    String value = null;
    int exact = 0;
    if (tags == null) {
      return Optional.empty();
    }
    for (PolicyTag tag : tags) {
      if (key.equals(tag.key())) {
        exact++;
        value = tag.value();
      } else if (key.equalsIgnoreCase(tag.key())) {
        return Optional.empty();
      }
    }
    return exact == 1 ? Optional.ofNullable(value) : Optional.empty();
  }
}
