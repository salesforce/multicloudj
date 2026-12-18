package com.salesforce.multicloudj.iam.ali;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * Derives the native RAM policy name, ownership tags and description that emulate one inline policy
 * of a role. The role name is the canonical name returned by the service and the policy name is
 * expected to be validated by the caller.
 */
final class InlinePolicyNaming {

  /** A RAM tag written on an emulated policy. */
  record PolicyTag(String key, String value) {}

  static final String MANAGED_TAG_KEY = "multicloudj-managed";
  static final String ROLE_TAG_KEY = "multicloudj-role";
  static final String POLICY_TAG_KEY = "multicloudj-policy";
  static final String MANAGED_TAG_VALUE = "inline-policy";

  private static final String NAME_PREFIX = "mcj-";
  private static final int HASH_HEX_LENGTH = 12;

  private InlinePolicyNaming() {}

  /** The first 12 lowercase hex characters of the SHA-256 of the role name as given. */
  static String hash(String roleName) {
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256").digest(roleName.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest).substring(0, HASH_HEX_LENGTH);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  /** The name prefix shared by every emulated policy of the role. */
  static String prefix(String roleName) {
    return NAME_PREFIX + hash(roleName) + "-";
  }

  /** The native policy name for the role and caller policy name. */
  static String nativeName(String roleName, String policyName) {
    return prefix(roleName) + policyName;
  }

  /** The three ownership tags, in the order they are written. */
  static List<PolicyTag> tagsFor(String roleName, String policyName) {
    return List.of(
        new PolicyTag(MANAGED_TAG_KEY, MANAGED_TAG_VALUE),
        new PolicyTag(ROLE_TAG_KEY, roleName),
        new PolicyTag(POLICY_TAG_KEY, policyName));
  }

  /** An advisory description; ownership is never decided from it. */
  static String description(String roleName, String policyName) {
    return "multicloudj inline policy; role=" + roleName + "; policy=" + policyName;
  }
}
