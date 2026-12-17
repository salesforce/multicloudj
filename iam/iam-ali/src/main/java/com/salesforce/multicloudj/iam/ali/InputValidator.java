package com.salesforce.multicloudj.iam.ali;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;

/** Stateless request validation applied before any RAM call. */
final class InputValidator {

  static final int MAX_ROLE_NAME_LENGTH = 64;
  static final int MAX_DOCUMENT_BYTES = 6144;

  private static final Pattern POLICY_NAME = Pattern.compile("^[A-Za-z0-9_.@-]{1,111}$");
  private static final char FIRST_PRINTABLE = '!';
  private static final char LAST_PRINTABLE = '~';

  private InputValidator() {}

  /** Returns the role name unchanged when it is 1 to 64 printable ASCII characters. */
  static String validateRoleName(String roleName) {
    String problem = roleNameProblem(roleName);
    if (problem != null) {
      throw new InvalidArgumentException(problem);
    }
    return roleName;
  }

  /** Whether the name is a valid role name; the non-throwing form of the validator. */
  static boolean isValidRoleName(String roleName) {
    return roleNameProblem(roleName) == null;
  }

  private static String roleNameProblem(String roleName) {
    if (StringUtils.isBlank(roleName)) {
      return "role name is required";
    }
    if (roleName.length() > MAX_ROLE_NAME_LENGTH) {
      return "role name must be at most " + MAX_ROLE_NAME_LENGTH + " characters";
    }
    for (int i = 0; i < roleName.length(); i++) {
      char c = roleName.charAt(i);
      if (c < FIRST_PRINTABLE || c > LAST_PRINTABLE) {
        return "role name must contain only printable ASCII characters without whitespace";
      }
    }
    return null;
  }

  /** Returns the policy name unchanged when it matches the supported character set. */
  static String validatePolicyName(String policyName) {
    if (!isValidPolicyName(policyName)) {
      throw new InvalidArgumentException(
          "policy name must be 1 to 111 characters from A-Z, a-z, 0-9, '_', '.', '@' and '-'");
    }
    return policyName;
  }

  /** Whether the name is a supported policy name; the non-throwing form of the validator. */
  static boolean isValidPolicyName(String policyName) {
    return policyName != null && POLICY_NAME.matcher(policyName).matches();
  }

  /** Rejects a translated policy document larger than the RAM limit, measured in UTF-8 bytes. */
  static void validateDocumentSize(String document) {
    if (document == null) {
      throw new InvalidArgumentException("policy document is required");
    }
    if (document.getBytes(StandardCharsets.UTF_8).length > MAX_DOCUMENT_BYTES) {
      throw new InvalidArgumentException(
          "policy document must be at most " + MAX_DOCUMENT_BYTES + " bytes");
    }
  }

  /**
   * Chooses the role named by a request that carries both {@code roleName} and {@code
   * identityName}: the one that is non-blank, which must agree when both are. The result is
   * validated as a role name.
   */
  static String selectRoleName(String roleName, String identityName) {
    boolean hasRole = StringUtils.isNotBlank(roleName);
    boolean hasIdentity = StringUtils.isNotBlank(identityName);
    if (!hasRole && !hasIdentity) {
      throw new InvalidArgumentException("roleName or identityName is required");
    }
    if (hasRole && hasIdentity && !roleName.equals(identityName)) {
      throw new InvalidArgumentException("roleName and identityName must refer to the same role");
    }
    return validateRoleName(hasRole ? roleName : identityName);
  }
}
