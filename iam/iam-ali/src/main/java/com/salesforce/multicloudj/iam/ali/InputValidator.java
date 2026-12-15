package com.salesforce.multicloudj.iam.ali;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import org.apache.commons.lang3.StringUtils;

/** Stateless request validation applied before any RAM call. */
final class InputValidator {

  static final int MAX_ROLE_NAME_LENGTH = 64;

  private static final char FIRST_PRINTABLE = '!';
  private static final char LAST_PRINTABLE = '~';

  private InputValidator() {}

  /** Returns the role name unchanged when it is 1 to 64 printable ASCII characters. */
  static String validateRoleName(String roleName) {
    if (StringUtils.isBlank(roleName)) {
      throw new InvalidArgumentException("role name is required");
    }
    if (roleName.length() > MAX_ROLE_NAME_LENGTH) {
      throw new InvalidArgumentException(
          "role name must be at most " + MAX_ROLE_NAME_LENGTH + " characters");
    }
    for (int i = 0; i < roleName.length(); i++) {
      char c = roleName.charAt(i);
      if (c < FIRST_PRINTABLE || c > LAST_PRINTABLE) {
        throw new InvalidArgumentException(
            "role name must contain only printable ASCII characters without whitespace");
      }
    }
    return roleName;
  }
}
