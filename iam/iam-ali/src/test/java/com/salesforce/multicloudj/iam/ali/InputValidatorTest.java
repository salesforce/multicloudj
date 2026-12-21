package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class InputValidatorTest {

  @ParameterizedTest
  @ValueSource(strings = {"r", "my-role_1.x@y", "A!~", "ROLE"})
  void validateRoleNameAcceptsPrintableAscii(String role) {
    assertEquals(role, InputValidator.validateRoleName(role));
  }

  @Test
  void validateRoleNameAcceptsSixtyFourCharacters() {
    String role = "a".repeat(64);
    assertEquals(role, InputValidator.validateRoleName(role));
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(
      strings = {
        " ",
        "\t",
        "my role",
        " role",
        "role ",
        "role\n",
        "r\u0000",
        "r\u001f",
        "r\u007f",
        "ré",
        "r中",
        "r "
      })
  void validateRoleNameRejectsBlankWhitespaceControlAndNonAscii(String role) {
    assertThrows(InvalidArgumentException.class, () -> InputValidator.validateRoleName(role));
  }

  @Test
  void validateRoleNameRejectsSixtyFiveCharacters() {
    assertThrows(
        InvalidArgumentException.class, () -> InputValidator.validateRoleName("a".repeat(65)));
  }
}
