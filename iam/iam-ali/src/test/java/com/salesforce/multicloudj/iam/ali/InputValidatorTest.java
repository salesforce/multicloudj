package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

  @ParameterizedTest
  @ValueSource(strings = {"p", "My_Policy-1.0@x", "a-b", "_", "."})
  void validatePolicyNameAcceptsAllowedSet(String name) {
    assertEquals(name, InputValidator.validatePolicyName(name));
    assertTrue(InputValidator.isValidPolicyName(name));
  }

  @Test
  void validatePolicyNameAcceptsOneHundredElevenCharacters() {
    String name = "a".repeat(111);
    assertEquals(name, InputValidator.validatePolicyName(name));
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(
      strings = {
        " ",
        "a b",
        "a+b",
        "a=b",
        "a,b",
        "a/b",
        "a:b",
        "a*b",
        "pé",
        "p中",
        "a\n"
      })
  void validatePolicyNameRejectsOutsideAllowedSet(String name) {
    assertThrows(InvalidArgumentException.class, () -> InputValidator.validatePolicyName(name));
    assertFalse(InputValidator.isValidPolicyName(name));
  }

  @Test
  void validatePolicyNameRejectsOneHundredTwelveCharacters() {
    assertThrows(
        InvalidArgumentException.class, () -> InputValidator.validatePolicyName("a".repeat(112)));
  }

  @Test
  void validatePolicyNameMessageStatesAllowedSet() {
    InvalidArgumentException e =
        assertThrows(
            InvalidArgumentException.class, () -> InputValidator.validatePolicyName("a+b"));
    assertEquals(
        "policy name must be 1 to 111 characters from A-Z, a-z, 0-9, '_', '.', '@' and '-'",
        e.getMessage());
  }
}
