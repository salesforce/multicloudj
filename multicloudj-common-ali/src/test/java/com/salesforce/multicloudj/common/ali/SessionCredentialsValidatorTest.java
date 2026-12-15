package com.salesforce.multicloudj.common.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import org.junit.jupiter.api.Test;

class SessionCredentialsValidatorTest {

  @Test
  void returnsCredentialsWhenAllSigningFieldsArePresent() {
    StsCredentials credentials = new StsCredentials("id", "secret", "token");

    assertSame(credentials, SessionCredentialsValidator.requireSigningFields(credentials));
  }

  @Test
  void rejectsBlankOrMissingAccessKeyId() {
    assertRejected(new StsCredentials(null, "secret", "token"), "access key id");
    assertRejected(new StsCredentials(" ", "secret", "token"), "access key id");
  }

  @Test
  void rejectsBlankOrMissingAccessKeySecret() {
    assertRejected(new StsCredentials("id", null, "token"), "access key secret");
    assertRejected(new StsCredentials("id", "", "token"), "access key secret");
  }

  @Test
  void rejectsBlankOrMissingSecurityToken() {
    assertRejected(new StsCredentials("id", "secret", null), "security token");
    assertRejected(new StsCredentials("id", "secret", "  "), "security token");
  }

  @Test
  void rejectsNullCredentials() {
    assertThrows(
        UnAuthorizedException.class, () -> SessionCredentialsValidator.requireSigningFields(null));
  }

  private static void assertRejected(StsCredentials credentials, String field) {
    UnAuthorizedException e =
        assertThrows(
            UnAuthorizedException.class,
            () -> SessionCredentialsValidator.requireSigningFields(credentials));
    assertEquals(
        "The session credentials supplier returned credentials with a blank or missing " + field,
        e.getMessage());
  }
}
