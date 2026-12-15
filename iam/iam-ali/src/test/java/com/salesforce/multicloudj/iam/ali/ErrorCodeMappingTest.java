package com.salesforce.multicloudj.iam.ali;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.aliyun.tea.TeaException;
import com.salesforce.multicloudj.common.exceptions.FailedPreconditionException;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ErrorCodeMappingTest {

  static TeaException tea(String code) {
    TeaException exception = new TeaException();
    exception.setCode(code);
    exception.setStatusCode(400);
    return exception;
  }

  @ParameterizedTest
  @CsvSource({
    "EntityNotExist.Role,ResourceNotFoundException",
    "EntityNotExist.Policy,ResourceNotFoundException",
    "EntityNotExist.Role.Policy,ResourceNotFoundException",
    "EntityNotExist.Policy.Version,ResourceNotFoundException",
    "EntityAlreadyExists.Role,ResourceAlreadyExistsException",
    "EntityAlreadyExists.Policy,ResourceAlreadyExistsException",
    "EntityAlreadyExists.Role.Policy,ResourceAlreadyExistsException",
    "DeleteConflict.Role.Policy,ResourceConflictException",
    "DeleteConflict.Policy.Role,ResourceConflictException",
    "DeleteConflict.Policy.User,ResourceConflictException",
    "DeleteConflict.Policy.Group,ResourceConflictException",
    "DeleteConflict.Policy.Version,ResourceConflictException",
    "LimitExceeded.Role.Policy,ResourceExhaustedException",
    "LimitExceeded.Policy.Version,ResourceExhaustedException",
    "LimitExceeded.TagsPerResource,ResourceExhaustedException",
    "LimitExceeded.Policy,ResourceExhaustedException",
    "LimitExceeded.Role,ResourceExhaustedException",
    "Throttling,ResourceExhaustedException",
    "Throttling.User,ResourceExhaustedException",
    "InvalidParameter,InvalidArgumentException",
    "InvalidParameter.PolicyName.InvalidChars,InvalidArgumentException",
    "InvalidParameter.PolicyName.Length,InvalidArgumentException",
    "InvalidParameter.TagKey,InvalidArgumentException",
    "InvalidParameter.TagValue,InvalidArgumentException",
    "InvalidParameter.MaxSessionDuration,InvalidArgumentException",
    "InvalidParameter.PolicyDocument.Length,InvalidArgumentException",
    "MissingParameter,InvalidArgumentException",
    "MissingParameter.RoleName,InvalidArgumentException",
    "MalformedPolicyDocument,InvalidArgumentException",
    "NotSupport.AliyunReservedPolicy,InvalidArgumentException",
    "NoPermission,UnAuthorizedException",
    "AuthenticationFail,UnAuthorizedException",
    "InvalidAccessKeyId,UnAuthorizedException",
    "InvalidAccessKeyId.NotFound,UnAuthorizedException",
    "InvalidSecurityToken.Expired,UnAuthorizedException",
    "SignatureDoesNotMatch,UnAuthorizedException",
    "Forbidden.RAM,UnAuthorizedException",
    "Forbidden.RAM.Something,UnAuthorizedException",
    "Forbidden,UnAuthorizedException",
    "InternalError,UnknownException",
    "ForbiddenOther,UnknownException",
    "Forbidden.,UnknownException",
    "MalformedPolicyDocumentX,UnknownException",
    "NoPermissionX,UnknownException",
    "AuthenticationFailX,UnknownException",
    "SignatureDoesNotMatchX,UnknownException",
    "NotSupport.AliyunReservedPolicyX,UnknownException",
    "SomethingUnexpected,UnknownException"
  })
  void classifiesCode(String code, String expectedType) {
    assertEquals(expectedType, ErrorCodeMapping.getException(tea(code)).getSimpleName());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "DeleteConflict.Role.Policy",
        "DeleteConflict.Policy.Role",
        "DeleteConflict.Policy.Version"
      })
  void deleteConflictIsNeverAFailedPrecondition(String code) {
    assertEquals(ResourceConflictException.class, ErrorCodeMapping.getException(tea(code)));
    assertFalse(
        FailedPreconditionException.class.isAssignableFrom(
            ErrorCodeMapping.getException(tea(code))));
  }

  @Test
  void codeMatchingIsCaseSensitive() {
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(tea("entitynotexist.role")));
  }

  @Test
  void nullThrowableIsUnknown() {
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(null));
  }

  @Test
  void plainRuntimeExceptionIsUnknown() {
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(new RuntimeException("x")));
  }

  @Test
  void teaExceptionWithoutCodeIsUnknown() {
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(new TeaException()));
  }

  @Test
  void codeOnlyOnCauseIsFound() {
    Throwable chain = new RuntimeException(new IllegalStateException(tea("EntityNotExist.Role")));
    assertEquals(ResourceNotFoundException.class, ErrorCodeMapping.getException(chain));
  }

  @Test
  void carrierWrappingTeaExceptionIsClassified() {
    Throwable carrier = new RamCallException(new Exception(tea("EntityAlreadyExists.Policy")));
    assertEquals(ResourceAlreadyExistsException.class, ErrorCodeMapping.getException(carrier));
  }

  @Test
  void codelessTeaExceptionWrappingCodedOneFindsTheCodedOne() {
    TeaException coded = tea("EntityNotExist.Role");
    TeaException codeless = new TeaException();
    codeless.initCause(coded);

    assertSame(coded, ErrorCodeMapping.findTeaException(codeless));
    assertEquals(ResourceNotFoundException.class, ErrorCodeMapping.getException(codeless));
  }

  @Test
  void bothCodelessReturnsTheFirstTeaException() {
    TeaException outer = new TeaException();
    outer.setStatusCode(503);
    TeaException inner = new TeaException();
    outer.initCause(inner);

    assertSame(outer, ErrorCodeMapping.findTeaException(outer));
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(outer));
  }

  @Test
  void codedExceptionBeyondDepthBoundIsNotReachedBehindCodelessOne() {
    TeaException codeless = new TeaException();
    Throwable cursor = codeless;
    for (int i = 0; i < 7; i++) {
      RuntimeException next = new RuntimeException();
      cursor.initCause(next);
      cursor = next;
    }
    cursor.initCause(tea("EntityNotExist.Role"));
    assertSame(codeless, ErrorCodeMapping.findTeaException(codeless));
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(codeless));
  }

  @Test
  void causeCycleTerminates() {
    RuntimeException a = new RuntimeException();
    RuntimeException b = new RuntimeException();
    a.initCause(b);
    b.initCause(a);

    assertNull(ErrorCodeMapping.findTeaException(a));
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(a));
  }

  @Test
  void codeBeyondDepthBoundIsNotReached() {
    Throwable chain = tea("EntityNotExist.Role");
    for (int i = 0; i < 8; i++) {
      chain = new RuntimeException(chain);
    }
    assertEquals(UnknownException.class, ErrorCodeMapping.getException(chain));
    assertNull(ErrorCodeMapping.findTeaException(chain));
  }

  @Test
  void codeAtDepthBoundIsReached() {
    TeaException tea = tea("EntityNotExist.Role");
    Throwable chain = tea;
    for (int i = 0; i < 7; i++) {
      chain = new RuntimeException(chain);
    }
    assertSame(tea, ErrorCodeMapping.findTeaException(chain));
  }

  @Test
  void findTeaExceptionReturnsNullWithoutTeaCause() {
    assertNull(ErrorCodeMapping.findTeaException(new RuntimeException(new Exception())));
    assertNull(ErrorCodeMapping.findTeaException(null));
  }

  @Test
  void ramErrorCodesMatchRawAndCarrierWrappedExceptions() {
    TeaException raw = tea("EntityNotExist.Policy");
    Throwable carrier = new RamCallException(new Exception(raw));

    assertTrue(RamErrorCodes.is(raw, "EntityNotExist.Policy"));
    assertTrue(RamErrorCodes.is(carrier, "EntityNotExist.Policy"));
    assertTrue(RamErrorCodes.startsWith(raw, "EntityNotExist"));
    assertTrue(RamErrorCodes.startsWith(carrier, "EntityNotExist"));
  }

  @Test
  void ramErrorCodesDenyOtherCodesPrefixesAndCodeless() {
    TeaException raw = tea("EntityNotExist.Policy.Version");

    assertFalse(RamErrorCodes.is(raw, "EntityNotExist.Policy"));
    assertFalse(RamErrorCodes.is(raw, "entitynotexist.policy.version"));
    assertFalse(RamErrorCodes.startsWith(raw, "DeleteConflict"));
    assertFalse(RamErrorCodes.is(new TeaException(), "EntityNotExist.Policy"));
    assertFalse(RamErrorCodes.startsWith(new TeaException(), "EntityNotExist"));
    assertFalse(RamErrorCodes.is(new RuntimeException("x"), "EntityNotExist.Policy"));
    assertFalse(RamErrorCodes.is(null, "EntityNotExist.Policy"));
    assertFalse(RamErrorCodes.is(raw, null));
  }
}
