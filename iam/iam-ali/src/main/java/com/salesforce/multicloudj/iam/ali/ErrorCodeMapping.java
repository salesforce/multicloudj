package com.salesforce.multicloudj.iam.ali;

import com.aliyun.tea.TeaException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceAlreadyExistsException;
import com.salesforce.multicloudj.common.exceptions.ResourceConflictException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import java.util.List;

/** Classifies Alibaba Cloud RAM error codes into MultiCloudJ exception types. */
final class ErrorCodeMapping {

  private enum Match {
    EQUALS,
    PREFIX
  }

  private record Rule(Match match, String pattern, Class<? extends SubstrateSdkException> type) {
    boolean matches(String code) {
      return match == Match.EQUALS ? code.equals(pattern) : code.startsWith(pattern);
    }
  }

  /** Evaluated in order; the first matching rule wins. */
  private static final List<Rule> RULES =
      List.of(
          new Rule(Match.PREFIX, "EntityNotExist", ResourceNotFoundException.class),
          new Rule(Match.PREFIX, "EntityAlreadyExists", ResourceAlreadyExistsException.class),
          new Rule(Match.PREFIX, "DeleteConflict", ResourceConflictException.class),
          new Rule(Match.PREFIX, "LimitExceeded", ResourceExhaustedException.class),
          new Rule(Match.PREFIX, "Throttling", ResourceExhaustedException.class),
          new Rule(Match.PREFIX, "InvalidParameter", InvalidArgumentException.class),
          new Rule(Match.PREFIX, "MissingParameter", InvalidArgumentException.class),
          new Rule(Match.EQUALS, "MalformedPolicyDocument", InvalidArgumentException.class),
          new Rule(Match.EQUALS, "NotSupport.AliyunReservedPolicy", InvalidArgumentException.class),
          new Rule(Match.EQUALS, "NoPermission", UnAuthorizedException.class),
          new Rule(Match.EQUALS, "AuthenticationFail", UnAuthorizedException.class),
          new Rule(Match.PREFIX, "InvalidAccessKeyId", UnAuthorizedException.class),
          new Rule(Match.PREFIX, "InvalidSecurityToken", UnAuthorizedException.class),
          new Rule(Match.EQUALS, "SignatureDoesNotMatch", UnAuthorizedException.class),
          new Rule(Match.PREFIX, "Forbidden.RAM", UnAuthorizedException.class),
          new Rule(Match.EQUALS, "Forbidden", UnAuthorizedException.class));

  private static final int MAX_CAUSE_DEPTH = 8;

  private ErrorCodeMapping() {}

  /**
   * Returns the MultiCloudJ exception type for a failure, looking through wrapper exceptions for
   * the underlying {@link TeaException}.
   */
  static Class<? extends SubstrateSdkException> getException(Throwable throwable) {
    TeaException tea = findTeaException(throwable);
    if (tea == null || tea.getCode() == null) {
      return UnknownException.class;
    }
    for (Rule rule : RULES) {
      if (rule.matches(tea.getCode())) {
        return rule.type();
      }
    }
    return UnknownException.class;
  }

  /**
   * Finds the {@link TeaException} to classify within the bounded cause chain: the first one that
   * carries a code, else the first one found (its status still drives the retry hint), else null.
   */
  static TeaException findTeaException(Throwable throwable) {
    TeaException firstFound = null;
    Throwable current = throwable;
    for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
      if (current instanceof TeaException tea) {
        if (tea.getCode() != null) {
          return tea;
        }
        if (firstFound == null) {
          firstFound = tea;
        }
      }
      current = current.getCause();
    }
    return firstFound;
  }
}
