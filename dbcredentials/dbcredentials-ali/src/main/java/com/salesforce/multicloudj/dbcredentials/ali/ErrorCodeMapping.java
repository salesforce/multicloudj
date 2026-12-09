package com.salesforce.multicloudj.dbcredentials.ali;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.ResourceNotFoundException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;

final class ErrorCodeMapping {
  private ErrorCodeMapping() {}

  static Class<? extends SubstrateSdkException> getException(Throwable failure) {
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 8; depth++, cause = cause.getCause()) {
      if (cause instanceof com.salesforce.multicloudj.common.exceptions.SubstrateSdkException sdk) {
        return sdk.getClass();
      }
      if (cause instanceof IllegalArgumentException) {
        return InvalidArgumentException.class;
      }
      if (cause instanceof com.aliyun.credentials.exception.CredentialException) {
        return UnAuthorizedException.class;
      }
      if (cause instanceof com.fasterxml.jackson.core.JsonProcessingException) {
        return InvalidArgumentException.class;
      }
      if (cause instanceof com.aliyun.tea.TeaException tea) {
        String code = tea.getCode();
        if ("Forbidden.ResourceNotFound".equals(code) || "SecretNotFound".equals(code)) {
          return ResourceNotFoundException.class;
        }
        if (code != null && (code.startsWith("Forbidden") || code.startsWith("Unauthorized"))) {
          return UnAuthorizedException.class;
        }
        if (code != null && (code.contains("Throttl") || code.contains("ServiceUnavailable"))) {
          return ResourceExhaustedException.class;
        }
      }
    }
    return UnknownException.class;
  }
}
