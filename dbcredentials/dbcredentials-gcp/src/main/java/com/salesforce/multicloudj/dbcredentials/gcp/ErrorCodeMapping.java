package com.salesforce.multicloudj.dbcredentials.gcp;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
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
      if (cause instanceof java.io.IOException) {
        return UnAuthorizedException.class;
      }
    }
    return UnknownException.class;
  }
}
