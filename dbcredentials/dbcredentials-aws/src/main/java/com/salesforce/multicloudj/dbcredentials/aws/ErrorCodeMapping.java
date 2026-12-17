package com.salesforce.multicloudj.dbcredentials.aws;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import software.amazon.awssdk.core.exception.SdkClientException;

final class ErrorCodeMapping {
  private ErrorCodeMapping() {}

  static Class<? extends SubstrateSdkException> getException(Throwable failure) {
    if (failure instanceof SubstrateSdkException sdk) {
      return sdk.getClass();
    }
    if (failure instanceof IllegalArgumentException) {
      return InvalidArgumentException.class;
    }
    // RDS tokens are presigned locally, so the only SDK client failure is an unresolvable identity.
    if (failure instanceof SdkClientException) {
      return UnAuthorizedException.class;
    }
    return UnknownException.class;
  }
}
