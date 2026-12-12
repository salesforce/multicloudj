package com.salesforce.multicloudj.iam.ali;

import com.aliyun.tea.TeaException;

/** Control-flow predicates over the RAM error code found in a failure's cause chain. */
final class RamErrorCodes {

  private RamErrorCodes() {}

  /** True when the failure carries a RAM error code equal to {@code exactCode}. */
  static boolean is(Throwable throwable, String exactCode) {
    String code = codeOf(throwable);
    return code != null && code.equals(exactCode);
  }

  /** True when the failure carries a RAM error code starting with {@code prefix}. */
  static boolean startsWith(Throwable throwable, String prefix) {
    String code = codeOf(throwable);
    return code != null && code.startsWith(prefix);
  }

  private static String codeOf(Throwable throwable) {
    TeaException tea = ErrorCodeMapping.findTeaException(throwable);
    return tea == null ? null : tea.getCode();
  }
}
