package com.salesforce.multicloudj.sts.driver;

/** Span names emitted when wrapping the public operations of the STS client. */
public final class StsSpanNames {

  private StsSpanNames() {}

  /** The SDK service name reported on STS spans and request metrics. */
  public static final String SDK_SERVICE = "sts";

  public static final String ASSUME_ROLE = "sts.assumeRole";
  public static final String ASSUME_ROLE_WITH_WEB_IDENTITY = "sts.assumeRoleWithWebIdentity";
  public static final String GET_CALLER_IDENTITY = "sts.getCallerIdentity";
  public static final String GET_ACCESS_TOKEN = "sts.getAccessToken";
}
