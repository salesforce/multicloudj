package com.salesforce.multicloudj.sts.driver;

/** Names of the STS client operations, as recorded in the operation metric. */
public final class StsOperationNames {

  private StsOperationNames() {}

  /** The SDK service name recorded on STS metrics. */
  public static final String SDK_SERVICE = "sts";

  public static final String ASSUME_ROLE = "assumeRole";
  public static final String ASSUME_ROLE_WITH_WEB_IDENTITY = "assumeRoleWithWebIdentity";
  public static final String GET_CALLER_IDENTITY = "getCallerIdentity";
  public static final String GET_ACCESS_TOKEN = "getAccessToken";
}
