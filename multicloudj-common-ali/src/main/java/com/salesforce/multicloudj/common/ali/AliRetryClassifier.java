package com.salesforce.multicloudj.common.ali;

/**
 * Retryability helpers for Alibaba Cloud SDK exceptions.
 *
 * <p>Unlike GCP ({@code BaseServiceException}) or AWS ({@code AwsServiceException}), Alibaba's
 * various per-service SDKs (OSS v2, Tablestore, HBR/Tea, aliyuncs-core) do NOT share a common
 * exception base class — every SDK has its own exception types with different shapes. There is no
 * generic {@code classify(Throwable)} method that can dispatch over them.
 *
 * <p>Instead, each provider's {@code mapException} extracts the typed exception it cares about and
 * calls one of the helpers below directly. This keeps each service module's classpath tight (no
 * cross-pollination of OSS v2 / Tablestore / Tea jars) and keeps this common module free of any
 * service-specific knowledge.
 */
public final class AliRetryClassifier {

  public static final int HTTP_REQUEST_TIMEOUT = 408;
  public static final int HTTP_TOO_MANY_REQUESTS = 429;

  private static final int HTTP_CLIENT_ERROR_MIN = 400;
  private static final int HTTP_CLIENT_ERROR_MAX = 499;
  private static final int HTTP_SERVER_ERROR_MIN = 500;
  private static final int HTTP_SERVER_ERROR_MAX = 599;

  private AliRetryClassifier() {}

  /**
   * Classifies an HTTP status code as retryable.
   *
   * @param httpStatus HTTP status code from a service exception
   * @return {@code true} for 5xx and the retryable 4xx codes (408 Request Timeout, 429 Too Many
   *     Requests); {@code false} for other 4xx; {@code null} otherwise
   */
  public static Boolean classifyByStatusCode(int httpStatus) {
    if (httpStatus >= HTTP_SERVER_ERROR_MIN && httpStatus <= HTTP_SERVER_ERROR_MAX) {
      return true;
    }
    if (httpStatus == HTTP_REQUEST_TIMEOUT || httpStatus == HTTP_TOO_MANY_REQUESTS) {
      return true;
    }
    if (httpStatus >= HTTP_CLIENT_ERROR_MIN && httpStatus <= HTTP_CLIENT_ERROR_MAX) {
      return false;
    }
    return null;
  }

  /**
   * Convenience overload accepting a nullable {@link Integer}. Returns {@code null} when {@code
   * httpStatus} is null (e.g., {@code TeaException.getStatusCode()} returning a missing status).
   */
  public static Boolean classifyByStatusCode(Integer httpStatus) {
    return httpStatus == null ? null : classifyByStatusCode(httpStatus.intValue());
  }
}
