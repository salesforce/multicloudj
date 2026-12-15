package com.salesforce.multicloudj.common.observability;

/**
 * Cloud-neutral classification of one network request a provider SDK sent.
 *
 * <p>The values are recorded as the {@code outcome} attribute of the request duration metric, so
 * dashboards and alerts work the same way for every provider.
 */
public enum RequestOutcome {
  /** The service returned a successful response. */
  SUCCESS("success"),
  /** The service rejected the request because a rate limit or quota was exceeded. */
  THROTTLED("throttled"),
  /** The service rejected the request as invalid, unauthorized, not found, or conflicting. */
  CLIENT_ERROR("client_error"),
  /** The service failed to process the request. */
  SERVER_ERROR("server_error"),
  /** The request did not complete within the configured timeout. */
  TIMEOUT("timeout"),
  /** No response was received, for example because the connection failed or was reset. */
  TRANSPORT_ERROR("transport_error"),
  /** The request failed in a way the provider SDK does not classify. */
  UNKNOWN("unknown");

  private final String label;

  RequestOutcome(String label) {
    this.label = label;
  }

  /**
   * Returns the attribute value recorded for this outcome.
   *
   * @return the lowercase label, for example {@code "throttled"}
   */
  public String label() {
    return label;
  }

  /**
   * Classifies an HTTP response status code.
   *
   * @param statusCode the HTTP status code of the response
   * @return {@link #THROTTLED} for 429, {@link #CLIENT_ERROR} for other 4xx codes, {@link
   *     #SERVER_ERROR} for 5xx codes, and {@link #SUCCESS} otherwise
   */
  public static RequestOutcome fromHttpStatus(int statusCode) {
    if (statusCode == 429) {
      return THROTTLED;
    }
    if (statusCode >= 500) {
      return SERVER_ERROR;
    }
    if (statusCode >= 400) {
      return CLIENT_ERROR;
    }
    return SUCCESS;
  }
}
