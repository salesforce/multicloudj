package com.salesforce.multicloudj.common.aws;

import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.RequestOutcome;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import software.amazon.awssdk.core.metrics.CoreMetric;
import software.amazon.awssdk.http.HttpMetric;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;
import software.amazon.awssdk.metrics.SdkMetric;

/**
 * Records {@link ClientMetrics} request measurements from the metrics an AWS SDK v2 client
 * collects.
 *
 * <p>The SDK publishes one collection per API call, with one {@value #ATTEMPT_COLLECTION} child per
 * HTTP attempt, retries included. Each attempt reports its HTTP status, its time on the wire
 * ({@link CoreMetric#SERVICE_CALL_DURATION}), and an error type that identifies throttling even
 * when the service signals it with a status other than 429, for example STS's 400 {@code
 * Throttling}.
 */
public final class AwsRequestMetricsPublisher implements MetricPublisher {

  static final String ATTEMPT_COLLECTION = "ApiCallAttempt";

  // String values of the SDK's per-attempt CoreMetric.ERROR_TYPE.
  private static final String ERROR_THROTTLING = "Throttling";
  private static final String ERROR_SERVER = "ServerError";
  private static final String ERROR_TIMEOUT = "ConfiguredTimeout";
  private static final String ERROR_IO = "IO";

  private final ClientMetrics metrics;

  public AwsRequestMetricsPublisher(ClientMetrics metrics) {
    this.metrics = metrics;
  }

  @Override
  public void publish(MetricCollection apiCall) {
    String operation =
        first(apiCall, CoreMetric.SERVICE_ID) + "." + first(apiCall, CoreMetric.OPERATION_NAME);
    ClientMetrics.RequestInfo request = ClientMetrics.RequestInfo.of(operation);
    URI endpoint = first(apiCall, CoreMetric.SERVICE_ENDPOINT);
    if (endpoint != null) {
      request = request.withServerAddress(endpoint.getHost());
    }
    ClientMetrics.RequestInfo described = request;
    apiCall
        .childrenWithName(ATTEMPT_COLLECTION)
        .forEach(
            attempt -> {
              Integer statusCode = first(attempt, HttpMetric.HTTP_STATUS_CODE);
              Duration duration = first(attempt, CoreMetric.SERVICE_CALL_DURATION);
              metrics.recordRequest(
                  described,
                  duration != null ? duration : Duration.ZERO,
                  statusCode,
                  outcome(first(attempt, CoreMetric.ERROR_TYPE), statusCode),
                  null);
            });
  }

  @Override
  public void close() {}

  static RequestOutcome outcome(String errorType, Integer statusCode) {
    if (errorType == null) {
      return statusCode != null
          ? RequestOutcome.fromHttpStatus(statusCode)
          : RequestOutcome.SUCCESS;
    }
    switch (errorType) {
      case ERROR_THROTTLING:
        return RequestOutcome.THROTTLED;
      case ERROR_SERVER:
        // The SDK reports every error response from the service as ServerError, 4xx included,
        // so the status code separates client errors from server errors.
        return statusCode != null
            ? RequestOutcome.fromHttpStatus(statusCode)
            : RequestOutcome.SERVER_ERROR;
      case ERROR_TIMEOUT:
        return RequestOutcome.TIMEOUT;
      case ERROR_IO:
        return RequestOutcome.TRANSPORT_ERROR;
      default:
        return statusCode != null && statusCode >= 400 && statusCode < 500
            ? RequestOutcome.CLIENT_ERROR
            : RequestOutcome.UNKNOWN;
    }
  }

  private static <T> T first(MetricCollection collection, SdkMetric<T> metric) {
    List<T> values = collection.metricValues(metric);
    return values.isEmpty() ? null : values.get(0);
  }
}
