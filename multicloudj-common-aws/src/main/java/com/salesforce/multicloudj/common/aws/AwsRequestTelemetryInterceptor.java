package com.salesforce.multicloudj.common.aws;

import com.salesforce.multicloudj.common.observability.RequestTelemetry;
import io.opentelemetry.context.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttribute;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.interceptor.SdkExecutionAttribute;
import software.amazon.awssdk.http.SdkHttpRequest;

/**
 * Records {@link RequestTelemetry} for every HTTP attempt an AWS SDK v2 client sends.
 *
 * <p>The SDK calls {@code beforeTransmission} and {@code afterTransmission} once per attempt,
 * including retries, so each attempt becomes its own span and duration measurement. An attempt
 * that fails without an HTTP response (connection reset, timeout) gets no {@code
 * afterTransmission}; it is closed when the next attempt starts, or by {@code onExecutionFailure}
 * when no further attempt follows.
 *
 * <p>The parent context is captured in {@code beforeExecution}, which runs on the caller's thread,
 * so attempts nest under the caller's operation span even when an async client transmits on an
 * SDK thread.
 */
public final class AwsRequestTelemetryInterceptor implements ExecutionInterceptor {

  private static final ExecutionAttribute<Context> PARENT_CONTEXT =
      new ExecutionAttribute<>("MultiCloudJRequestTelemetryParentContext");
  private static final ExecutionAttribute<Integer> ATTEMPT_NUMBER =
      new ExecutionAttribute<>("MultiCloudJRequestTelemetryAttemptNumber");
  private static final ExecutionAttribute<RequestTelemetry.Attempt> OPEN_ATTEMPT =
      new ExecutionAttribute<>("MultiCloudJRequestTelemetryOpenAttempt");

  static final String TRANSPORT_ERROR = "transport_error";

  private final RequestTelemetry telemetry;

  public AwsRequestTelemetryInterceptor(RequestTelemetry telemetry) {
    this.telemetry = telemetry;
  }

  @Override
  public void beforeExecution(
      software.amazon.awssdk.core.interceptor.Context.BeforeExecution context,
      ExecutionAttributes executionAttributes) {
    executionAttributes.putAttribute(PARENT_CONTEXT, Context.current());
    executionAttributes.putAttribute(ATTEMPT_NUMBER, 0);
  }

  @Override
  public void beforeTransmission(
      software.amazon.awssdk.core.interceptor.Context.BeforeTransmission context,
      ExecutionAttributes executionAttributes) {
    endOpenAttempt(executionAttributes, null, TRANSPORT_ERROR);

    Integer previous = executionAttributes.getAttribute(ATTEMPT_NUMBER);
    int attemptNumber = (previous != null ? previous : 0) + 1;
    executionAttributes.putAttribute(ATTEMPT_NUMBER, attemptNumber);

    SdkHttpRequest httpRequest = context.httpRequest();
    RequestTelemetry.Attempt attempt =
        telemetry.startAttempt(
            executionAttributes.getAttribute(PARENT_CONTEXT),
            operationName(executionAttributes),
            attemptNumber,
            httpRequest.method().name(),
            httpRequest.host());
    executionAttributes.putAttribute(OPEN_ATTEMPT, attempt);
  }

  @Override
  public void afterTransmission(
      software.amazon.awssdk.core.interceptor.Context.AfterTransmission context,
      ExecutionAttributes executionAttributes) {
    int statusCode = context.httpResponse().statusCode();
    endOpenAttempt(
        executionAttributes, statusCode, statusCode >= 400 ? String.valueOf(statusCode) : null);
  }

  @Override
  public void onExecutionFailure(
      software.amazon.awssdk.core.interceptor.Context.FailedExecution context,
      ExecutionAttributes executionAttributes) {
    endOpenAttempt(executionAttributes, null, context.exception().getClass().getName());
  }

  private static void endOpenAttempt(
      ExecutionAttributes executionAttributes, Integer statusCode, String errorType) {
    RequestTelemetry.Attempt open = executionAttributes.getAttribute(OPEN_ATTEMPT);
    if (open != null) {
      executionAttributes.putAttribute(OPEN_ATTEMPT, null);
      open.end(statusCode, errorType);
    }
  }

  private static String operationName(ExecutionAttributes executionAttributes) {
    String service = executionAttributes.getAttribute(SdkExecutionAttribute.SERVICE_NAME);
    String operation = executionAttributes.getAttribute(SdkExecutionAttribute.OPERATION_NAME);
    return service + "." + operation;
  }
}
