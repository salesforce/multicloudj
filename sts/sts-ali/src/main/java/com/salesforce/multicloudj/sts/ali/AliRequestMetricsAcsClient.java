package com.salesforce.multicloudj.sts.ali;

import com.aliyuncs.AcsRequest;
import com.aliyuncs.AcsResponse;
import com.aliyuncs.CommonRequest;
import com.aliyuncs.CommonResponse;
import com.aliyuncs.IAcsClient;
import com.aliyuncs.auth.Credential;
import com.aliyuncs.auth.SignatureVersion;
import com.aliyuncs.auth.signers.SignatureAlgorithm;
import com.aliyuncs.exceptions.ClientException;
import com.aliyuncs.exceptions.ServerException;
import com.aliyuncs.http.HttpResponse;
import com.aliyuncs.policy.retry.RetryPolicy;
import com.aliyuncs.profile.IClientProfile;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.RequestOutcome;
import java.util.function.Function;

/**
 * An {@link IAcsClient} that records a {@link ClientMetrics} request measurement around every
 * request call.
 *
 * <p>{@code DefaultAcsClient} exposes no per-attempt hook, and retries driven by its {@link
 * RetryPolicy} happen inside a single call. Each call is therefore recorded as one request, and
 * its duration includes any retries. Calls that return an {@link HttpResponse} or {@link
 * CommonResponse} report the HTTP status; typed responses do not carry it.
 *
 * <p>The outcome of a failed call comes from the SDK's error code: throttling is reported with
 * codes starting with {@code Throttling}, and failures to reach the service with codes starting
 * with {@code SDK.}.
 */
final class AliRequestMetricsAcsClient implements IAcsClient {

  private static final String THROTTLING_CODE_PREFIX = "Throttling";
  private static final String SDK_CODE_PREFIX = "SDK.";

  private final IAcsClient delegate;
  private final ClientMetrics metrics;

  AliRequestMetricsAcsClient(IAcsClient delegate, ClientMetrics metrics) {
    this.delegate = delegate;
    this.metrics = metrics;
  }

  @Override
  public <T extends AcsResponse> HttpResponse doAction(AcsRequest<T> request)
      throws ClientException, ServerException {
    return record(operation(request), () -> delegate.doAction(request), HttpResponse::getStatus);
  }

  @Override
  public <T extends AcsResponse> HttpResponse doAction(
      AcsRequest<T> request, boolean autoRetry, int maxRetryCounts)
      throws ClientException, ServerException {
    return record(
        operation(request),
        () -> delegate.doAction(request, autoRetry, maxRetryCounts),
        HttpResponse::getStatus);
  }

  @Override
  public <T extends AcsResponse> HttpResponse doAction(
      AcsRequest<T> request, IClientProfile profile) throws ClientException, ServerException {
    return record(
        operation(request), () -> delegate.doAction(request, profile), HttpResponse::getStatus);
  }

  @Override
  public <T extends AcsResponse> HttpResponse doAction(
      AcsRequest<T> request, String regionId, Credential credential)
      throws ClientException, ServerException {
    return record(
        operation(request),
        () -> delegate.doAction(request, regionId, credential),
        HttpResponse::getStatus);
  }

  @Override
  public <T extends AcsResponse> HttpResponse doAction(
      AcsRequest<T> request, boolean autoRetry, int maxRetryCounts, IClientProfile profile)
      throws ClientException, ServerException {
    return record(
        operation(request),
        () -> delegate.doAction(request, autoRetry, maxRetryCounts, profile),
        HttpResponse::getStatus);
  }

  @Override
  public <T extends AcsResponse> T getAcsResponse(AcsRequest<T> request)
      throws ServerException, ClientException {
    return record(operation(request), () -> delegate.getAcsResponse(request), response -> null);
  }

  @Override
  public <T extends AcsResponse> T getAcsResponse(
      AcsRequest<T> request, boolean autoRetry, int maxRetryCounts)
      throws ServerException, ClientException {
    return record(
        operation(request),
        () -> delegate.getAcsResponse(request, autoRetry, maxRetryCounts),
        response -> null);
  }

  @Override
  public <T extends AcsResponse> T getAcsResponse(AcsRequest<T> request, IClientProfile profile)
      throws ServerException, ClientException {
    return record(
        operation(request), () -> delegate.getAcsResponse(request, profile), response -> null);
  }

  @Override
  public <T extends AcsResponse> T getAcsResponse(
      AcsRequest<T> request, String regionId, Credential credential)
      throws ServerException, ClientException {
    return record(
        operation(request),
        () -> delegate.getAcsResponse(request, regionId, credential),
        response -> null);
  }

  @Override
  public <T extends AcsResponse> T getAcsResponse(AcsRequest<T> request, String regionId)
      throws ServerException, ClientException {
    return record(
        operation(request), () -> delegate.getAcsResponse(request, regionId), response -> null);
  }

  @Override
  public CommonResponse getCommonResponse(CommonRequest request)
      throws ServerException, ClientException {
    return record(
        request.getSysProduct() + "." + request.getSysAction(),
        () -> delegate.getCommonResponse(request),
        CommonResponse::getHttpStatus);
  }

  @Override
  public void restoreSSLCertificate() {
    delegate.restoreSSLCertificate();
  }

  @Override
  public void ignoreSSLCertificate() {
    delegate.ignoreSSLCertificate();
  }

  @Override
  public void shutdown() {
    delegate.shutdown();
  }

  @Override
  public SignatureVersion getSignatureVersion() {
    return delegate.getSignatureVersion();
  }

  @Override
  public void setSignatureVersion(SignatureVersion signatureVersion) {
    delegate.setSignatureVersion(signatureVersion);
  }

  @Override
  public SignatureAlgorithm getSignatureAlgorithm() {
    return delegate.getSignatureAlgorithm();
  }

  @Override
  public void setSignatureAlgorithm(SignatureAlgorithm signatureAlgorithm) {
    delegate.setSignatureAlgorithm(signatureAlgorithm);
  }

  @Override
  public RetryPolicy getSysRetryPolicy() {
    return delegate.getSysRetryPolicy();
  }

  @Override
  public void setSysRetryPolicy(RetryPolicy retryPolicy) {
    delegate.setSysRetryPolicy(retryPolicy);
  }

  private static String operation(AcsRequest<?> request) {
    return request.getSysProduct() + "." + request.getSysActionName();
  }

  private <R> R record(String operation, Call<R> call, Function<R, Integer> statusOf)
      throws ClientException {
    ClientMetrics.RequestTimer timer = metrics.startRequest(operation);
    try {
      R response = call.execute();
      Integer status = response != null ? statusOf.apply(response) : null;
      timer.end(
          status, status != null ? RequestOutcome.fromHttpStatus(status) : RequestOutcome.SUCCESS);
      return response;
    } catch (ClientException e) {
      timer.end(null, outcome(e), e.getErrCode());
      throw e;
    } catch (RuntimeException e) {
      timer.end(null, RequestOutcome.UNKNOWN, e.getClass().getName());
      throw e;
    }
  }

  static RequestOutcome outcome(ClientException failure) {
    String code = failure.getErrCode();
    if (code != null && code.startsWith(THROTTLING_CODE_PREFIX)) {
      return RequestOutcome.THROTTLED;
    }
    if (code != null && code.startsWith(SDK_CODE_PREFIX)) {
      return code.contains("Timeout") ? RequestOutcome.TIMEOUT : RequestOutcome.TRANSPORT_ERROR;
    }
    if (failure instanceof ServerException) {
      return RequestOutcome.SERVER_ERROR;
    }
    return RequestOutcome.CLIENT_ERROR;
  }

  @FunctionalInterface
  private interface Call<R> {
    R execute() throws ClientException;
  }
}
