package com.salesforce.multicloudj.common.gcp;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.auth.http.HttpTransportFactory;
import com.salesforce.multicloudj.common.observability.RequestTelemetry;
import io.opentelemetry.context.Context;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;

/**
 * An {@link HttpTransport} that records {@link RequestTelemetry} for every HTTP request sent
 * through the transport it wraps.
 *
 * <p>google-http-client builds and executes a new low-level request for each attempt, including
 * retries driven by {@code HttpRequest} back-off handlers, so each attempt becomes its own span and
 * duration measurement. The client does not expose the attempt number to the transport, so it is
 * reported as unknown. The measured duration ends when response headers are received; reading the
 * response body is not included.
 *
 * <p>Use {@link #wrap(HttpTransportFactory, RequestTelemetry)} to instrument every transport that
 * google-auth-library credentials and the SDK's own HTTP calls create.
 */
public final class GcpRequestTelemetryHttpTransport extends HttpTransport {

  // HttpTransport#buildRequest is protected and the concrete transports are final, so a
  // delegating transport can only reach the wrapped transport's implementation reflectively.
  private static final Method BUILD_REQUEST = lookUpBuildRequest();

  private final HttpTransport delegate;
  private final RequestTelemetry telemetry;

  public GcpRequestTelemetryHttpTransport(HttpTransport delegate, RequestTelemetry telemetry) {
    this.delegate = delegate;
    this.telemetry = telemetry;
  }

  /**
   * Returns a factory whose transports record request telemetry around the transports {@code
   * delegate} creates.
   *
   * @param delegate the factory creating the underlying transports
   * @param telemetry the telemetry to record attempts to
   * @return the instrumented factory
   */
  public static HttpTransportFactory wrap(
      HttpTransportFactory delegate, RequestTelemetry telemetry) {
    return () -> new GcpRequestTelemetryHttpTransport(delegate.create(), telemetry);
  }

  @Override
  protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
    return new TelemetryRequest(delegateBuildRequest(method, url), method, new GenericUrl(url));
  }

  @Override
  public boolean supportsMethod(String method) throws IOException {
    return delegate.supportsMethod(method);
  }

  @Override
  public boolean isMtls() {
    return delegate.isMtls();
  }

  @Override
  public void shutdown() throws IOException {
    delegate.shutdown();
  }

  @Override
  public boolean isShutdown() {
    return delegate.isShutdown();
  }

  private LowLevelHttpRequest delegateBuildRequest(String method, String url) throws IOException {
    try {
      return (LowLevelHttpRequest) BUILD_REQUEST.invoke(delegate, method, url);
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IOException(cause);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException("Cannot access HttpTransport#buildRequest", e);
    }
  }

  private static Method lookUpBuildRequest() {
    try {
      Method method =
          HttpTransport.class.getDeclaredMethod("buildRequest", String.class, String.class);
      method.setAccessible(true);
      return method;
    } catch (NoSuchMethodException e) {
      throw new IllegalStateException("HttpTransport#buildRequest not found", e);
    }
  }

  private final class TelemetryRequest extends LowLevelHttpRequest {
    private final LowLevelHttpRequest delegateRequest;
    private final String method;
    private final GenericUrl url;

    private TelemetryRequest(LowLevelHttpRequest delegateRequest, String method, GenericUrl url) {
      this.delegateRequest = delegateRequest;
      this.method = method;
      this.url = url;
    }

    @Override
    public void addHeader(String name, String value) throws IOException {
      delegateRequest.addHeader(name, value);
    }

    @Override
    public void setTimeout(int connectTimeout, int readTimeout) throws IOException {
      delegateRequest.setTimeout(connectTimeout, readTimeout);
    }

    @Override
    public void setWriteTimeout(int writeTimeout) throws IOException {
      delegateRequest.setWriteTimeout(writeTimeout);
    }

    @Override
    public LowLevelHttpResponse execute() throws IOException {
      // The content setters are final and store their values on this instance, so they are copied
      // onto the wrapped request before it is sent.
      delegateRequest.setContentLength(getContentLength());
      delegateRequest.setContentEncoding(getContentEncoding());
      delegateRequest.setContentType(getContentType());
      delegateRequest.setStreamingContent(getStreamingContent());

      String host = url.getHost();
      RequestTelemetry.Attempt attempt =
          telemetry.startAttempt(Context.current(), method + " " + host, 0, method, host);
      try {
        LowLevelHttpResponse response = delegateRequest.execute();
        int statusCode = response.getStatusCode();
        attempt.end(statusCode, statusCode >= 400 ? String.valueOf(statusCode) : null);
        return response;
      } catch (IOException | RuntimeException e) {
        attempt.end(null, e.getClass().getName());
        throw e;
      }
    }
  }
}
