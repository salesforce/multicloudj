package com.salesforce.multicloudj.common.gcp;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.auth.http.HttpTransportFactory;
import com.salesforce.multicloudj.common.observability.ClientMetrics;
import com.salesforce.multicloudj.common.observability.RequestOutcome;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;

/**
 * An {@link HttpTransport} that records a {@link ClientMetrics} request measurement for every HTTP
 * request sent through the transport it wraps.
 *
 * <p>google-http-client builds and executes a new low-level request for each attempt, including
 * retries driven by {@code HttpRequest} back-off handlers, so each attempt is its own measurement.
 * The outcome is classified from the HTTP status code, so throttling is recognized when the
 * service returns 429. The measured duration ends when response headers are received; reading the
 * response body is not included.
 *
 * <p>Use {@link #wrap(HttpTransportFactory, ClientMetrics)} to instrument every transport that
 * google-auth-library credentials and the SDK's own HTTP calls create.
 */
public final class GcpRequestMetricsHttpTransport extends HttpTransport {

  // HttpTransport#buildRequest is protected and the concrete transports are final, so a
  // delegating transport can only reach the wrapped transport's implementation reflectively.
  private static final Method BUILD_REQUEST = lookUpBuildRequest();

  /** Describes a request for the request duration metric. */
  @FunctionalInterface
  public interface RequestNamer {
    /**
     * Describes a request. The operation name and any URL template must not include identifiers
     * such as bucket names, object keys, or account emails.
     *
     * @param method the HTTP method
     * @param url the request URL
     * @return the request's operation name and HTTP details
     */
    ClientMetrics.RequestInfo describe(String method, GenericUrl url);
  }

  /** Names each request after its HTTP method and host, e.g. {@code POST sts.googleapis.com}. */
  public static final RequestNamer METHOD_AND_HOST =
      (method, url) ->
          ClientMetrics.RequestInfo.of(method + " " + url.getHost())
              .withHttpMethod(method)
              .withServerAddress(url.getHost());

  private final HttpTransport delegate;
  private final ClientMetrics metrics;
  private final RequestNamer namer;

  public GcpRequestMetricsHttpTransport(HttpTransport delegate, ClientMetrics metrics) {
    this(delegate, metrics, METHOD_AND_HOST);
  }

  public GcpRequestMetricsHttpTransport(
      HttpTransport delegate, ClientMetrics metrics, RequestNamer namer) {
    this.delegate = delegate;
    this.metrics = metrics;
    this.namer = namer;
  }

  /**
   * Returns a factory whose transports record request metrics around the transports {@code
   * delegate} creates.
   *
   * @param delegate the factory creating the underlying transports
   * @param metrics the metrics to record requests to
   * @return the instrumented factory
   */
  public static HttpTransportFactory wrap(HttpTransportFactory delegate, ClientMetrics metrics) {
    return wrap(delegate, metrics, METHOD_AND_HOST);
  }

  /**
   * Returns a factory whose transports record request metrics, naming each request with {@code
   * namer}.
   *
   * @param delegate the factory creating the underlying transports
   * @param metrics the metrics to record requests to
   * @param namer names the request operation
   * @return the instrumented factory
   */
  public static HttpTransportFactory wrap(
      HttpTransportFactory delegate, ClientMetrics metrics, RequestNamer namer) {
    return () -> new GcpRequestMetricsHttpTransport(delegate.create(), metrics, namer);
  }

  @Override
  protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
    return new MeasuredRequest(delegateBuildRequest(method, url), method, new GenericUrl(url));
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

  private final class MeasuredRequest extends LowLevelHttpRequest {
    private final LowLevelHttpRequest delegateRequest;
    private final String method;
    private final GenericUrl url;

    private MeasuredRequest(LowLevelHttpRequest delegateRequest, String method, GenericUrl url) {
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

      ClientMetrics.RequestTimer timer = metrics.startRequest(namer.describe(method, url));
      try {
        LowLevelHttpResponse response = delegateRequest.execute();
        int statusCode = response.getStatusCode();
        timer.end(statusCode, RequestOutcome.fromHttpStatus(statusCode));
        return response;
      } catch (SocketTimeoutException e) {
        timer.end(null, RequestOutcome.TIMEOUT, e.getClass().getName());
        throw e;
      } catch (IOException e) {
        timer.end(null, RequestOutcome.TRANSPORT_ERROR, e.getClass().getName());
        throw e;
      } catch (RuntimeException e) {
        timer.end(null, RequestOutcome.UNKNOWN, e.getClass().getName());
        throw e;
      }
    }
  }
}
