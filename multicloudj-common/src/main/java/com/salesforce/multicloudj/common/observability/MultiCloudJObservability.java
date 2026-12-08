package com.salesforce.multicloudj.common.observability;

/**
 * Holds process-wide observability defaults for the SDK.
 *
 * <p>The global default tracing policy is consulted when a client is built without an explicit
 * per-client policy. Resolution order is: per-client policy &gt; global default &gt; {@link
 * TracingPolicy#DISABLED}.
 *
 * <p>Metrics have their own default, independent of tracing; see {@link
 * #isMetricsEnabledByDefault()}.
 */
public final class MultiCloudJObservability {

  /** System property that enables metrics for clients without an explicit setting. */
  public static final String METRICS_ENABLED_PROPERTY = "multicloudj.metrics.enabled";

  /** Environment variable that enables metrics for clients without an explicit setting. */
  public static final String METRICS_ENABLED_ENV = "MULTICLOUDJ_METRICS_ENABLED";

  private static volatile TracingPolicy defaultPolicy = TracingPolicy.DISABLED;
  private static volatile Boolean defaultMetricsEnabled;

  private MultiCloudJObservability() {}

  /**
   * Sets the global default tracing policy. {@code null} is treated as {@link
   * TracingPolicy#DISABLED}.
   *
   * @param policy the global default policy
   */
  public static void setDefaultTracingPolicy(TracingPolicy policy) {
    defaultPolicy = policy != null ? policy : TracingPolicy.DISABLED;
  }

  /**
   * Returns the current global default tracing policy.
   *
   * @return the current global default policy, never {@code null}
   */
  public static TracingPolicy getDefaultTracingPolicy() {
    return defaultPolicy;
  }

  /**
   * Sets whether clients built without an explicit metrics setting record metrics. Takes
   * precedence over the {@value #METRICS_ENABLED_PROPERTY} system property and the {@value
   * #METRICS_ENABLED_ENV} environment variable.
   *
   * @param enabled the global default, or {@code null} to defer to the system property and
   *     environment variable
   */
  public static void setDefaultMetricsEnabled(Boolean enabled) {
    defaultMetricsEnabled = enabled;
  }

  /**
   * Returns whether clients built without an explicit metrics setting record metrics.
   *
   * <p>Resolution order: the value set with {@link #setDefaultMetricsEnabled(Boolean)}, the
   * {@value #METRICS_ENABLED_PROPERTY} system property, the {@value #METRICS_ENABLED_ENV}
   * environment variable, then {@code false}. The property and variable let a platform enable
   * metrics for every service without code changes.
   *
   * @return the global default for metrics
   */
  public static boolean isMetricsEnabledByDefault() {
    Boolean configured = defaultMetricsEnabled;
    if (configured != null) {
      return configured;
    }
    String value = System.getProperty(METRICS_ENABLED_PROPERTY);
    if (value == null || value.isEmpty()) {
      value = System.getenv(METRICS_ENABLED_ENV);
    }
    return Boolean.parseBoolean(value);
  }
}
