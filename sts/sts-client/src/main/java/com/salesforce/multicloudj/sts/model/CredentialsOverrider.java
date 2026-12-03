package com.salesforce.multicloudj.sts.model;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import java.time.Duration;
import java.util.function.Supplier;
import lombok.AccessLevel;
import lombok.Getter;

/**
 * The CredentialsOverrider is used when the service wants to override the default
 * credentialsOverrider in the given environment. The default credentialsOverrider are used for the
 * majority of the use-cases and are overridden in few cases including but not limited to: 1. When
 * the service wants to assume the role from another account 2. Service wants to supply session
 * credentialsOverrider for testing purposes etc. There can be more use-cases in future but for now
 * we cover the two listed above. If the service supplies both, the session credentialsOverrider and
 * the details for assume role, the session credentialsOverrider takes precedence over the assume
 * role.
 *
 * <p>{@link CredentialsType#SESSION} takes the session credentials either as a fixed value or as
 * a {@link Supplier}, not both. Fixed credentials are used as they are for the lifetime of the
 * client. With a supplier, the caller obtains the credentials from a source only it can reach, and
 * the SDK calls the supplier again when the credentials it last returned need refreshing, so
 * long-lived clients keep working after those credentials expire. The supplier requires a refresh
 * interval. Refreshing is lazy and driven by use: a client that is idle does not call the
 * supplier. Credentials that carry an expiration ({@link StsCredentials#getExpiration()}) are
 * refreshed after the smaller of the refresh interval and 80% of their remaining lifetime.
 * Credentials without one are refreshed after the refresh interval.
 */
@Getter
public class CredentialsOverrider {
  protected CredentialsType type;
  protected StsCredentials sessionCredentials;
  protected String role;
  protected Integer durationSeconds;
  protected String sessionName;
  protected Supplier<String> webIdentityTokenSupplier;
  protected Duration refreshInterval;
  protected Duration refreshWaitTimeout;

  @Getter(AccessLevel.NONE)
  private final CredentialsRefresher credentialsRefresher;

  public CredentialsOverrider(Builder builder) {
    this.type = builder.type;
    this.sessionCredentials = builder.sessionCredentials;
    this.role = builder.role;
    this.durationSeconds = builder.durationSeconds;
    this.webIdentityTokenSupplier = builder.webIdentityTokenSupplier;
    this.sessionName = builder.sessionName;
    this.refreshInterval = builder.refreshInterval;
    this.refreshWaitTimeout = builder.refreshWaitTimeout;
    this.credentialsRefresher =
        builder.sessionCredentialsSupplier == null
            ? null
            : new CredentialsRefresher(
                builder.sessionCredentialsSupplier,
                builder.refreshInterval,
                builder.refreshWaitTimeout);
  }

  /**
   * Returns the supplier of session credentials, or null when fixed credentials were given.
   * Calling it returns current credentials and applies the configured refresh policy, so it never
   * bypasses the cache. It is not the function passed to {@link
   * Builder#withSessionCredentialsSupplier(Supplier)}.
   */
  public Supplier<StsCredentials> getSessionCredentialsSupplier() {
    return credentialsRefresher;
  }

  public static class Builder {
    private final CredentialsType type;
    private StsCredentials sessionCredentials;
    private String role;
    private Integer durationSeconds;
    protected String sessionName;
    protected Supplier<String> webIdentityTokenSupplier;
    private Supplier<StsCredentials> sessionCredentialsSupplier;
    private Duration refreshInterval;
    private Duration refreshWaitTimeout;

    public Builder(CredentialsType type) {
      this.type = type;
    }

    public Builder withSessionCredentials(StsCredentials sessionCredentials) {
      this.sessionCredentials = sessionCredentials;
      return this;
    }

    public Builder withRole(String role) {
      this.role = role;
      return this;
    }

    public Builder withDurationSeconds(Integer durationSeconds) {
      this.durationSeconds = durationSeconds;
      return this;
    }

    public Builder withWebIdentityTokenSupplier(Supplier<String> tokenSupplier) {
      this.webIdentityTokenSupplier = tokenSupplier;
      return this;
    }

    public Builder withSessionName(String sessionName) {
      this.sessionName = sessionName;
      return this;
    }

    /**
     * Sets the supplier that returns fresh session credentials, as an alternative to fixed
     * credentials. Only valid for {@link CredentialsType#SESSION}, it cannot be combined with
     * {@link #withSessionCredentials(StsCredentials)}, and it requires {@link
     * #withRefreshInterval(Duration)}.
     *
     * <p>The returned credentials must carry a non-blank security token. The access key id and
     * secret are passed through unchanged, and each provider validates the values it uses. A result
     * without a security token counts as a failed fetch, and the previous credentials stay in use.
     * A supplier that knows when the credentials expire should set {@link
     * StsCredentials#getExpiration()}.
     *
     * <p>The supplier chooses how its failures are reported. A {@code SubstrateSdkException} it
     * throws reaches the caller as is, so the supplier picks the type and retryable flag, for
     * example {@code UnAuthorizedException} when access was revoked or a retryable type for a
     * transient outage. Any other exception is wrapped in a retryable {@code UnknownException}.
     * Because the exception surfaces as is, a supplier that calls other MultiCloudJ clients should
     * throw deliberately: an unrelated {@code ResourceNotFoundException} that escapes would be read
     * by callers as the resource they asked for being missing. Some cloud SDKs wrap exceptions
     * thrown by a credentials provider, in which case the type the caller sees is decided by that
     * provider's exception mapping.
     */
    public Builder withSessionCredentialsSupplier(
        Supplier<StsCredentials> sessionCredentialsSupplier) {
      this.sessionCredentialsSupplier = sessionCredentialsSupplier;
      return this;
    }

    /**
     * Sets the longest time the SDK keeps using the credentials the supplier returned before it
     * calls the supplier again. The call happens on the first use after that time, and sooner when
     * the credentials carry an expiration: they are refreshed after 80% of their remaining
     * lifetime if that is shorter. Required with, and only valid together with, {@link
     * #withSessionCredentialsSupplier(Supplier)}. {@link #build()} rejects an interval too large
     * for the SDK's time arithmetic.
     */
    public Builder withRefreshInterval(Duration refreshInterval) {
      this.refreshInterval = refreshInterval;
      return this;
    }

    /**
     * Sets how long a caller that has no usable credentials waits for a refresh that another caller
     * is already running before failing with a retryable {@code DeadlineExceededException}. It
     * bounds the wait for an in-flight refresh, not the supplier itself: the supplier is never
     * interrupted and the caller running it waits as long as it takes, so the supplier should
     * enforce its own I/O timeouts. Callers that still hold servable credentials are never delayed.
     * Defaults to 30 seconds and must be positive. Only valid together with {@link
     * #withSessionCredentialsSupplier(Supplier)}.
     */
    public Builder withRefreshWaitTimeout(Duration refreshWaitTimeout) {
      this.refreshWaitTimeout = refreshWaitTimeout;
      return this;
    }

    public CredentialsOverrider build() {
      validate();
      return new CredentialsOverrider(this);
    }

    private void validate() {
      if (type != CredentialsType.SESSION) {
        if (sessionCredentialsSupplier != null
            || refreshInterval != null
            || refreshWaitTimeout != null) {
          throw new InvalidArgumentException(
              "sessionCredentialsSupplier, refreshInterval and refreshWaitTimeout are only valid"
                  + " for SESSION");
        }
        return;
      }
      if (sessionCredentialsSupplier == null) {
        if (refreshInterval != null) {
          throw new InvalidArgumentException(
              "refreshInterval is only valid together with sessionCredentialsSupplier");
        }
        if (refreshWaitTimeout != null) {
          throw new InvalidArgumentException(
              "refreshWaitTimeout is only valid together with sessionCredentialsSupplier");
        }
        return;
      }
      if (sessionCredentials != null) {
        throw new InvalidArgumentException(
            "fixed session credentials cannot be combined with sessionCredentialsSupplier");
      }
      if (refreshInterval == null || refreshInterval.isZero() || refreshInterval.isNegative()) {
        throw new InvalidArgumentException(
            "refreshInterval must be provided and positive with sessionCredentialsSupplier");
      }
      if (refreshWaitTimeout != null
          && (refreshWaitTimeout.isZero() || refreshWaitTimeout.isNegative())) {
        throw new InvalidArgumentException("refreshWaitTimeout must be positive");
      }
    }
  }
}
