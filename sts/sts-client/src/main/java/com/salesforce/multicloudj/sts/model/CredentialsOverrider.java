package com.salesforce.multicloudj.sts.model;

import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.sts.driver.RefreshingCredentialsSuppliers;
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
 * long-lived clients keep working after those credentials expire. The credentials the supplier
 * returns must carry an expiration ({@link StsCredentials#getExpiration()}): they are refreshed
 * shortly before they expire, a fifth of their remaining lifetime before the expiration but at
 * most five minutes, and are never used at or after the expiration.
 * A supplier whose credentials do not expire should report the instant at which it wants to be
 * asked again. Refreshing is lazy and driven by use: a client that is idle does not call the
 * supplier.
 */
@Getter
public class CredentialsOverrider {
  protected CredentialsType type;
  protected StsCredentials sessionCredentials;
  protected String role;
  protected Integer durationSeconds;
  protected String sessionName;
  protected Supplier<String> webIdentityTokenSupplier;
  protected Duration refreshWaitTimeout;

  @Getter(AccessLevel.NONE)
  private final Supplier<StsCredentials> refreshingSupplier;

  public CredentialsOverrider(Builder builder) {
    builder.validate();
    this.type = builder.type;
    this.sessionCredentials = builder.sessionCredentials;
    this.role = builder.role;
    this.durationSeconds = builder.durationSeconds;
    this.webIdentityTokenSupplier = builder.webIdentityTokenSupplier;
    this.sessionName = builder.sessionName;
    this.refreshWaitTimeout = builder.refreshWaitTimeout;
    this.refreshingSupplier =
        builder.sessionCredentialsSupplier == null
            ? null
            : RefreshingCredentialsSuppliers.of(
                builder.sessionCredentialsSupplier, builder.refreshWaitTimeout);
  }

  /**
   * Returns the refreshing supplier that wraps the user's supplier, or null when fixed credentials
   * were given. Each call returns credentials that are valid now and calls the user's supplier only
   * when a refresh is due. It is not the supplier passed to {@link
   * Builder#withSessionCredentialsSupplier(Supplier)}, and calling it never bypasses the refresh
   * policy.
   */
  public Supplier<StsCredentials> getSessionCredentialsSupplier() {
    return refreshingSupplier;
  }

  public static class Builder {
    private final CredentialsType type;
    private StsCredentials sessionCredentials;
    private String role;
    private Integer durationSeconds;
    protected String sessionName;
    protected Supplier<String> webIdentityTokenSupplier;
    private Supplier<StsCredentials> sessionCredentialsSupplier;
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
     * Sets the user's supplier that returns fresh session credentials, as an alternative to fixed
     * credentials. Only valid for {@link CredentialsType#SESSION}, it cannot be combined with
     * {@link #withSessionCredentials(StsCredentials)}.
     *
     * <p>The returned credentials must carry a non-blank security token and an expiration in the
     * future; the SDK refreshes them shortly before they expire, a fifth of their remaining
     * lifetime before the expiration but at most five minutes, and never uses them at or after the
     * expiration. A result without a security token counts as a failed fetch; the
     * previous credentials stay in use only while they are servable. A supplier whose credentials
     * do not expire should return the instant at which it wants to be asked again as the
     * expiration.
     *
     * <p>The credentials must also be complete for the cloud they will be used with. The SDK checks
     * only the security token and the expiration, because some clouds need no access key id or
     * secret. Some providers also sign with the access key id and secret. For those, a result with
     * a blank id or secret is rejected when it is used, but the SDK has already accepted it, so it
     * replaces the previous credentials: every request fails with a non-retryable {@code
     * UnAuthorizedException} naming the missing field until the next refresh, which is shortly
     * before the new credentials expire, and the supplier is not asked again before then. A
     * supplier must therefore return a non-blank access key id and secret unless the cloud it
     * targets documents that only the security token is used.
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
     * Sets how long a caller that has no servable credentials waits for a refresh that another
     * caller is already running before failing with a retryable {@code DeadlineExceededException}.
     * It bounds the wait for an in-flight refresh, not the user's supplier: that supplier is never
     * interrupted and the caller running it waits as long as it takes, so it should enforce its own
     * I/O timeouts. Callers that still hold servable credentials are never delayed by another
     * caller's refresh. Defaults to 30 seconds and must be positive. Only valid together with
     * {@link #withSessionCredentialsSupplier(Supplier)}.
     */
    public Builder withRefreshWaitTimeout(Duration refreshWaitTimeout) {
      this.refreshWaitTimeout = refreshWaitTimeout;
      return this;
    }

    public CredentialsOverrider build() {
      return new CredentialsOverrider(this);
    }

    private void validate() {
      if (type != CredentialsType.SESSION) {
        if (sessionCredentialsSupplier != null || refreshWaitTimeout != null) {
          throw new InvalidArgumentException(
              "sessionCredentialsSupplier and refreshWaitTimeout are only valid for SESSION");
        }
        return;
      }
      if (sessionCredentialsSupplier == null) {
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
      if (refreshWaitTimeout != null
          && (refreshWaitTimeout.isZero() || refreshWaitTimeout.isNegative())) {
        throw new InvalidArgumentException("refreshWaitTimeout must be positive");
      }
    }
  }
}
