package com.salesforce.multicloudj.sts.model;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Keeps caller-supplied session credentials fresh for a supplier set on a {@link
 * CredentialsType#SESSION} override.
 *
 * <p>Credentials are fetched lazily: the supplier is not called until the first {@link
 * #get()}. Each fetch produces an immutable snapshot holding the credentials, the time
 * after which they should be refreshed, and the time at which they must no longer be served. The
 * snapshot is replaced as a whole, so readers never observe a partly updated state.
 *
 * <p>Timing is derived from what the supplier returns and is measured from the moment it returns:
 *
 * <ul>
 *   <li>Credentials that carry an expiration ({@link StsCredentials#getExpiration()}): refresh
 *       after the smaller of the refresh interval and 80% of the remaining lifetime; the
 *       credentials are never served at or after their expiration.
 *   <li>Credentials without an expiration: refresh after the refresh interval; the credentials are
 *       never served at or after twice the refresh interval. An unknown expiration does not mean
 *       the credentials never expire.
 * </ul>
 *
 * <p>A successful refresh is never followed by another sooner than the smaller of the refresh
 * interval and one second, so credentials with a very short remaining lifetime do not make every
 * caller call the supplier while they are still servable. This does not extend how long the
 * credentials are served.
 *
 * <p>The credentials returned by {@link #get()} are a copy, made from a single read of the values
 * of the supplier's result, so later changes to the supplier's object are not served.
 *
 * <p>Thread safety: instances are safe for concurrent use. When a refresh is due and the previous
 * credentials are still servable, exactly one caller refreshes while the others immediately receive
 * the previous credentials. When there are no servable credentials, callers wait for a single
 * fetch, but for no longer than the refresh wait timeout.
 *
 * <p>Failure handling: if a refresh fails while the previous credentials are still servable, those
 * credentials keep being served and the supplier is not called again until the smaller of the
 * refresh interval and ten seconds has passed. When there are no servable credentials, either
 * because the first fetch has not succeeded or because the previous credentials are past their
 * cutoff, a failed fetch is thrown and remembered for that same period. Calls made during that
 * period throw the remembered exception again, the same instance, without calling the supplier, so
 * a failing supplier is not called once per caller. A transient failure of the first fetch is
 * therefore visible for up to that period. The first call after the period calls the supplier
 * again, and a success clears the remembered failure.
 *
 * <p>The supplier classifies its own failures. A {@link SubstrateSdkException} it throws, of any
 * type, is thrown unchanged, so its type and retryable flag reach the caller. Any other {@link
 * Exception} is wrapped in a retryable {@link UnknownException} caused by the original, including
 * one thrown while the result's credential values are read. A supplier
 * result that is {@code null}, already expired, or lacks a non-blank access key id, access key
 * secret or security token is a failed fetch that is thrown as a non-retryable {@link
 * UnAuthorizedException} and is never cached.
 *
 * <p>Supplier contract: the supplier may be called from any thread, may perform blocking I/O, and
 * should be safe to call repeatedly. At most one call is in flight at a time. It must return a
 * non-blank access key id, access key secret and security token, even for clouds that authenticate
 * with the security token alone.
 *
 * <p>The supplier is never interrupted or abandoned: the caller that runs it waits for as long
 * as it runs, so suppliers should enforce their own I/O timeouts. Callers that find no servable
 * credentials while a call is in flight wait at most the refresh wait timeout and then fail with a
 * retryable {@link DeadlineExceededException}; a wait that is interrupted fails with a
 * non-retryable one. Callers that still hold servable credentials are never delayed. A timed-out
 * wait is not a failed fetch and is not remembered.
 *
 * <p>The supplier must not call back into a client built from the same overrider: the lock is
 * reentrant, so such a call recurses instead of waiting. Any {@link Exception} the supplier throws
 * counts as a failed fetch. An {@link Error} propagates unchanged and is not remembered as a
 * failure. The lock is released either way.
 *
 * <p>Times are read from the system UTC clock, which is not monotonic. A backwards clock jump
 * extends how long credentials without an expiration are served.
 */
final class CredentialsRefresher implements Supplier<StsCredentials> {

  /** Upper bound on how long to wait before retrying a failed refresh. */
  static final Duration MAX_RETRY_SPACING = Duration.ofSeconds(10);

  /** How long a caller without servable credentials waits for a refresh already in progress. */
  static final Duration DEFAULT_REFRESH_WAIT_TIMEOUT = Duration.ofSeconds(30);

  private static final Duration MIN_REFRESH_SPACING = Duration.ofSeconds(1);
  private static final int REFRESH_LIFETIME_PERCENT = 80;
  private static final int CUTOFF_INTERVAL_MULTIPLE = 2;

  private final Supplier<StsCredentials> supplier;
  private final Duration refreshInterval;
  private final Duration refreshWaitTimeout;
  private final long refreshWaitNanos;
  private final Clock clock;
  private final ReentrantLock refreshLock = new ReentrantLock();
  private volatile Snapshot snapshot;
  private volatile Failure lastFailure;

  CredentialsRefresher(Supplier<StsCredentials> supplier, Duration refreshInterval) {
    this(supplier, refreshInterval, Clock.systemUTC());
  }

  CredentialsRefresher(Supplier<StsCredentials> supplier, Duration refreshInterval, Clock clock) {
    this(supplier, refreshInterval, null, clock);
  }

  CredentialsRefresher(
      Supplier<StsCredentials> supplier, Duration refreshInterval, Duration refreshWaitTimeout) {
    this(supplier, refreshInterval, refreshWaitTimeout, Clock.systemUTC());
  }

  CredentialsRefresher(
      Supplier<StsCredentials> supplier,
      Duration refreshInterval,
      Duration refreshWaitTimeout,
      Clock clock) {
    if (supplier == null) {
      throw new InvalidArgumentException("supplier must not be null");
    }
    if (refreshInterval == null || refreshInterval.isZero() || refreshInterval.isNegative()) {
      throw new InvalidArgumentException("refreshInterval must be provided and positive");
    }
    try {
      // The cutoff for credentials without an expiration is derived from the interval, so an
      // interval that cannot be represented must fail here and not on a later credentials request.
      clock.instant().plus(refreshInterval.multipliedBy(CUTOFF_INTERVAL_MULTIPLE));
    } catch (ArithmeticException | DateTimeException e) {
      throw new InvalidArgumentException("refreshInterval is too large: " + refreshInterval, e);
    }
    Duration waitTimeout =
        refreshWaitTimeout == null ? DEFAULT_REFRESH_WAIT_TIMEOUT : refreshWaitTimeout;
    if (waitTimeout.isZero() || waitTimeout.isNegative()) {
      throw new InvalidArgumentException("refreshWaitTimeout must be positive");
    }
    try {
      this.refreshWaitNanos = waitTimeout.toNanos();
    } catch (ArithmeticException e) {
      throw new InvalidArgumentException("refreshWaitTimeout is too large: " + waitTimeout, e);
    }
    this.supplier = supplier;
    this.refreshInterval = refreshInterval;
    this.refreshWaitTimeout = waitTimeout;
    this.clock = clock;
  }

  /**
   * Returns credentials that are valid to use now, calling the supplier when a refresh is due.
   *
   * @throws SubstrateSdkException if no servable credentials exist and the supplier threw it; it
   *     is thrown unchanged
   * @throws UnknownException if no servable credentials exist and the supplier threw an exception
   *     that is not a {@link SubstrateSdkException}
   * @throws UnAuthorizedException if no servable credentials exist and the supplier returned
   *     unusable credentials
   * @throws DeadlineExceededException if no servable credentials exist and a refresh by another
   *     caller did not finish within the refresh wait timeout, or the wait was interrupted
   */
  @Override
  public StsCredentials get() {
    Snapshot current = snapshot;
    Instant now = clock.instant();
    if (current != null && now.isBefore(current.refreshAt)) {
      return current.credentials;
    }
    if (current != null && now.isBefore(current.servableUntil)) {
      if (refreshLock.tryLock()) {
        try {
          return refreshWhileLocked();
        } finally {
          refreshLock.unlock();
        }
      }
      return current.credentials;
    }
    throwIfBackingOff(now);
    if (!acquireWithTimeout()) {
      Snapshot latest = snapshot;
      if (latest != null && clock.instant().isBefore(latest.servableUntil)) {
        return latest.credentials;
      }
      throw new DeadlineExceededException(
          "Timed out after "
              + refreshWaitTimeout
              + " waiting for refreshable session credentials: another caller is still running"
              + " the credentials supplier");
    }
    try {
      return refreshWhileLocked();
    } finally {
      refreshLock.unlock();
    }
  }

  private boolean acquireWithTimeout() {
    try {
      return refreshLock.tryLock(refreshWaitNanos, TimeUnit.NANOSECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DeadlineExceededException(
          "Interrupted while waiting for refreshable session credentials", e, false);
    }
  }

  private StsCredentials refreshWhileLocked() {
    Snapshot current = snapshot;
    Instant now = clock.instant();
    if (current != null && now.isBefore(current.refreshAt)) {
      return current.credentials;
    }
    boolean previousServable = current != null && now.isBefore(current.servableUntil);
    if (!previousServable) {
      throwIfBackingOff(now);
    }
    try {
      Snapshot fresh = fetch();
      snapshot = fresh;
      lastFailure = null;
      return fresh.credentials;
    } catch (SubstrateSdkException e) {
      // The supplier may have run for a long time, so whether the previous credentials are still
      // servable is decided again with the clock as it is now.
      Instant failedAt = clock.instant();
      if (!previousServable || !failedAt.isBefore(current.servableUntil)) {
        lastFailure = new Failure(e, failedAt.plus(retrySpacing()));
        throw e;
      }
      snapshot = current.retryAt(failedAt.plus(retrySpacing()));
      return current.credentials;
    }
  }

  private void throwIfBackingOff(Instant now) {
    Failure failure = lastFailure;
    if (failure != null && now.isBefore(failure.retryAt)) {
      throw failure.exception;
    }
  }

  private Snapshot fetch() {
    String accessKeyId;
    String accessKeySecret;
    String securityToken;
    Instant expiration;
    try {
      StsCredentials supplied = supplier.get();
      if (supplied == null) {
        throw new UnAuthorizedException(
            "The refreshable session credentials supplier returned null");
      }
      // The getters are overridable and the result may be a reused mutable object, so every value
      // is read exactly once, here, and only the validated copy built below is ever served.
      accessKeyId = supplied.getAccessKeyId();
      accessKeySecret = supplied.getAccessKeySecret();
      securityToken = supplied.getSecurityToken();
      expiration = supplied.getExpiration();
    } catch (SubstrateSdkException e) {
      throw e;
    } catch (Exception e) {
      throw new UnknownException(
          "Failed to obtain refreshable session credentials from the supplier", e);
    }
    requireNotBlank(accessKeyId, "access key id");
    requireNotBlank(accessKeySecret, "access key secret");
    requireNotBlank(securityToken, "security token");
    StsCredentials credentials =
        new StsCredentials(accessKeyId, accessKeySecret, securityToken, expiration);
    // All timing is measured from the end of the supplier call: a slow supplier must not publish
    // credentials that are already past their own refresh time or cutoff.
    Instant after = clock.instant();
    if (expiration != null) {
      if (!expiration.isAfter(after)) {
        throw new UnAuthorizedException(
            "The refreshable session credentials supplier returned credentials that expired at "
                + expiration);
      }
      Duration lifetime = Duration.between(after, expiration);
      Duration untilRefresh =
          lifetime.multipliedBy(REFRESH_LIFETIME_PERCENT).dividedBy(100);
      if (refreshInterval.compareTo(untilRefresh) < 0) {
        untilRefresh = refreshInterval;
      }
      Instant refreshAt = after.plus(withMinimumSpacing(untilRefresh));
      // The spacing must not make a snapshot look fresh at or after its own cutoff.
      return new Snapshot(
          credentials, refreshAt.isAfter(expiration) ? expiration : refreshAt, expiration);
    }
    return new Snapshot(
        credentials,
        after.plus(withMinimumSpacing(refreshInterval)),
        after.plus(refreshInterval.multipliedBy(CUTOFF_INTERVAL_MULTIPLE)));
  }

  /**
   * Raises a refresh delay to at least the minimum spacing between refreshes, so credentials with
   * a very short remaining lifetime do not make every caller call the supplier. Only the refresh
   * time is affected; how long the credentials are served is not.
   */
  private Duration withMinimumSpacing(Duration untilRefresh) {
    Duration spacing = retrySpacing();
    Duration minimum = spacing.compareTo(MIN_REFRESH_SPACING) < 0 ? spacing : MIN_REFRESH_SPACING;
    return untilRefresh.compareTo(minimum) < 0 ? minimum : untilRefresh;
  }

  private static void requireNotBlank(String value, String field) {
    if (value == null || value.isBlank()) {
      throw new UnAuthorizedException(
          "The refreshable session credentials supplier returned credentials without an " + field);
    }
  }

  private Duration retrySpacing() {
    return refreshInterval.compareTo(MAX_RETRY_SPACING) < 0 ? refreshInterval : MAX_RETRY_SPACING;
  }

  /**
   * A failed fetch made while no credentials were servable, and when to try the supplier again.
   * The exception is rethrown to every caller in the window, so it must not be modified after it
   * is recorded.
   */
  private static final class Failure {
    private final SubstrateSdkException exception;
    private final Instant retryAt;

    private Failure(SubstrateSdkException exception, Instant retryAt) {
      this.exception = exception;
      this.retryAt = retryAt;
    }
  }

  private static final class Snapshot {
    private final StsCredentials credentials;
    private final Instant refreshAt;
    private final Instant servableUntil;

    private Snapshot(StsCredentials credentials, Instant refreshAt, Instant servableUntil) {
      this.credentials = credentials;
      this.refreshAt = refreshAt;
      this.servableUntil = servableUntil;
    }

    /** Same credentials, next refresh attempt at {@code retryAt} but never past the cutoff. */
    private Snapshot retryAt(Instant retryAt) {
      Instant next = retryAt.isAfter(servableUntil) ? servableUntil : retryAt;
      return new Snapshot(credentials, next, servableUntil);
    }
  }
}
