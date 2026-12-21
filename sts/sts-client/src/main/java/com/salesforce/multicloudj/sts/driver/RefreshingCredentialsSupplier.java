package com.salesforce.multicloudj.sts.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * A {@link Supplier} of session credentials that wraps the user's supplier and applies the refresh
 * policy. In this class, "the supplier" always means the user's supplier that is wrapped, and this
 * class is the refreshing supplier.
 *
 * <p>Credentials are fetched lazily: the supplier is not called until the first {@link
 * #get()}. Each fetch produces an immutable snapshot holding the credentials, the time
 * after which they should be refreshed, and the time at which they must no longer be served. The
 * snapshot is replaced as a whole, so readers never observe a partly updated state.
 *
 * <p>Timing is driven by the expiration the supplier reports ({@link
 * StsCredentials#getExpiration()}), which is mandatory. Credentials are refreshed shortly before
 * they expire: a fifth of their remaining lifetime before the expiration, but at most five
 * minutes, with the remaining lifetime measured from the moment the supplier returns. They are
 * never served at or after the expiration. A supplier whose credentials do not expire should
 * report the instant at which it wants to be asked again, which then also acts as the hard cutoff.
 *
 * <p>A successful refresh is never followed by another sooner than one second, or sooner than the
 * expiration if that comes first, so credentials with a very short remaining lifetime do not make
 * every caller call the supplier while they are still servable. This does not extend how long the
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
 * credentials keep being served and the supplier is not called again until ten seconds have passed,
 * or until the credentials reach their expiration if that comes first. When there are no servable
 * credentials, either because the first fetch has not succeeded or because the previous
 * credentials are past their expiration, a failed fetch is thrown and remembered for ten seconds.
 * Calls made during that period throw the remembered exception again, the same instance, without
 * calling the supplier, so a failing supplier is not called once per caller. A transient failure of
 * the first fetch is therefore visible for up to that period. The first call after the period calls
 * the supplier again, and a success clears the remembered failure.
 *
 * <p>The supplier classifies its own failures. A {@link SubstrateSdkException} it throws, of any
 * type, is thrown unchanged, so its type and retryable flag reach the caller. Any other {@link
 * Exception} is wrapped in a retryable {@link UnknownException} caused by the original, including
 * one thrown while the result's credential values are read. A supplier result that is {@code
 * null}, lacks a non-blank security token, lacks an expiration, or is already expired is a failed
 * fetch that is thrown as a non-retryable {@link UnAuthorizedException} and is never cached.
 *
 * <p>Supplier contract: the supplier may be called from any thread, may perform blocking I/O, and
 * should be safe to call repeatedly. At most one call is in flight at a time, except for a
 * reentrant call on the same thread, which is not supported. It must return a
 * non-blank security token and an expiration in the future. The access key id and secret are passed
 * through unchanged, and each provider validates the values it uses.
 *
 * <p>The supplier is never interrupted or abandoned: the caller that runs it waits for as long
 * as it runs, so suppliers should enforce their own I/O timeouts. Callers that find no servable
 * credentials while a call is in flight wait at most the refresh wait timeout and then fail with a
 * retryable {@link DeadlineExceededException}; a wait that is interrupted fails with a
 * non-retryable one. Callers that still hold servable credentials are never delayed by another
 * caller's refresh. A timed-out wait is not a failed fetch and is not remembered.
 *
 * <p>The supplier must not call back into a client built from the same overrider: the lock is
 * reentrant, so such a call recurses instead of waiting. Any {@link Exception} the supplier throws
 * counts as a failed fetch. An {@link Error} propagates unchanged and is not remembered as a
 * failure. The lock is released either way.
 *
 * <p>Times are read from the system UTC clock, which is not monotonic. A backwards clock jump
 * extends how long credentials are served. It does not extend a retry window: a remembered failure
 * or a retry time that lies more than ten seconds ahead is treated as elapsed.
 */
final class RefreshingCredentialsSupplier implements Supplier<StsCredentials> {

  /** How long to wait before retrying a failed refresh. */
  static final Duration RETRY_SPACING = Duration.ofSeconds(10);

  /** How long a caller without servable credentials waits for a refresh already in progress. */
  static final Duration DEFAULT_REFRESH_WAIT_TIMEOUT = Duration.ofSeconds(30);

  static final Duration MIN_REFRESH_SPACING = Duration.ofSeconds(1);

  /**
   * The longest time before the expiration at which credentials are refreshed. The margin is
   * capped so that long-lived credentials are not replaced hours before they expire.
   */
  static final Duration PREFETCH_BUFFER = Duration.ofMinutes(5);

  /**
   * Credentials with less than {@code PREFETCH_FRACTION_DIVISOR} times the {@link #PREFETCH_BUFFER}
   * left are refreshed this fraction of their remaining lifetime before they expire, so that short
   * credentials still have time left to retry a failed refresh.
   */
  static final int PREFETCH_FRACTION_DIVISOR = 5;

  private final Supplier<StsCredentials> supplier;
  private final Duration refreshWaitTimeout;
  private final long refreshWaitNanos;
  private final Clock clock;
  private final ReentrantLock refreshLock = new ReentrantLock();
  private volatile Snapshot snapshot;
  private volatile Failure lastFailure;

  RefreshingCredentialsSupplier(Supplier<StsCredentials> supplier, Duration refreshWaitTimeout) {
    this(supplier, refreshWaitTimeout, Clock.systemUTC());
  }

  RefreshingCredentialsSupplier(
      Supplier<StsCredentials> supplier, Duration refreshWaitTimeout, Clock clock) {
    if (supplier == null) {
      throw new InvalidArgumentException("supplier must not be null");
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
    if (current != null && !current.refreshDue(now)) {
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
    if (current != null && !current.refreshDue(now)) {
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
        lastFailure = new Failure(e, failedAt.plus(RETRY_SPACING));
        throw e;
      }
      snapshot = current.retryAt(failedAt.plus(RETRY_SPACING));
      return current.credentials;
    }
  }

  private void throwIfBackingOff(Instant now) {
    Failure failure = lastFailure;
    if (failure != null && failure.backsOff(now)) {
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
    if (securityToken == null || securityToken.isBlank()) {
      throw new UnAuthorizedException(
          "The refreshable session credentials supplier returned credentials without a security"
              + " token");
    }
    if (expiration == null) {
      throw new UnAuthorizedException(
          "The refreshable session credentials supplier returned credentials without an"
              + " expiration");
    }
    StsCredentials credentials =
        new StsCredentials(accessKeyId, accessKeySecret, securityToken, expiration);
    // All timing is measured from the end of the supplier call: a slow supplier must not publish
    // credentials that are already past their own refresh time or cutoff.
    Instant after = clock.instant();
    if (!expiration.isAfter(after)) {
      throw new UnAuthorizedException(
          "The refreshable session credentials supplier returned credentials that expired at "
              + expiration);
    }
    Duration remaining = Duration.between(after, expiration);
    Duration prefetch = remaining.dividedBy(PREFETCH_FRACTION_DIVISOR);
    if (prefetch.compareTo(PREFETCH_BUFFER) > 0) {
      prefetch = PREFETCH_BUFFER;
    }
    Duration untilRefresh = remaining.minus(prefetch);
    if (untilRefresh.compareTo(MIN_REFRESH_SPACING) < 0) {
      untilRefresh = MIN_REFRESH_SPACING;
    }
    Instant refreshAt = after.plus(untilRefresh);
    // The spacing must not make a snapshot look fresh at or after its own cutoff.
    return new Snapshot(
        credentials, refreshAt.isAfter(expiration) ? expiration : refreshAt, expiration);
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

    /**
     * Whether callers at {@code now} still get the remembered failure. A retry time more than one
     * {@link #RETRY_SPACING} ahead can only come from the wall clock having moved backwards, and
     * would otherwise suppress the supplier until the clock catches up, so the window has ended.
     */
    private boolean backsOff(Instant now) {
      return now.isBefore(retryAt) && Duration.between(now, retryAt).compareTo(RETRY_SPACING) <= 0;
    }
  }

  private static final class Snapshot {
    private final StsCredentials credentials;
    private final Instant refreshAt;
    private final Instant servableUntil;
    private final boolean retrying;

    private Snapshot(StsCredentials credentials, Instant refreshAt, Instant servableUntil) {
      this(credentials, refreshAt, servableUntil, false);
    }

    private Snapshot(
        StsCredentials credentials, Instant refreshAt, Instant servableUntil, boolean retrying) {
      this.credentials = credentials;
      this.refreshAt = refreshAt;
      this.servableUntil = servableUntil;
      this.retrying = retrying;
    }

    /** Same credentials, next refresh attempt at {@code retryAt} but never past the cutoff. */
    private Snapshot retryAt(Instant retryAt) {
      Instant next = retryAt.isAfter(servableUntil) ? servableUntil : retryAt;
      return new Snapshot(credentials, next, servableUntil, true);
    }

    /**
     * Whether a refresh is due at {@code now}. The retry time of a failed refresh is at most one
     * {@link #RETRY_SPACING} ahead unless the wall clock has moved backwards, in which case it is
     * treated as reached instead of delaying the retry until the clock catches up. The refresh time
     * of a snapshot that is not retrying is legitimately far ahead and is never shortened.
     */
    private boolean refreshDue(Instant now) {
      if (!now.isBefore(refreshAt)) {
        return true;
      }
      return retrying && Duration.between(now, refreshAt).compareTo(RETRY_SPACING) > 0;
    }
  }
}
