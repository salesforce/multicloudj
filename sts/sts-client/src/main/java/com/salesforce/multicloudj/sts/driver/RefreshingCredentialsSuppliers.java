package com.salesforce.multicloudj.sts.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Duration;
import java.util.function.Supplier;

/**
 * Creates refreshing suppliers: suppliers that wrap a user's session credentials supplier and keep
 * its credentials fresh.
 */
public final class RefreshingCredentialsSuppliers {

  private RefreshingCredentialsSuppliers() {}

  /**
   * Wraps the user's credentials supplier in a refreshing supplier that is safe for concurrent use.
   * The user's supplier is called lazily, and at most once at a time.
   *
   * <p>Every result must carry a non-blank security token and an expiration in the future. The
   * credentials are refreshed shortly before they expire, a fifth of their remaining lifetime
   * before the expiration but at most five minutes, and are never served at or after their
   * expiration. A supplier whose credentials do not expire should report the instant at which it
   * wants to be asked again.
   *
   * <p>The credentials must also be complete for the cloud they will be used with. Only the
   * security token and the expiration are checked here, because some clouds need no access key id
   * or secret. Some providers also sign with the access key id and secret. For those, a result
   * with a blank id or secret is rejected when it is used, but it has already been accepted here,
   * so it replaces the previous credentials: every request fails with a non-retryable {@link
   * UnAuthorizedException} naming the missing field until the next refresh, which is shortly
   * before the new credentials expire, and the user's supplier is not asked again before then. A
   * supplier must therefore return a non-blank access key id and secret unless the cloud it
   * targets documents that only the security token is used.
   *
   * <p>If a refresh fails while the previous credentials are still servable, those credentials
   * keep being served and the user's supplier is not called again for a ten-second back-off. If
   * there are no servable credentials, the failure is thrown, and remembered for the same back-off
   * so a failing supplier is not called once per caller. A {@link SubstrateSdkException} thrown by
   * the user's supplier is propagated unchanged, any other exception is wrapped in a retryable
   * {@link UnknownException}, and an invalid result is reported as a non-retryable {@link
   * UnAuthorizedException}.
   *
   * <p>A caller that finds no servable credentials while another caller is fetching waits at most
   * {@code refreshWaitTimeout} and then fails with a retryable {@link
   * DeadlineExceededException}. The user's supplier itself is never interrupted. Callers that
   * still hold servable credentials are never delayed by another caller's refresh.
   *
   * @param supplier the user's credentials supplier; must not be null
   * @param refreshWaitTimeout the longest a caller waits for an in-flight fetch, or null for the
   *     default of 30 seconds; must be positive when given
   * @return the refreshing supplier, which returns credentials that are valid now and calls the
   *     user's supplier only when a refresh is due
   * @throws InvalidArgumentException if {@code supplier} is null, or {@code refreshWaitTimeout} is
   *     not positive or too large to represent in nanoseconds
   */
  public static Supplier<StsCredentials> of(
      Supplier<StsCredentials> supplier, Duration refreshWaitTimeout) {
    return new RefreshingCredentialsSupplier(supplier, refreshWaitTimeout);
  }
}
