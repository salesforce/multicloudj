package com.salesforce.multicloudj.sts.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.time.Duration;
import java.util.function.Supplier;

/** Creates suppliers that keep caller-provided session credentials fresh. */
public final class RefreshingCredentialsSuppliers {

  private RefreshingCredentialsSuppliers() {}

  /**
   * Wraps a caller-provided credentials supplier in a caching view that is safe for concurrent
   * use. The supplier is called lazily, and at most once at a time.
   *
   * <p>Every result must carry a non-blank security token and an expiration in the future. The
   * credentials are refreshed once 80% of their remaining lifetime has elapsed and are never
   * served at or after their expiration. A supplier whose credentials do not expire should report
   * the instant at which it wants to be asked again.
   *
   * <p>If a refresh fails while the previous credentials are still servable, those credentials
   * keep being served and the supplier is not called again for a short back-off. If there are no
   * servable credentials, the failure is thrown, and remembered for the same back-off so a failing
   * supplier is not called once per caller. A {@link SubstrateSdkException} thrown by the supplier
   * is propagated unchanged, any other exception is wrapped in a retryable {@link
   * UnknownException}, and an invalid result is reported as a non-retryable {@link
   * UnAuthorizedException}.
   *
   * <p>A caller that finds no servable credentials while another caller is fetching waits at most
   * {@code refreshWaitTimeout} and then fails with a retryable {@link
   * DeadlineExceededException}. The supplier itself is never interrupted. Callers that still hold
   * servable credentials are never delayed.
   *
   * @param supplier the caller's credentials supplier; must not be null
   * @param refreshWaitTimeout the longest a caller waits for an in-flight fetch, or null for the
   *     default; must be positive when given
   * @return the supplier that serves the current credentials
   * @throws InvalidArgumentException if {@code supplier} is null or {@code refreshWaitTimeout} is
   *     not positive
   */
  public static Supplier<StsCredentials> of(
      Supplier<StsCredentials> supplier, Duration refreshWaitTimeout) {
    return new RefreshingCredentialsSupplier(supplier, refreshWaitTimeout);
  }
}
