package com.salesforce.multicloudj.sts.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
import com.salesforce.multicloudj.sts.model.StsCredentials;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RefreshingCredentialsSupplierTest {

  private static final Duration LIFETIME = Duration.ofSeconds(100);
  private static final Duration REFRESH_DELAY = Duration.ofSeconds(80);
  private static final long WAIT_SECONDS = 10;

  private MutableClock clock;
  private ExecutorService executor;
  private final CountDownLatch releaseAll = new CountDownLatch(1);

  @BeforeEach
  void setUp() {
    clock = new MutableClock(Instant.parse("2030-01-01T00:00:00Z"));
    executor = Executors.newFixedThreadPool(8);
  }

  @AfterEach
  void tearDown() {
    releaseAll.countDown();
    executor.shutdownNow();
  }

  /** Supplier whose behavior for each call is scripted and whose calls are counted. */
  private static final class ScriptedSupplier implements Supplier<StsCredentials> {
    private final AtomicInteger calls = new AtomicInteger();
    private final List<Supplier<StsCredentials>> script = new ArrayList<>();

    ScriptedSupplier then(Supplier<StsCredentials> step) {
      script.add(step);
      return this;
    }

    ScriptedSupplier thenReturn(StsCredentials credentials) {
      return then(() -> credentials);
    }

    ScriptedSupplier thenFail(RuntimeException failure) {
      return then(
          () -> {
            throw failure;
          });
    }

    int calls() {
      return calls.get();
    }

    @Override
    public StsCredentials get() {
      int index = calls.getAndIncrement();
      Supplier<StsCredentials> step = script.get(Math.min(index, script.size() - 1));
      return step.get();
    }
  }

  /** Credentials that expire {@link #LIFETIME} after the moment the supplier returns them. */
  private final class FreshCredentials extends StsCredentials {
    FreshCredentials(String id) {
      super(id, "secret", "token");
    }

    @Override
    public Instant getExpiration() {
      return clock.instant().plus(LIFETIME);
    }
  }

  private StsCredentials fresh(String id) {
    return new FreshCredentials(id);
  }

  private StsCredentials expiring(String id, Duration lifetimeFromNow) {
    return new StsCredentials(id, "secret", "token", clock.instant().plus(lifetimeFromNow));
  }

  private RefreshingCredentialsSupplier refreshingSupplierFor(Supplier<StsCredentials> supplier) {
    return new RefreshingCredentialsSupplier(supplier, null, clock);
  }

  @Test
  void doesNotCallSupplierAtConstruction() {
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(fresh("v1"));

    refreshingSupplierFor(supplier);

    Assertions.assertEquals(0, supplier.calls());
  }

  @Test
  void firstCallFetchesAndCachesBeforeTheRefreshTime() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(fresh("v1")).thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    StsCredentials first = refreshingSupplier.get();
    clock.advance(REFRESH_DELAY.minusNanos(1));
    StsCredentials second = refreshingSupplier.get();

    Assertions.assertEquals("v1", first.getAccessKeyId());
    Assertions.assertSame(first, second);
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void refreshesOnceTheRefreshTimeHasBeenReached() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(fresh("v1")).thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    StsCredentials refreshed = refreshingSupplier.get();

    Assertions.assertEquals("v2", refreshed.getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void concurrentFirstFetchCallsSupplierOnce() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  return fresh("v1");
                });
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    release.countDown();

    for (Future<StsCredentials> result : results) {
      Assertions.assertEquals("v1", result.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void onlyOneCallerRefreshesWhileOthersGetLastGoodCredentials() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  return fresh("v2");
                });
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);

    Future<StsCredentials> refreshing = executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    List<Future<StsCredentials>> others = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      others.add(executor.submit(refreshingSupplier::get));
    }
    for (Future<StsCredentials> other : others) {
      Assertions.assertEquals("v1", other.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    }
    Assertions.assertFalse(refreshing.isDone());

    release.countDown();

    Assertions.assertEquals("v2", refreshing.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void firstFetchFailurePropagatesAndLaterCallRecovers() {
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenFail(failure).thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertTrue(thrown.isRetryable());
    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void unAuthorizedFromSupplierIsThrownUnchangedAndNotRetryable() {
    Throwable cause = new IllegalStateException("revoked");
    UnAuthorizedException failure = new UnAuthorizedException("access revoked", cause);
    RefreshingCredentialsSupplier refreshingSupplier =
        refreshingSupplierFor(new ScriptedSupplier().thenFail(failure));

    UnAuthorizedException thrown =
        Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown);
    Assertions.assertFalse(thrown.isRetryable());
    Assertions.assertSame(cause, thrown.getCause());
  }

  @Test
  void substrateExceptionsFromSupplierAreThrownUnchangedWhateverTheirType() {
    SubstrateSdkException[] failures = {
      new DeadlineExceededException("slow issuer"),
      new InvalidArgumentException("bad request"),
      new UnknownException("issuer failed", new IllegalStateException("down"), false)
    };
    for (SubstrateSdkException failure : failures) {
      RefreshingCredentialsSupplier refreshingSupplier =
          refreshingSupplierFor(new ScriptedSupplier().thenFail(failure));

      SubstrateSdkException thrown =
          Assertions.assertThrows(SubstrateSdkException.class, refreshingSupplier::get);

      Assertions.assertSame(failure, thrown);
      Assertions.assertEquals(failure.isRetryable(), thrown.isRetryable());
    }
    Assertions.assertTrue(failures[0].isRetryable());
    Assertions.assertFalse(failures[1].isRetryable());
    Assertions.assertFalse(failures[2].isRetryable());
  }

  @Test
  void substrateExceptionFromSupplierIsReplayedAsTheSameInstanceInsideTheWindow() {
    DeadlineExceededException failure = new DeadlineExceededException("slow issuer");
    ScriptedSupplier supplier = new ScriptedSupplier().thenFail(failure).thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get));

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get));
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void substrateExceptionFromSupplierWhileCredentialsAreServableKeepsServingThem() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(new InvalidArgumentException("bad request"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void substrateExceptionFromSupplierPastTheCutoffIsThrownUnchangedAndReplayed() {
    DeadlineExceededException failure = new DeadlineExceededException("slow issuer");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(failure)
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(LIFETIME);

    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get));
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get));
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void contractViolationsAreNonRetryableUnAuthorizedExceptions() {
    StsCredentials[] violations = {
      null,
      new StsCredentials("id", "secret", null),
      new StsCredentials("id", "secret", "  "),
      new StsCredentials("id", "secret", "token"),
      expiring("expired", Duration.ZERO)
    };
    for (StsCredentials violation : violations) {
      RefreshingCredentialsSupplier refreshingSupplier =
          refreshingSupplierFor(new ScriptedSupplier().then(() -> violation));

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

      Assertions.assertFalse(thrown.isRetryable());
    }
  }

  @Test
  void nullFromSupplierOnFirstFetchIsAFailureAndNotCached() {
    ScriptedSupplier supplier = new ScriptedSupplier().then(() -> null).thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void refreshFailureBeforeCutoffServesLastGoodAndRespectsRetrySpacing() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void aRememberedFailureDoesNotOutlastABackwardClockStep() {
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenFail(failure).thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    UnknownException first =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    clock.advance(Duration.ofSeconds(5));
    Assertions.assertSame(
        first, Assertions.assertThrows(UnknownException.class, refreshingSupplier::get));
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofHours(-1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aRetryAfterAFailedRefreshDoesNotOutlastABackwardClockStep() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenFail(new IllegalStateException("still down"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofSeconds(5));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofHours(-1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(4, supplier.calls());
  }

  @Test
  void aFreshSnapshotIsNotRefreshedEarlyWhenTheClockStepsBack() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(fresh("v1")).thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(Duration.ofHours(-1));

    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void nullFromSupplierOnRefreshKeepsServingLastGood() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(fresh("v1")).then(() -> null);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);

    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void aMissingExpirationIsAFailedFetchThatIsNotRetryableAndNotCached() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> new StsCredentials("key-id-value", "secret-value", "token"))
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    UnAuthorizedException thrown =
        Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

    Assertions.assertFalse(thrown.isRetryable());
    Assertions.assertTrue(
        thrown.getMessage().contains("expiration"), "unexpected message: " + thrown.getMessage());
    Assertions.assertFalse(thrown.getMessage().contains("secret-value"));
    Assertions.assertFalse(thrown.getMessage().contains("key-id-value"));
    Assertions.assertSame(
        thrown, Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get));
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aMissingExpirationOnRefreshKeepsServingTheLastGoodCredentials() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(() -> new StsCredentials("v2", "secret", "token"))
            .thenReturn(fresh("v3"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v3", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void aMissingExpirationWithoutServableCredentialsIsReplayedInsideTheWindow() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(() -> new StsCredentials("v2", "secret", "token"))
            .thenReturn(fresh("v3"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(LIFETIME);

    UnAuthorizedException first =
        Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);
    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertSame(
        first, Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get));
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v3", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void recoversAfterTheCutoffOnceTheSupplierWorksAgain() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(LIFETIME);
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void refreshesAtEightyPercentOfTheLifetimeAndNotBefore() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(20)))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(Duration.ofSeconds(16).minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void alreadyExpiredCredentialsAreRejectedAndNotCached() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("expired", Duration.ZERO))
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void credentialsAreNeverServedAtOrPastTheirExpiration() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(100)))
            .thenFail(failure);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(Duration.ofSeconds(100).minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    UnknownException atExpiration =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertSame(failure, atExpiration.getCause());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertSame(
        atExpiration, Assertions.assertThrows(UnknownException.class, refreshingSupplier::get));
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void aFailingRefreshRetriesEveryRetrySpacingUntilTheExpirationThenFailsClosed() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(100)))
            .thenFail(failure);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertEquals(4, supplier.calls());
  }

  /** Credentials whose getters change after the first read of each, as a mutable object could. */
  private static final class ShiftingCredentials extends StsCredentials {
    private final AtomicInteger reads = new AtomicInteger();
    private final Instant firstExpiration;

    ShiftingCredentials(Instant expiration) {
      super("id", "secret", "token", expiration);
      this.firstExpiration = expiration;
    }

    @Override
    public String getAccessKeyId() {
      return reads.getAndIncrement() == 0 ? "id" : "changed-id";
    }

    @Override
    public String getAccessKeySecret() {
      return reads.getAndIncrement() < 2 ? "secret" : " ";
    }

    @Override
    public String getSecurityToken() {
      return reads.get() < 3 ? "token" : null;
    }

    @Override
    public Instant getExpiration() {
      return reads.getAndIncrement() < 4 ? firstExpiration : Instant.EPOCH;
    }
  }

  /** Credentials whose getters throw the given failure. */
  private static final class ThrowingCredentials extends StsCredentials {
    private final RuntimeException failure;

    ThrowingCredentials(RuntimeException failure) {
      super("id", "secret", "token");
      this.failure = failure;
    }

    @Override
    public String getSecurityToken() {
      throw failure;
    }
  }

  @Test
  void servesAValidatedPlainCopyNotTheSuppliersObject() {
    Instant expiration = clock.instant().plusSeconds(600);
    ShiftingCredentials supplied = new ShiftingCredentials(expiration);
    RefreshingCredentialsSupplier refreshingSupplier =
        refreshingSupplierFor(new ScriptedSupplier().thenReturn(supplied));

    StsCredentials served = refreshingSupplier.get();

    Assertions.assertNotSame(supplied, served);
    Assertions.assertSame(StsCredentials.class, served.getClass());
    Assertions.assertEquals("id", served.getAccessKeyId());
    Assertions.assertEquals("secret", served.getAccessKeySecret());
    Assertions.assertEquals("token", served.getSecurityToken());
    Assertions.assertEquals(expiration, served.getExpiration());
    Assertions.assertSame(served, refreshingSupplier.get());
    Assertions.assertEquals("id", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void getterFailureWhileCredentialsAreServableKeepsServingThemAndRespectsRetrySpacing() {
    RuntimeException failure = new IllegalStateException("getter failed");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenReturn(new ThrowingCredentials(failure))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void getterFailureWithoutServableCredentialsIsAnUnknownExceptionReplayedInTheWindow() {
    RuntimeException failure = new IllegalStateException("getter failed");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(new ThrowingCredentials(failure))
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertSame(thrown,
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get));
    Assertions.assertEquals(1, supplier.calls());
    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void substrateExceptionFromAGetterIsThrownUnchanged() {
    InvalidArgumentException failure = new InvalidArgumentException("getter rejected");
    RefreshingCredentialsSupplier refreshingSupplier =
        refreshingSupplierFor(new ScriptedSupplier().thenReturn(new ThrowingCredentials(failure)));

    Assertions.assertSame(
        failure, Assertions.assertThrows(InvalidArgumentException.class, refreshingSupplier::get));
  }

  @Test
  void credentialsAreRefreshedAFifthOfTheirLifetimeBeforeExpiryButAtMostFiveMinutes() {
    Object[][] cases = {
      {Duration.ofSeconds(60), Duration.ofSeconds(48)},
      {Duration.ofMinutes(10), Duration.ofMinutes(8)},
      {Duration.ofMinutes(25), Duration.ofMinutes(20)},
      {Duration.ofMinutes(26), Duration.ofMinutes(21)},
      {Duration.ofMinutes(60), Duration.ofMinutes(55)},
      {Duration.ofHours(12), Duration.ofHours(11).plusMinutes(55)}
    };
    for (Object[] testCase : cases) {
      Duration lifetime = (Duration) testCase[0];
      Duration refreshAfter = (Duration) testCase[1];
      ScriptedSupplier supplier =
          new ScriptedSupplier()
              .then(() -> expiring("v1", lifetime))
              .then(() -> expiring("v2", lifetime));
      RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
      refreshingSupplier.get();

      clock.advance(refreshAfter.minusNanos(1));
      Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId(), lifetime.toString());
      Assertions.assertEquals(1, supplier.calls(), lifetime.toString());

      clock.advance(Duration.ofNanos(1));
      Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId(), lifetime.toString());
      Assertions.assertEquals(2, supplier.calls(), lifetime.toString());
    }
  }

  @Test
  void aVeryLongLivedResultDoesNotOverflowTheRefreshTime() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> new StsCredentials("v1", "secret", "token", Instant.MAX))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    clock.advance(Duration.ofDays(365 * 1000L));

    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void aLongLivedResultKeepsBeingServedUntilItsExactExpirationWhileRefreshesFail() {
    Duration lifetime = Duration.ofMinutes(60);
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(() -> expiring("v1", lifetime)).thenFail(failure);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(Duration.ofMinutes(55));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(
        lifetime
            .minus(Duration.ofMinutes(55))
            .minus(RefreshingCredentialsSupplier.RETRY_SPACING)
            .minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(4, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertSame(failure, thrown.getCause());
  }

  @Test
  void aShortLivedResultIsRefreshedAtMostOncePerMinimumSpacingWhileServable() {
    Duration lifetime = Duration.ofMillis(1250).minusNanos(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", lifetime))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    }
    clock.advance(Duration.ofSeconds(1).minusNanos(1));
    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aResultThatExpiresBeforeTheMinimumSpacingIsNeverServedAfterItsExpiration() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofMillis(1)))
            .thenFail(failure);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofMillis(1));
    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aFailedRefreshOfAShortLivedResultNeverServesItAtOrAfterItsExpiration() {
    Duration lifetime = Duration.ofMillis(1250).minusNanos(1);
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(() -> expiring("v1", lifetime)).thenFail(failure);
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(lifetime.minus(Duration.ofSeconds(1)).minusNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
  }

  @Test
  void firstFetchFailureIsRememberedForTheRetryWindowWithoutCallingTheSupplier() {
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenFail(failure).thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    UnknownException first =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    UnknownException second =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertEquals(1, supplier.calls());
    Assertions.assertSame(first, second);
    Assertions.assertSame(failure, second.getCause());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void successAfterTheWindowClearsTheRememberedFailure() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenFail(new IllegalStateException("down"))
            .thenReturn(fresh("v1"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void failureAfterTheWindowStartsANewWindow() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenFail(new IllegalStateException("down"))
            .thenFail(new IllegalStateException("still down"))
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void failurePastTheCutoffIsRememberedForTheRetryWindow() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(failure)
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(LIFETIME);
    UnknownException first =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertSame(failure, first.getCause());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING.minusNanos(1));
    UnknownException second =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertSame(first, second);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void failureWhileCredentialsAreServableIsNotRememberedPastTheCutoff() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(REFRESH_DELAY);

    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void callersQueuedBehindAFailingFetchDoNotCallTheSupplierAgain() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  throw failure;
                })
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    release.countDown();

    for (Future<StsCredentials> result : results) {
      ExecutionException thrown =
          Assertions.assertThrows(
              ExecutionException.class, () -> result.get(WAIT_SECONDS, TimeUnit.SECONDS));
      Assertions.assertInstanceOf(UnknownException.class, thrown.getCause());
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void slowSupplierThatFailsPastTheCutoffDoesNotServeTheOldCredentials() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(
                () -> {
                  clock.advance(LIFETIME);
                  throw failure;
                });
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertEquals(2, supplier.calls());
    UnknownException backingOff =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
    Assertions.assertSame(thrown, backingOff);
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void callersQueuedBehindARefreshThatFailsPastTheCutoffDoNotCallTheSupplierAgain()
      throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  throw failure;
                });
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);
    List<Future<StsCredentials>> results = new ArrayList<>();
    results.add(executor.submit(refreshingSupplier::get));
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    clock.advance(REFRESH_DELAY);
    for (int i = 0; i < 5; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    release.countDown();

    for (Future<StsCredentials> result : results) {
      ExecutionException thrown =
          Assertions.assertThrows(
              ExecutionException.class, () -> result.get(WAIT_SECONDS, TimeUnit.SECONDS));
      Assertions.assertInstanceOf(UnknownException.class, thrown.getCause());
    }
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void credentialsThatExpireWhileTheSupplierIsRunningAreRejectedAndNotCached() {
    Instant expiration = clock.instant().plusSeconds(10);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  clock.advance(Duration.ofSeconds(20));
                  return new StsCredentials("slow", "secret", "token", expiration);
                })
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

    Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);
    Assertions.assertEquals(1, supplier.calls());
    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
  }

  @Test
  void credentialsWithoutAnAccessKeyIdOrSecretAreAcceptedAsLongAsTheyHaveAToken() {
    String[][] values = {{"", ""}, {null, null}, {"   ", "secret-value"}, {"key-id-value", null}};
    for (String[] value : values) {
      Instant expiration = clock.instant().plus(LIFETIME);
      ScriptedSupplier supplier =
          new ScriptedSupplier()
              .thenReturn(new StsCredentials(value[0], value[1], "token-1", expiration))
              .thenReturn(new StsCredentials(value[0], value[1], "token-2", expiration));
      RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

      StsCredentials first = refreshingSupplier.get();

      Assertions.assertEquals(StsCredentials.class, first.getClass());
      Assertions.assertEquals(value[0], first.getAccessKeyId());
      Assertions.assertEquals(value[1], first.getAccessKeySecret());
      Assertions.assertEquals("token-1", first.getSecurityToken());
      Assertions.assertSame(first, refreshingSupplier.get());
      Assertions.assertEquals(1, supplier.calls());

      clock.advance(REFRESH_DELAY);
      Assertions.assertEquals("token-2", refreshingSupplier.get().getSecurityToken());
      Assertions.assertEquals(2, supplier.calls());
    }
  }

  @Test
  void credentialsWithoutASecurityTokenAreAFailedFetch() {
    Instant expiration = clock.instant().plus(LIFETIME);
    StsCredentials[] unusable = {
      new StsCredentials("key-id-value", "secret-value", null, expiration),
      new StsCredentials("key-id-value", "secret-value", "", expiration),
      new StsCredentials("key-id-value", "secret-value", "   ", expiration)
    };
    for (StsCredentials credentials : unusable) {
      ScriptedSupplier supplier =
          new ScriptedSupplier().thenReturn(credentials).thenReturn(fresh("v1"));
      RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);

      Assertions.assertTrue(
          thrown.getMessage().contains("security token"),
          "unexpected message: " + thrown.getMessage());
      Assertions.assertFalse(thrown.getMessage().contains("secret-value"));
      Assertions.assertFalse(thrown.getMessage().contains("key-id-value"));
      Assertions.assertThrows(UnAuthorizedException.class, refreshingSupplier::get);
      Assertions.assertEquals(1, supplier.calls());
      clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
      Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    }
  }

  @Test
  void credentialsWithoutASecurityTokenDoNotReplaceTheLastGoodCredentials() {
    Instant expiration = clock.instant().plus(LIFETIME);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .thenReturn(new StsCredentials("v2", "secret", "", expiration))
            .thenReturn(fresh("v3"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v3", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void slowSupplierResultIsServableUntilItsExpirationMeasuredFromTheEndOfTheCall() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  clock.advance(Duration.ofSeconds(21));
                  return fresh("slow");
                })
            .thenFail(new IllegalStateException("down"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("slow", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(LIFETIME.minus(REFRESH_DELAY).minusNanos(1));
    Assertions.assertEquals("slow", refreshingSupplier.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);
  }

  @Test
  void slowSupplierResultWithAnExpirationRefreshesFromTheEndOfTheCall() {
    Instant expiration = clock.instant().plusSeconds(60);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  clock.advance(Duration.ofSeconds(20));
                  return new StsCredentials("slow", "secret", "token", expiration);
                })
            .thenReturn(fresh("v2"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);
    refreshingSupplier.get();

    // 40 s of lifetime remain when the call returns, so the refresh is due 8 s before the end.
    clock.advance(Duration.ofSeconds(31));
    Assertions.assertEquals("slow", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v2", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aCheckedExceptionThrownSneakilyBySupplierIsAFailedFetch() {
    IOException failure = new IOException("issuer unreachable");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  RefreshingCredentialsSupplierTest.<RuntimeException>sneakyThrow(failure);
                  return null;
                })
            .thenReturn(fresh("v1"))
            .then(
                () -> {
                  RefreshingCredentialsSupplierTest.<RuntimeException>sneakyThrow(failure);
                  return null;
                });
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown.getCause());
    clock.advance(RefreshingCredentialsSupplier.RETRY_SPACING);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    clock.advance(REFRESH_DELAY);
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void anErrorThrownBySupplierPropagatesAndReleasesTheLock() throws Exception {
    Error failure = new Error("boom");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  throw failure;
                })
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierFor(supplier);

    Error thrown = Assertions.assertThrows(Error.class, refreshingSupplier::get);

    Assertions.assertSame(failure, thrown);
    Assertions.assertEquals(
        "v1",
        executor.submit(refreshingSupplier::get).get(WAIT_SECONDS, TimeUnit.SECONDS)
            .getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void rejectsAMissingSupplier() {
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new RefreshingCredentialsSupplier(null, null));
  }

  private static final Duration SHORT_TIMEOUT = Duration.ofMillis(200);

  private RefreshingCredentialsSupplier refreshingSupplierWithTimeout(
      Supplier<StsCredentials> supplier) {
    return new RefreshingCredentialsSupplier(supplier, SHORT_TIMEOUT, clock);
  }

  private static Supplier<StsCredentials> holding(
      CountDownLatch entered, CountDownLatch release, StsCredentials result) {
    return () -> {
      entered.countDown();
      await(release);
      return result;
    };
  }

  @Test
  void waiterTimesOutWhileTheWinnerHangs() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, fresh("v1")));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierWithTimeout(supplier);
    Future<StsCredentials> winner = executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    long start = System.nanoTime();
    DeadlineExceededException thrown =
        Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get);
    long elapsedNanos = System.nanoTime() - start;

    Assertions.assertTrue(thrown.isRetryable());
    Assertions.assertTrue(elapsedNanos >= SHORT_TIMEOUT.toNanos());
    Assertions.assertTrue(elapsedNanos < TimeUnit.SECONDS.toNanos(WAIT_SECONDS) / 2);
    Assertions.assertEquals(1, supplier.calls());
    Assertions.assertFalse(winner.isDone());
  }

  @Test
  void timeoutDoesNotRememberAFailure() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, fresh("v1")));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierWithTimeout(supplier);
    Future<StsCredentials> winner = executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get);

    release.countDown();

    Assertions.assertEquals("v1", winner.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    Assertions.assertEquals("v1", refreshingSupplier.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void waitersAreReleasedWhenTheWinnerFinishesBeforeTheTimeout() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, fresh("v1")));
    RefreshingCredentialsSupplier refreshingSupplier =
        new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    release.countDown();

    for (Future<StsCredentials> result : results) {
      Assertions.assertEquals("v1", result.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void callersWithServableCredentialsAreNotDelayedByAHungRefresh() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(holding(entered, release, fresh("v2")));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierWithTimeout(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);
    executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    long start = System.nanoTime();
    StsCredentials served = refreshingSupplier.get();

    Assertions.assertEquals("v1", served.getAccessKeyId());
    Assertions.assertTrue(System.nanoTime() - start < SHORT_TIMEOUT.toNanos());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aHungRefreshPastTheCutoffFailsClosed() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(fresh("v1"))
            .then(holding(entered, release, fresh("v2")));
    RefreshingCredentialsSupplier refreshingSupplier = refreshingSupplierWithTimeout(supplier);
    refreshingSupplier.get();
    clock.advance(REFRESH_DELAY);
    executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    clock.advance(REFRESH_DELAY);

    Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get);
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void anInterruptedWaiterFailsWithoutCallingTheSupplier() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, fresh("v1")));
    RefreshingCredentialsSupplier refreshingSupplier =
        new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(WAIT_SECONDS), clock);
    executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicBoolean interruptRestored = new AtomicBoolean();
    CountDownLatch waiterStarted = new CountDownLatch(1);
    Thread waiter =
        new Thread(
            () -> {
              waiterStarted.countDown();
              try {
                refreshingSupplier.get();
              } catch (RuntimeException e) {
                failure.set(e);
                interruptRestored.set(Thread.currentThread().isInterrupted());
              }
            });
    waiter.start();
    Assertions.assertTrue(waiterStarted.await(WAIT_SECONDS, TimeUnit.SECONDS));
    waiter.interrupt();
    waiter.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));

    DeadlineExceededException thrown =
        Assertions.assertInstanceOf(DeadlineExceededException.class, failure.get());
    Assertions.assertFalse(thrown.isRetryable());
    Assertions.assertInstanceOf(InterruptedException.class, thrown.getCause());
    Assertions.assertTrue(interruptRestored.get());
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void aPreInterruptedCallerFailsImmediately() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, fresh("v1")));
    RefreshingCredentialsSupplier refreshingSupplier =
        new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(WAIT_SECONDS), clock);
    executor.submit(refreshingSupplier::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    Thread.currentThread().interrupt();
    try {
      DeadlineExceededException thrown =
          Assertions.assertThrows(DeadlineExceededException.class, refreshingSupplier::get);
      Assertions.assertFalse(thrown.isRetryable());
      Assertions.assertTrue(Thread.currentThread().isInterrupted());
    } finally {
      Thread.interrupted();
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void waitersReleasedByAFailingWinnerSeeTheBackOffNotATimeout() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  throw new IllegalStateException("issuer unavailable");
                })
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier =
        new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    release.countDown();

    Throwable first = null;
    for (Future<StsCredentials> result : results) {
      ExecutionException thrown =
          Assertions.assertThrows(
              ExecutionException.class, () -> result.get(WAIT_SECONDS, TimeUnit.SECONDS));
      Assertions.assertInstanceOf(UnknownException.class, thrown.getCause());
      first = first == null ? thrown.getCause() : first;
      Assertions.assertSame(first, thrown.getCause());
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void waitersReleasedByAWinnerThatFailsWithASubstrateExceptionSeeThatExceptionNotATimeout()
      throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    UnAuthorizedException failure = new UnAuthorizedException("access revoked");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  throw failure;
                })
            .thenReturn(fresh("v1"));
    RefreshingCredentialsSupplier refreshingSupplier =
        new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      results.add(executor.submit(refreshingSupplier::get));
    }
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    release.countDown();

    for (Future<StsCredentials> result : results) {
      ExecutionException thrown =
          Assertions.assertThrows(
              ExecutionException.class, () -> result.get(WAIT_SECONDS, TimeUnit.SECONDS));
      Assertions.assertSame(failure, thrown.getCause());
    }
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void refreshWaitTimeoutDefaultsWhenNullAndRejectsInvalidValues() {
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(fresh("v1"));

    Assertions.assertEquals(
        "v1", new RefreshingCredentialsSupplier(supplier, null, clock).get().getAccessKeyId());
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new RefreshingCredentialsSupplier(supplier, Duration.ZERO, clock));
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(-1), clock));
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () ->
            new RefreshingCredentialsSupplier(supplier, Duration.ofSeconds(Long.MAX_VALUE), clock));
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(Throwable throwable) throws T {
    throw (T) throwable;
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
        throw new IllegalStateException("timed out waiting for the test to release the supplier");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static final class MutableClock extends Clock {
    private volatile Instant now;

    MutableClock(Instant start) {
      this.now = start;
    }

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }
  }
}
