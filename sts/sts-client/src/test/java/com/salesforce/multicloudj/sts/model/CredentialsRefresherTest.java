package com.salesforce.multicloudj.sts.model;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import com.salesforce.multicloudj.common.exceptions.UnknownException;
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

class CredentialsRefresherTest {

  private static final Duration INTERVAL = Duration.ofSeconds(60);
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

  private static StsCredentials plain(String id) {
    return new StsCredentials(id, "secret", "token");
  }

  private StsCredentials expiring(String id, Duration lifetimeFromNow) {
    return new StsCredentials(id, "secret", "token", clock.instant().plus(lifetimeFromNow));
  }

  private CredentialsRefresher refresherFor(Supplier<StsCredentials> supplier) {
    return new CredentialsRefresher(supplier, INTERVAL, clock);
  }

  @Test
  void doesNotCallSupplierAtConstruction() {
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(plain("v1"));

    refresherFor(supplier);

    Assertions.assertEquals(0, supplier.calls());
  }

  @Test
  void firstCallFetchesAndCachesWithinInterval() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(plain("v1")).thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);

    StsCredentials first = refresher.get();
    clock.advance(INTERVAL.minusNanos(1));
    StsCredentials second = refresher.get();

    Assertions.assertEquals("v1", first.getAccessKeyId());
    Assertions.assertSame(first, second);
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void refreshesOnceTheIntervalHasElapsed() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(plain("v1")).thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);
    StsCredentials refreshed = refresher.get();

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
                  return plain("v1");
                });
    CredentialsRefresher refresher = refresherFor(supplier);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refresher::get));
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
            .thenReturn(plain("v1"))
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  return plain("v2");
                });
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL);

    Future<StsCredentials> refreshing = executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    List<Future<StsCredentials>> others = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      others.add(executor.submit(refresher::get));
    }
    for (Future<StsCredentials> other : others) {
      Assertions.assertEquals("v1", other.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    }
    Assertions.assertFalse(refreshing.isDone());

    release.countDown();

    Assertions.assertEquals("v2", refreshing.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void firstFetchFailurePropagatesAndLaterCallRecovers() {
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenFail(failure).thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertTrue(thrown.isRetryable());
    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void unAuthorizedFromSupplierIsThrownUnchangedAndNotRetryable() {
    Throwable cause = new IllegalStateException("revoked");
    UnAuthorizedException failure = new UnAuthorizedException("access revoked", cause);
    CredentialsRefresher refresher = refresherFor(new ScriptedSupplier().thenFail(failure));

    UnAuthorizedException thrown =
        Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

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
      CredentialsRefresher refresher = refresherFor(new ScriptedSupplier().thenFail(failure));

      SubstrateSdkException thrown =
          Assertions.assertThrows(SubstrateSdkException.class, refresher::get);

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
    ScriptedSupplier supplier = new ScriptedSupplier().thenFail(failure).thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refresher::get));

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refresher::get));
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void substrateExceptionFromSupplierWhileCredentialsAreServableKeepsServingThem() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(new InvalidArgumentException("bad request"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void substrateExceptionFromSupplierPastTheCutoffIsThrownUnchangedAndReplayed() {
    DeadlineExceededException failure = new DeadlineExceededException("slow issuer");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(failure)
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL.multipliedBy(2));

    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refresher::get));
    Assertions.assertSame(
        failure, Assertions.assertThrows(DeadlineExceededException.class, refresher::get));
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
  }

  @Test
  void contractViolationsAreNonRetryableUnAuthorizedExceptions() {
    StsCredentials[] violations = {
      null,
      new StsCredentials(" ", "secret", "token"),
      new StsCredentials("id", "", "token"),
      new StsCredentials("id", "secret", null),
      expiring("expired", Duration.ZERO)
    };
    for (StsCredentials violation : violations) {
      CredentialsRefresher refresher =
          refresherFor(new ScriptedSupplier().then(() -> violation));

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

      Assertions.assertFalse(thrown.isRetryable());
    }
  }

  @Test
  void nullFromSupplierOnFirstFetchIsAFailureAndNotCached() {
    ScriptedSupplier supplier = new ScriptedSupplier().then(() -> null).thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void refreshFailureBeforeCutoffServesLastGoodAndRespectsRetrySpacing() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void retrySpacingNeverExceedsTheRefreshInterval() {
    Duration shortInterval = Duration.ofSeconds(3);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = new CredentialsRefresher(supplier, shortInterval, clock);
    refresher.get();

    clock.advance(shortInterval);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(shortInterval.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
  }

  @Test
  void nullFromSupplierOnRefreshKeepsServingLastGood() {
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenReturn(plain("v1")).then(() -> null);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);

    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void plainCredentialsAreServedUntilTwiceTheIntervalThenFailureIsThrown() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(plain("v1")).thenFail(failure);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL.multipliedBy(2).minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertSame(failure, thrown.getCause());
  }

  @Test
  void credentialsWithAnUnknownExpirationUseTheIntervalOnly() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> new StsCredentials("v1", "secret", "token", null))
            .thenFail(failure);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(INTERVAL);
    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertSame(failure, thrown.getCause());
  }

  @Test
  void recoversAfterTheCutoffOnceTheSupplierWorksAgain() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL.multipliedBy(2));
    Assertions.assertThrows(UnknownException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
  }

  @Test
  void expiryShorterThanTheIntervalRefreshesAtEightyPercentOfLifetime() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(20)))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(Duration.ofSeconds(16).minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void expiryLongerThanTheIntervalRefreshesAtTheInterval() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(600)))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
  }

  @Test
  void alreadyExpiredCredentialsAreRejectedAndNotCached() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("expired", Duration.ZERO))
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void credentialsAreNeverServedAtOrPastTheirExpiration() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofSeconds(100)))
            .thenFail(failure);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(Duration.ofSeconds(100).minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertSame(failure, thrown.getCause());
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
    CredentialsRefresher refresher = refresherFor(new ScriptedSupplier().thenReturn(supplied));

    StsCredentials served = refresher.get();

    Assertions.assertNotSame(supplied, served);
    Assertions.assertSame(StsCredentials.class, served.getClass());
    Assertions.assertEquals("id", served.getAccessKeyId());
    Assertions.assertEquals("secret", served.getAccessKeySecret());
    Assertions.assertEquals("token", served.getSecurityToken());
    Assertions.assertEquals(expiration, served.getExpiration());
    Assertions.assertSame(served, refresher.get());
    Assertions.assertEquals("id", refresher.get().getAccessKeyId());
  }

  @Test
  void getterFailureWhileCredentialsAreServableKeepsServingThemAndRespectsRetrySpacing() {
    RuntimeException failure = new IllegalStateException("getter failed");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenReturn(new ThrowingCredentials(failure))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void getterFailureWithoutServableCredentialsIsAnUnknownExceptionReplayedInTheWindow() {
    RuntimeException failure = new IllegalStateException("getter failed");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(new ThrowingCredentials(failure))
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    UnknownException thrown = Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertSame(thrown, Assertions.assertThrows(UnknownException.class, refresher::get));
    Assertions.assertEquals(1, supplier.calls());
    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void substrateExceptionFromAGetterIsThrownUnchanged() {
    InvalidArgumentException failure = new InvalidArgumentException("getter rejected");
    CredentialsRefresher refresher =
        refresherFor(new ScriptedSupplier().thenReturn(new ThrowingCredentials(failure)));

    Assertions.assertSame(
        failure, Assertions.assertThrows(InvalidArgumentException.class, refresher::get));
  }

  @Test
  void aShortLivedResultIsRefreshedAtMostOncePerMinimumSpacingWhileServable() {
    Duration lifetime = Duration.ofMillis(1250).minusNanos(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", lifetime))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    }
    clock.advance(Duration.ofSeconds(1).minusNanos(1));
    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aResultThatExpiresBeforeTheMinimumSpacingIsNeverServedAfterItsExpiration() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(() -> expiring("v1", Duration.ofMillis(1)))
            .thenFail(failure);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    for (int i = 0; i < 50; i++) {
      Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    }
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofMillis(1));
    UnknownException thrown = Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aFailedRefreshOfAShortLivedResultNeverServesItAtOrAfterItsExpiration() {
    Duration lifetime = Duration.ofMillis(1250).minusNanos(1);
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(() -> expiring("v1", lifetime)).thenFail(failure);
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(lifetime.minus(Duration.ofSeconds(1)).minusNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertThrows(UnknownException.class, refresher::get);
  }

  @Test
  void firstFetchFailureIsRememberedForTheRetryWindowWithoutCallingTheSupplier() {
    RuntimeException failure = new IllegalStateException("issuer unavailable");
    ScriptedSupplier supplier =
        new ScriptedSupplier().thenFail(failure).thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);
    UnknownException first =
        Assertions.assertThrows(UnknownException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    UnknownException second =
        Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertEquals(1, supplier.calls());
    Assertions.assertSame(first, second);
    Assertions.assertSame(failure, second.getCause());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void successAfterTheWindowClearsTheRememberedFailure() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v1"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    Assertions.assertThrows(UnknownException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(INTERVAL);
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void failureAfterTheWindowStartsANewWindow() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenFail(new IllegalStateException("down"))
            .thenFail(new IllegalStateException("still down"))
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);
    Assertions.assertThrows(UnknownException.class, refresher::get);

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void failurePastTheCutoffIsRememberedForTheRetryWindow() {
    RuntimeException failure = new IllegalStateException("down");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(failure)
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL.multipliedBy(2));
    UnknownException first =
        Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertSame(failure, first.getCause());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING.minusNanos(1));
    UnknownException second =
        Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertSame(first, second);
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void rememberedFailureWindowNeverExceedsTheRefreshInterval() {
    Duration shortInterval = Duration.ofSeconds(3);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = new CredentialsRefresher(supplier, shortInterval, clock);
    Assertions.assertThrows(UnknownException.class, refresher::get);

    clock.advance(shortInterval.minusNanos(1));
    Assertions.assertThrows(UnknownException.class, refresher::get);
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofNanos(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void failureWhileCredentialsAreServableIsNotRememberedPastTheCutoff() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenFail(new IllegalStateException("down"))
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(INTERVAL);

    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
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
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refresher::get));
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
            .thenReturn(plain("v1"))
            .then(
                () -> {
                  clock.advance(INTERVAL.multipliedBy(2));
                  throw failure;
                });
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertSame(failure, thrown.getCause());
    Assertions.assertEquals(2, supplier.calls());
    UnknownException backingOff =
        Assertions.assertThrows(UnknownException.class, refresher::get);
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
            .thenReturn(plain("v1"))
            .then(
                () -> {
                  entered.countDown();
                  await(release);
                  throw failure;
                });
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();
    clock.advance(INTERVAL);
    List<Future<StsCredentials>> results = new ArrayList<>();
    results.add(executor.submit(refresher::get));
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    clock.advance(INTERVAL);
    for (int i = 0; i < 5; i++) {
      results.add(executor.submit(refresher::get));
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
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

    Assertions.assertThrows(UnAuthorizedException.class, refresher::get);
    Assertions.assertEquals(1, supplier.calls());
    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  @Test
  void credentialsWithoutAnAccessKeyIdOrSecretAreAFailedFetch() {
    StsCredentials[] unusable = {
      new StsCredentials(null, "secret-value", "token"),
      new StsCredentials("", "secret-value", "token"),
      new StsCredentials("   ", "secret-value", "token"),
      new StsCredentials("key-id-value", null, "token"),
      new StsCredentials("key-id-value", "", "token"),
      new StsCredentials("key-id-value", "   ", "token")
    };
    for (StsCredentials credentials : unusable) {
      ScriptedSupplier supplier =
          new ScriptedSupplier().thenReturn(credentials).thenReturn(plain("v1"));
      CredentialsRefresher refresher = refresherFor(supplier);

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

      Assertions.assertTrue(
          thrown.getMessage().contains("access key"), "unexpected message: " + thrown.getMessage());
      Assertions.assertFalse(thrown.getMessage().contains("secret-value"));
      Assertions.assertFalse(thrown.getMessage().contains("key-id-value"));
      clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
      Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    }
  }

  @Test
  void credentialsWithoutAnAccessKeyIdOrSecretDoNotReplaceTheLastGoodCredentials() {
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(plain("v1"))
            .thenReturn(new StsCredentials("", "secret", "token"))
            .thenReturn(new StsCredentials("v3", null, "token"))
            .thenReturn(plain("v4"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());

    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v4", refresher.get().getAccessKeyId());
  }

  @Test
  void credentialsWithoutASecurityTokenAreAFailedFetch() {
    StsCredentials[] unusable = {
      new StsCredentials("key-id-value", "secret-value", null),
      new StsCredentials("key-id-value", "secret-value", ""),
      new StsCredentials("key-id-value", "secret-value", "   ")
    };
    for (StsCredentials credentials : unusable) {
      ScriptedSupplier supplier =
          new ScriptedSupplier().thenReturn(credentials).thenReturn(plain("v1"));
      CredentialsRefresher refresher = refresherFor(supplier);

      UnAuthorizedException thrown =
          Assertions.assertThrows(UnAuthorizedException.class, refresher::get);

      Assertions.assertTrue(
          thrown.getMessage().contains("security token"),
          "unexpected message: " + thrown.getMessage());
      Assertions.assertFalse(thrown.getMessage().contains("secret-value"));
      Assertions.assertFalse(thrown.getMessage().contains("key-id-value"));
      Assertions.assertThrows(UnAuthorizedException.class, refresher::get);
      Assertions.assertEquals(1, supplier.calls());
      clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
      Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    }
  }

  @Test
  void credentialsWithoutASecurityTokenDoNotReplaceTheLastGoodCredentials() {
    Duration interval = Duration.ofSeconds(300);
    Instant expiration = clock.instant().plusSeconds(1800);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .thenReturn(new StsCredentials("v1", "secret", "token", expiration))
            .thenReturn(new StsCredentials("v2", "secret", "", expiration))
            .thenReturn(new StsCredentials("v3", "secret", "token", expiration));
    CredentialsRefresher refresher = new CredentialsRefresher(supplier, interval, clock);
    refresher.get();

    clock.advance(Duration.ofSeconds(301));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofSeconds(10));
    Assertions.assertEquals("v3", refresher.get().getAccessKeyId());
    Assertions.assertEquals(3, supplier.calls());
  }

  @Test
  void slowSupplierResultWithoutAnExpirationIsCachedFromTheEndOfTheCall() {
    Duration interval = Duration.ofSeconds(10);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  clock.advance(Duration.ofSeconds(21));
                  return plain("slow");
                })
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = new CredentialsRefresher(supplier, interval, clock);

    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());
    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofSeconds(9));
    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void slowSupplierResultWithoutAnExpirationIsServableForTwoIntervalsFromTheEndOfTheCall() {
    Duration interval = Duration.ofSeconds(10);
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  clock.advance(Duration.ofSeconds(21));
                  return plain("slow");
                })
            .thenFail(new IllegalStateException("down"));
    CredentialsRefresher refresher = new CredentialsRefresher(supplier, interval, clock);
    refresher.get();

    clock.advance(interval);
    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());

    clock.advance(Duration.ofSeconds(9));
    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertThrows(UnknownException.class, refresher::get);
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
            .thenReturn(plain("v2"));
    CredentialsRefresher refresher = refresherFor(supplier);
    refresher.get();

    // 40 s of lifetime remain when the call returns, so the refresh is due 80% of that later.
    clock.advance(Duration.ofSeconds(31));
    Assertions.assertEquals("slow", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());

    clock.advance(Duration.ofSeconds(1));
    Assertions.assertEquals("v2", refresher.get().getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void aCheckedExceptionThrownSneakilyBySupplierIsAFailedFetch() {
    IOException failure = new IOException("issuer unreachable");
    ScriptedSupplier supplier =
        new ScriptedSupplier()
            .then(
                () -> {
                  CredentialsRefresherTest.<RuntimeException>sneakyThrow(failure);
                  return null;
                })
            .thenReturn(plain("v1"))
            .then(
                () -> {
                  CredentialsRefresherTest.<RuntimeException>sneakyThrow(failure);
                  return null;
                });
    CredentialsRefresher refresher = refresherFor(supplier);

    UnknownException thrown =
        Assertions.assertThrows(UnknownException.class, refresher::get);

    Assertions.assertSame(failure, thrown.getCause());
    clock.advance(CredentialsRefresher.MAX_RETRY_SPACING);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    clock.advance(INTERVAL);
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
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
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher = refresherFor(supplier);

    Error thrown = Assertions.assertThrows(Error.class, refresher::get);

    Assertions.assertSame(failure, thrown);
    Assertions.assertEquals(
        "v1",
        executor.submit(refresher::get).get(WAIT_SECONDS, TimeUnit.SECONDS)
            .getAccessKeyId());
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void rejectsMissingSupplierAndNonPositiveInterval() {
    Supplier<StsCredentials> supplier = () -> plain("v1");

    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new CredentialsRefresher(null, INTERVAL));
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new CredentialsRefresher(supplier, null));
    Assertions.assertThrows(
        InvalidArgumentException.class, () -> new CredentialsRefresher(supplier, Duration.ZERO));
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new CredentialsRefresher(supplier, Duration.ofSeconds(-1)));
  }

  @Test
  void rejectsAnIntervalWhoseArithmeticOverflows() {
    Supplier<StsCredentials> supplier = () -> plain("v1");

    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new CredentialsRefresher(supplier, Duration.ofSeconds(Long.MAX_VALUE), clock));
    InvalidArgumentException pastTheLastInstant =
        Assertions.assertThrows(
            InvalidArgumentException.class,
            () ->
                new CredentialsRefresher(
                    supplier, Duration.ofSeconds(Instant.MAX.getEpochSecond()), clock));
    Assertions.assertTrue(
        pastTheLastInstant.getMessage().contains("refreshInterval"),
        "unexpected message: " + pastTheLastInstant.getMessage());
  }

  @Test
  void acceptsALongButRepresentableInterval() {
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(plain("v1"));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, Duration.ofDays(365), clock);

    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
  }

  private static final Duration SHORT_TIMEOUT = Duration.ofMillis(200);

  private CredentialsRefresher refresherWithTimeout(Supplier<StsCredentials> supplier) {
    return new CredentialsRefresher(supplier, INTERVAL, SHORT_TIMEOUT, clock);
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
        new ScriptedSupplier().then(holding(entered, release, plain("v1")));
    CredentialsRefresher refresher = refresherWithTimeout(supplier);
    Future<StsCredentials> winner = executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    long start = System.nanoTime();
    DeadlineExceededException thrown =
        Assertions.assertThrows(DeadlineExceededException.class, refresher::get);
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
        new ScriptedSupplier().then(holding(entered, release, plain("v1")));
    CredentialsRefresher refresher = refresherWithTimeout(supplier);
    Future<StsCredentials> winner = executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    Assertions.assertThrows(DeadlineExceededException.class, refresher::get);

    release.countDown();

    Assertions.assertEquals("v1", winner.get(WAIT_SECONDS, TimeUnit.SECONDS).getAccessKeyId());
    Assertions.assertEquals("v1", refresher.get().getAccessKeyId());
    Assertions.assertEquals(1, supplier.calls());
  }

  @Test
  void waitersAreReleasedWhenTheWinnerFinishesBeforeTheTimeout() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, plain("v1")));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      results.add(executor.submit(refresher::get));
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
            .thenReturn(plain("v1"))
            .then(holding(entered, release, plain("v2")));
    CredentialsRefresher refresher = refresherWithTimeout(supplier);
    refresher.get();
    clock.advance(INTERVAL);
    executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    long start = System.nanoTime();
    StsCredentials served = refresher.get();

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
            .thenReturn(plain("v1"))
            .then(holding(entered, release, plain("v2")));
    CredentialsRefresher refresher = refresherWithTimeout(supplier);
    refresher.get();
    clock.advance(INTERVAL);
    executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
    clock.advance(INTERVAL);

    Assertions.assertThrows(DeadlineExceededException.class, refresher::get);
    Assertions.assertEquals(2, supplier.calls());
  }

  @Test
  void anInterruptedWaiterFailsWithoutCallingTheSupplier() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ScriptedSupplier supplier =
        new ScriptedSupplier().then(holding(entered, release, plain("v1")));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(WAIT_SECONDS), clock);
    executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    AtomicReference<Throwable> failure = new AtomicReference<>();
    AtomicBoolean interruptRestored = new AtomicBoolean();
    CountDownLatch waiterStarted = new CountDownLatch(1);
    Thread waiter =
        new Thread(
            () -> {
              waiterStarted.countDown();
              try {
                refresher.get();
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
        new ScriptedSupplier().then(holding(entered, release, plain("v1")));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(WAIT_SECONDS), clock);
    executor.submit(refresher::get);
    Assertions.assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

    Thread.currentThread().interrupt();
    try {
      DeadlineExceededException thrown =
          Assertions.assertThrows(DeadlineExceededException.class, refresher::get);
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
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      results.add(executor.submit(refresher::get));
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
            .thenReturn(plain("v1"));
    CredentialsRefresher refresher =
        new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(WAIT_SECONDS), clock);

    List<Future<StsCredentials>> results = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      results.add(executor.submit(refresher::get));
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
    ScriptedSupplier supplier = new ScriptedSupplier().thenReturn(plain("v1"));

    Assertions.assertEquals(
        "v1", new CredentialsRefresher(supplier, INTERVAL, null, clock).get().getAccessKeyId());
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new CredentialsRefresher(supplier, INTERVAL, Duration.ZERO, clock));
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () -> new CredentialsRefresher(supplier, INTERVAL, Duration.ofSeconds(-1), clock));
    Assertions.assertThrows(
        InvalidArgumentException.class,
        () ->
            new CredentialsRefresher(
                supplier, INTERVAL, Duration.ofSeconds(Long.MAX_VALUE), clock));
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
