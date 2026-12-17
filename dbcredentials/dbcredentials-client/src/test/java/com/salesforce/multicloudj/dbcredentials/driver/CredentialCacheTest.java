package com.salesforce.multicloudj.dbcredentials.driver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import com.salesforce.multicloudj.common.exceptions.UnAuthorizedException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class CredentialCacheTest {
  private ConnectionContext context() throws SubstrateSdkException {
    return CredentialTestContexts.from("jdbc:postgresql://host/db", new Properties());
  }

  @Test
  void ttlExpiryAndIdentityBoundariesDetermineReuse() throws Exception {
    AtomicLong millis = new AtomicLong(100000);
    Clock clock =
        new Clock() {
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
            return Instant.ofEpochMilli(millis.get());
          }
        };

    CredentialCache cache = new CredentialCache(clock, 2);
    AtomicInteger calls = new AtomicInteger();
    CredentialCache.Loader load = () -> new DbCredentials("user", "pw-" + calls.incrementAndGet());
    DbCredentials first = cache.resolve("one", context(), RefreshMode.CACHED, load);
    assertThat(cache.resolve("one", context(), RefreshMode.CACHED, load)).isSameAs(first);
    cache.resolve("two", context(), RefreshMode.CACHED, load);
    millis.addAndGet(30001);
    assertThat(cache.resolve("one", context(), RefreshMode.CACHED, load)).isNotSameAs(first);
    assertThat(calls).hasValue(3);
  }

  @Test
  void concurrentLoginFailuresCoalesceAndDoNotInvalidateAnAlreadyRefreshedGeneration()
      throws Exception {
    CredentialCache cache = new CredentialCache(Clock.systemUTC());
    AtomicInteger calls = new AtomicInteger();
    CredentialCache.Loader load = () -> new DbCredentials("user-" + calls.incrementAndGet(), "pw");
    DbCredentials stale = cache.resolve("secret", context(), RefreshMode.CACHED, load);
    ConnectionContext failed = context().withPrevious(stale);
    ExecutorService workers = Executors.newFixedThreadPool(12);
    CountDownLatch start = new CountDownLatch(1);
    try {
      var results = new ArrayList<Future<DbCredentials>>();
      for (int i = 0; i < 12; i++) {
        results.add(
            workers.submit(
                () -> {
                  start.await();
                  return cache.resolve("secret", failed, RefreshMode.FORCE_REFRESH, load);
                }));
      }
      start.countDown();
      DbCredentials fresh = results.get(0).get(2, TimeUnit.SECONDS);
      for (Future<DbCredentials> result : results) {
        assertThat(result.get(2, TimeUnit.SECONDS)).isSameAs(fresh);
      }
      assertThat(cache.resolve("secret", failed, RefreshMode.FORCE_REFRESH, load)).isSameAs(fresh);
      assertThat(calls).hasValue(2);
    } finally {
      workers.shutdownNow();
    }
  }

  @Test
  void failedRefreshNeverFallsBackToKnownBadCredentials() throws Exception {

    CredentialCache cache = new CredentialCache(Clock.systemUTC(), 1);
    DbCredentials old =
        cache.resolve(
            "secret", context(), RefreshMode.CACHED, () -> new DbCredentials("old", "old"));
    assertThatThrownBy(
            () ->
                cache.resolve(
                    "secret",
                    context().withPrevious(old),
                    RefreshMode.FORCE_REFRESH,
                    () -> {
                      throw new SubstrateSdkException("KMS unavailable");
                    }))
        .hasMessage("KMS unavailable");
    DbCredentials recovered =
        cache.resolve(
            "secret", context(), RefreshMode.CACHED, () -> new DbCredentials("new", "new"));
    assertThat(recovered.username()).isEqualTo("new");
  }

  @Test
  void oneWaitersDeadlineDoesNotCancelSharedRefresh() throws Exception {
    CredentialCache cache = new CredentialCache(Clock.systemUTC());
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService worker = Executors.newSingleThreadExecutor();
    try {
      Future<DbCredentials> owner =
          worker.submit(
              () ->
                  cache.resolve(
                      "secret",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        entered.countDown();
                        try {
                          release.await();
                        } catch (InterruptedException e) {
                          throw new SubstrateSdkException(e);
                        }
                        return new DbCredentials("user", "pw");
                      }));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      Properties shortWait = new Properties();
      shortWait.setProperty("multicloudj.jdbc.acquireTimeoutMs", "30");
      assertThatThrownBy(
              () ->
                  cache.resolve(
                      "secret",
                      CredentialTestContexts.from("jdbc:postgresql://host/db", shortWait),
                      RefreshMode.CACHED,
                      () -> {
                        throw new AssertionError("Must join existing refresh");
                      }))
          .isInstanceOf(DeadlineExceededException.class);
      release.countDown();
      assertThat(owner.get(2, TimeUnit.SECONDS).username()).isEqualTo("user");
    } finally {
      release.countDown();
      worker.shutdownNow();
    }
  }

  @Test
  void cacheCapacityIsBoundedAndExpiredCredentialsAreNotReused() throws Exception {
    CredentialCache cache = new CredentialCache(Clock.systemUTC(), 1);
    AtomicInteger calls = new AtomicInteger();
    CredentialCache.Loader load = () -> new DbCredentials("user", "pw-" + calls.incrementAndGet());
    cache.resolve("one", context(), RefreshMode.CACHED, load);
    cache.resolve("two", context(), RefreshMode.CACHED, load);
    cache.resolve("one", context(), RefreshMode.CACHED, load);
    assertThat(calls).hasValue(3);
    cache.resolve(
        "expired",
        context(),
        RefreshMode.CACHED,
        () -> new DbCredentials("user", "expired", Instant.EPOCH, "v1"));
    assertThat(cache.resolve("expired", context(), RefreshMode.CACHED, load).password())
        .isEqualTo("pw-4");
  }

  @Test
  void rejectedVersionIsComparedByValueAcrossWrapperRequests() throws Exception {
    CredentialCache cache = new CredentialCache(Clock.systemUTC());
    AtomicInteger calls = new AtomicInteger();
    CredentialCache.Loader load =
        () -> new DbCredentials("account", "password", null, "version-" + calls.incrementAndGet());
    var original = cache.resolve("secret", context(), RefreshMode.CACHED, load);
    var reconstructed = new DbCredentials("account", "password", null, original.version());
    var refreshed =
        cache.resolve(
            "secret", context().withPrevious(reconstructed), RefreshMode.FORCE_REFRESH, load);
    assertThat(refreshed.version()).isEqualTo("version-2");
    assertThat(
            cache.resolve(
                "secret", context().withPrevious(reconstructed), RefreshMode.FORCE_REFRESH, load))
        .isSameAs(refreshed);
    assertThat(calls).hasValue(2);
  }

  @Test
  void busyCapacityAndInterruptedWaiterDoNotCancelTheRefreshOwner() throws Exception {
    var cache = new CredentialCache(Clock.systemUTC(), 1);
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var waiterThread = new AtomicReference<Thread>();
    var interrupted = new AtomicBoolean();
    var workers = Executors.newFixedThreadPool(2);
    try {
      var owner =
          workers.submit(
              () ->
                  cache.resolve(
                      "one",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        entered.countDown();
                        awaitRelease(release);
                        return new DbCredentials("account", "password");
                      }));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(
              () ->
                  cache.resolve(
                      "two",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        throw new AssertionError("A saturated cache must not start another load");
                      }))
          .isInstanceOf(ResourceExhaustedException.class);
      var waiter =
          workers.submit(
              () -> {
                waiterThread.set(Thread.currentThread());
                try {
                  return cache.resolve(
                      "one",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        throw new AssertionError("The waiter must share the existing refresh");
                      });
                } catch (SubstrateSdkException failure) {
                  interrupted.set(Thread.currentThread().isInterrupted());
                  throw failure;
                }
              });
      awaitJoined(waiterThread);
      waiterThread.get().interrupt();
      assertThatThrownBy(() -> waiter.get(2, TimeUnit.SECONDS))
          .hasCauseInstanceOf(SubstrateSdkException.class);
      assertThat(interrupted).isTrue();
      release.countDown();
      var loaded = owner.get(2, TimeUnit.SECONDS);
      assertThat(
              cache.resolve(
                  "one",
                  context(),
                  RefreshMode.CACHED,
                  () -> {
                    throw new AssertionError("The owner's credentials must remain cached");
                  }))
          .isSameAs(loaded);
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
    assertThatThrownBy(() -> new CredentialCache(Clock.systemUTC(), 0))
        .isInstanceOf(InvalidArgumentException.class);
  }

  @Test
  void failedSharedRefreshReachesEveryWaiterAndLeavesTheCacheRecoverable() throws Exception {
    var cache = new CredentialCache(Clock.systemUTC());
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var waiterThread = new AtomicReference<Thread>();
    var workers = Executors.newFixedThreadPool(2);
    var failure = new UnAuthorizedException("identity rejected");
    try {
      var owner =
          workers.submit(
              () ->
                  cache.resolve(
                      "secret",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        entered.countDown();
                        awaitRelease(release);
                        throw failure;
                      }));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      var waiter =
          workers.submit(
              () -> {
                waiterThread.set(Thread.currentThread());
                return cache.resolve(
                    "secret",
                    context(),
                    RefreshMode.CACHED,
                    () -> {
                      throw new AssertionError("A waiter must observe the owner's failure");
                    });
              });
      awaitJoined(waiterThread);
      release.countDown();
      assertThatThrownBy(() -> owner.get(2, TimeUnit.SECONDS)).hasCause(failure);
      assertThatThrownBy(() -> waiter.get(2, TimeUnit.SECONDS)).hasCause(failure);
      assertThat(
              cache
                  .resolve(
                      "secret",
                      context(),
                      RefreshMode.CACHED,
                      () -> new DbCredentials("recovered", "password"))
                  .username())
          .isEqualTo("recovered");
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void ownerErrorCompletesTheSharedRefreshForWaiters() throws Exception {
    var cache = new CredentialCache(Clock.systemUTC());
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var waiterThread = new AtomicReference<Thread>();
    var workers = Executors.newFixedThreadPool(2);
    var failure = new LinkageError("loader failed");
    try {
      var owner =
          workers.submit(
              () ->
                  cache.resolve(
                      "secret",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        entered.countDown();
                        awaitRelease(release);
                        throw failure;
                      }));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      var waiter =
          workers.submit(
              () -> {
                waiterThread.set(Thread.currentThread());
                return cache.resolve(
                    "secret",
                    context(),
                    RefreshMode.CACHED,
                    () -> {
                      throw new AssertionError("A waiter must observe the owner's failure");
                    });
              });
      awaitJoined(waiterThread);
      release.countDown();
      assertThatThrownBy(() -> owner.get(2, TimeUnit.SECONDS)).hasCause(failure);
      assertThatThrownBy(() -> waiter.get(2, TimeUnit.SECONDS)).hasCause(failure);
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void waiterRetriesAnOwnersDeadlineFailureUsingItsOwnRemainingBudget() throws Exception {
    var cache = new CredentialCache(Clock.systemUTC());
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var waiterThread = new AtomicReference<Thread>();
    var workers = Executors.newFixedThreadPool(2);
    try {
      var owner =
          workers.submit(
              () ->
                  cache.resolve(
                      "secret",
                      context(),
                      RefreshMode.CACHED,
                      () -> {
                        entered.countDown();
                        awaitRelease(release);
                        throw new com.salesforce.multicloudj.common.exceptions
                            .DeadlineExceededException("Upstream operation timed out");
                      }));
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      var waiter =
          workers.submit(
              () -> {
                waiterThread.set(Thread.currentThread());
                return cache.resolve(
                    "secret",
                    context(),
                    RefreshMode.CACHED,
                    () -> new DbCredentials("recovered", "password"));
              });
      awaitJoined(waiterThread);
      release.countDown();
      assertThatThrownBy(() -> owner.get(2, TimeUnit.SECONDS))
          .hasCauseInstanceOf(DeadlineExceededException.class);
      assertThat(waiter.get(2, TimeUnit.SECONDS).username()).isEqualTo("recovered");
    } finally {
      release.countDown();
      workers.shutdownNow();
    }
  }

  @Test
  void generationComparisonWithoutVersionsIgnoresCorrelationButDetectsChangedCredentials()
      throws Exception {
    var cache = new CredentialCache(Clock.systemUTC());
    var expiry = Instant.now().plusSeconds(300);
    var current = new DbCredentials("account", "password", expiry, null);
    cache.resolve("secret", context(), RefreshMode.CACHED, () -> current);
    for (var stale :
        List.of(
            new DbCredentials("old-account", "password", expiry, null),
            new DbCredentials("account", "old-password", expiry, null),
            new DbCredentials("account", "password", expiry.minusSeconds(1), null))) {
      assertThat(
              cache.resolve(
                  "secret",
                  context().withPrevious(stale),
                  RefreshMode.FORCE_REFRESH,
                  () -> {
                    throw new AssertionError(
                        "A stale generation must not invalidate a newer credential");
                  }))
          .isSameAs(current);
    }
    var rejected = current.toBuilder().correlationId("different-request").build();
    var refreshed = new DbCredentials("account", "new-password", expiry, null);
    assertThat(
            cache.resolve(
                "secret",
                context().withPrevious(rejected),
                RefreshMode.FORCE_REFRESH,
                () -> refreshed))
        .isSameAs(refreshed);
  }

  private static void awaitRelease(CountDownLatch latch) {
    try {
      assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new SubstrateSdkException("Fixture interrupted");
    }
  }

  private static void awaitJoined(AtomicReference<Thread> waiter) throws InterruptedException {
    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
    while (System.nanoTime() < end) {
      if (waiter.get() != null && waiter.get().getState() == Thread.State.TIMED_WAITING) {
        return;
      }
      Thread.sleep(1);
    }
    throw new AssertionError("The concurrent caller did not join the pending refresh");
  }
}
