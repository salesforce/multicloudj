package com.salesforce.multicloudj.dbcredentials.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.ResourceExhaustedException;
import com.salesforce.multicloudj.common.exceptions.SubstrateSdkException;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Bounded, per-identity cache with one in-flight refresh and generation-aware invalidation. */
public final class CredentialCache {
  @FunctionalInterface
  public interface Loader {
    DbCredentials load() throws SubstrateSdkException;
  }

  private static final class Entry {
    DbCredentials value;
    long loadedAt;
    volatile CompletableFuture<DbCredentials> inFlight;
  }

  private final Map<Object, Entry> entries = new HashMap<>();
  private final int capacity;
  private final Clock clock;

  public CredentialCache(Clock clock) {
    this(clock, 128);
  }

  public CredentialCache(Clock clock, int capacity) {
    if (capacity < 1) {
      throw new com.salesforce.multicloudj.common.exceptions.InvalidArgumentException(
          "Cache capacity must be positive");
    }
    this.clock = clock;
    this.capacity = capacity;
  }

  public DbCredentials resolve(
      Object identity, ConnectionContext context, RefreshMode mode, Loader loader)
      throws SubstrateSdkException {
    Entry entry;
    CompletableFuture<DbCredentials> future;
    boolean owner;
    synchronized (entries) {
      entry = entries.get(identity);
      if (entry == null) {
        if (entries.size() >= capacity) {
          Object candidate =
              entries.entrySet().stream()
                  .filter(e -> e.getValue().inFlight == null)
                  .map(Map.Entry::getKey)
                  .findFirst()
                  .orElse(null);
          if (candidate == null) {
            throw new ResourceExhaustedException("Credential cache capacity is busy");
          }
          entries.remove(candidate);
        }
        entry = new Entry();
        entries.put(identity, entry);
      }
      // Publish inFlight before allowing capacity eviction to inspect this entry.
      synchronized (entry) {
        boolean changed =
            context.previousCredentials() != null
                && entry.value != null
                && !sameGeneration(entry.value, context.previousCredentials());
        boolean fresh =
            entry.value != null
                && clock.millis() - entry.loadedAt < context.cacheTtlMillis()
                && (entry.value.expiresAt() == null
                    || clock.instant().isBefore(entry.value.expiresAt()));
        if (fresh && (mode == RefreshMode.CACHED || changed)) {

          return entry.value;
        }
        future = entry.inFlight;
        owner = future == null;
        if (owner) {
          entry.value = null;
          future = new CompletableFuture<>();
          entry.inFlight = future;

        } else {

        }
      }
    }
    if (owner) {
      try {
        context.deadline().remainingNanos();
        DbCredentials value = loader.load();
        context.deadline().remainingNanos();
        synchronized (entry) {
          entry.value = value;
          entry.loadedAt = clock.millis();
          if (entry.inFlight == future) {
            entry.inFlight = null;
          }
        }
        future.complete(value);
        return value;
      } catch (RuntimeException failure) {

        synchronized (entry) {
          if (entry.inFlight == future) {
            entry.inFlight = null;
          }
        }
        future.completeExceptionally(failure);
        throw failure;
      } finally {

        synchronized (entry) {
          if (entry.inFlight == future) {
            entry.inFlight = null;
          }
        }
      }
    }
    try {
      return future.get(context.deadline().remainingNanos(), TimeUnit.NANOSECONDS);
    } catch (TimeoutException e) {
      throw context.deadline().timeout();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new SubstrateSdkException("Credential operation interrupted");
    } catch (ExecutionException e) {
      if (e.getCause() instanceof DeadlineExceededException && !context.deadline().expired()) {
        return resolve(identity, context, mode, loader);
      }
      if (e.getCause() instanceof RuntimeException nativeFailure) {
        throw nativeFailure;
      }
      throw new SubstrateSdkException("Credential refresh failed");
    }
  }

  private static boolean sameGeneration(DbCredentials current, DbCredentials previous) {
    if (current.version() != null && previous.version() != null) {
      return current.version().equals(previous.version());
    }
    return java.util.Objects.equals(current.username(), previous.username())
        && java.util.Objects.equals(current.password(), previous.password())
        && java.util.Objects.equals(current.expiresAt(), previous.expiresAt());
  }
}
