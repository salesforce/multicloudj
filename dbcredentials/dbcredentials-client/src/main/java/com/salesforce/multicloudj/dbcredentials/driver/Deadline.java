package com.salesforce.multicloudj.dbcredentials.driver;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import java.util.concurrent.TimeUnit;

/** One monotonic deadline shared by credential and connection attempts. */
public final class Deadline {
  private final long end;

  private Deadline(long timeoutMillis) {
    end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
  }

  public static Deadline afterMillis(long millis) {
    if (millis < 1 || millis > 600000) {
      throw new InvalidArgumentException(
          "Acquisition timeout must be 1..600000 ms");
    }
    return new Deadline(millis);
  }

  public long remainingNanos() throws DeadlineExceededException {
    long remaining = end - System.nanoTime();
    if (remaining <= 0) {
      throw timeout();
    }
    return remaining;
  }

  public void check() throws DeadlineExceededException {
    remainingNanos();
  }

  public int remainingMillis() throws DeadlineExceededException {
    return (int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos()));
  }

  public boolean expired() {
    return end - System.nanoTime() <= 0;
  }

  public DeadlineExceededException timeout() {
    return new DeadlineExceededException("Credential deadline exceeded");
  }
}
