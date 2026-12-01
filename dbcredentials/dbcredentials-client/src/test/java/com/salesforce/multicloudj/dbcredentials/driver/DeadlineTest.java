package com.salesforce.multicloudj.dbcredentials.driver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.salesforce.multicloudj.common.exceptions.DeadlineExceededException;
import com.salesforce.multicloudj.common.exceptions.InvalidArgumentException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class DeadlineTest {
  @Test
  void validatesBudgetsAndReportsExpiryWithSdkExceptions() throws InterruptedException {
    for (long value : new long[] {-1, 0, 600001}) {
      assertThatThrownBy(() -> Deadline.afterMillis(value))
          .isInstanceOf(InvalidArgumentException.class);
    }
    var active = Deadline.afterMillis(600000);
    assertThat(active.expired()).isFalse();
    assertThat(active.remainingMillis()).isBetween(1, 600000);
    var elapsed = Deadline.afterMillis(1);
    new CountDownLatch(1).await(10, TimeUnit.MILLISECONDS);
    assertThat(elapsed.expired()).isTrue();
    assertThatThrownBy(elapsed::remainingNanos)
        .isInstanceOf(DeadlineExceededException.class)
        .hasNoCause();
    assertThatThrownBy(elapsed::remainingMillis)
        .isInstanceOf(DeadlineExceededException.class)
        .hasNoCause();
  }
}
